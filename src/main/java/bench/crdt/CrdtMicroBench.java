package bench.crdt;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import bench.Benchmark;
import kv_interfaces.KvInterface;
import kv_interfaces.ZnsKv;
import main.Config;

/**
 * Concurrent updates to shared counters and grow-only sets, and nothing else: what does it cost
 * to merge conflicting updates, compared with aborting them or overwriting them?
 *
 * Each thread loops for a fixed time: pick k distinct objects uniformly, read and update each,
 * commit. An aborted transaction is counted and not retried. Afterwards every object is read
 * back and compared with what the threads were told had committed, so overwritten updates show
 * up as lost instead of counting as throughput.
 *
 * Threads generate their own transactions rather than taking them from bench.Planner's queue,
 * whose single producer thread would bound the faster settings.
 *
 * Usage, from the CobraBench root, with a ZNS config:
 *   ZNSTX_MERGE_POLICY=merge mvn -q exec:java -Dexec.mainClass=bench.crdt.CrdtMicroBench \
 *     -Dexec.args="CONFIG.yaml type=counter merge=custom n=256 k=1 threads=256"
 *
 * What is being compared follows from the isolation level, the policy and merge=:
 *   lww    ISOLATION_LEVEL 2, policy lww
 *   block  ISOLATION_LEVEL 2, policy merge, merge=none
 *   custom ISOLATION_LEVEL 2, policy merge, merge=custom
 *   si, ss ISOLATION_LEVEL 0, 1, policy lww
 * Merge functions are registered for `custom` only: a registered object costs every commit a
 * copy of its result, which the other settings should not be charged for.
 *
 * Prints one [CRDT_BENCH] line. Exit status: 0 result=PASS, 1 FAIL, 2 bad arguments.
 */
public class CrdtMicroBench {

	static final class Params {
		String type = "counter";
		String merge = "none";
		int n = 256;
		int k = 1;
		int threads = 256;
		int warmSec = 10;
		int runSec = 30;
		int cap = 1000;
		long seed = 1;

		static Params parse(String[] args, int from) {
			Params p = new Params();
			for (int i = from; i < args.length; i++) {
				int eq = args[i].indexOf('=');
				if (eq < 0) {
					throw new IllegalArgumentException("expected key=value, got " + args[i]);
				}
				String key = args[i].substring(0, eq);
				String val = args[i].substring(eq + 1);
				switch (key) {
				case "type": p.type = val; break;
				case "merge": p.merge = val; break;
				case "n": p.n = Integer.parseInt(val); break;
				case "k": p.k = Integer.parseInt(val); break;
				case "threads": p.threads = Integer.parseInt(val); break;
				case "warm_sec": p.warmSec = Integer.parseInt(val); break;
				case "run_sec": p.runSec = Integer.parseInt(val); break;
				case "cap": p.cap = Integer.parseInt(val); break;
				case "seed": p.seed = Long.parseLong(val); break;
				default: throw new IllegalArgumentException("unknown argument " + key);
				}
			}
			p.check();
			return p;
		}

		private void check() {
			require(type.equals("counter") || type.equals("set"), "type must be counter or set");
			require(merge.equals("none") || merge.equals("custom"), "merge must be none or custom");
			require(n >= 1 && k >= 1 && k <= n, "need 1 <= k <= n");
			require(threads >= 1 && warmSec >= 1 && runSec >= 1 && cap >= 1,
					"threads, warm_sec, run_sec and cap must be positive");
			// A set can pass cap by one element per thread, and one object holds 237 blocks.
			require(4 + 8L * ((long) cap + 2L * threads) <= 237L * 4096, "cap is too large for one object");
		}
	}

	private static void require(boolean ok, String what) {
		if (!ok) {
			throw new IllegalArgumentException(what);
		}
	}

	/** Names the setting under test, or refuses a combination that is none of the five. */
	static String armName(int isolation, String policy, String merge) {
		boolean custom = merge.equals("custom");
		if (isolation == 2 && "merge".equals(policy)) {
			return custom ? "custom" : "block";
		}
		if ("lww".equals(policy) && !custom) {
			switch (isolation) {
			case 0: return "si";
			case 1: return "ss";
			case 2: return "lww";
			default: break;
			}
		}
		throw new IllegalArgumentException("no such setting: ISOLATION_LEVEL=" + isolation
				+ " ZNSTX_MERGE_POLICY=" + policy + " merge=" + merge);
	}

	public static void main(String[] args) {
		Params p = null;
		String arm = null;
		try {
			require(args.length >= 1, "usage: CrdtMicroBench config.yaml [key=value ...]");
			p = Params.parse(args, 1);
			Config.readConfig(args[0]);
			require(Config.get().LIB_TYPE == Config.LibType.ZNS_LIB, "needs LIB_TYPE: 8");
			require(!Config.get().ENABLE_RECOVERY, "needs ENABLE_RECOVERY: false (objects start empty)");
			arm = armName(Config.get().ISOLATION_LEVEL, System.getenv("ZNSTX_MERGE_POLICY"), p.merge);
		} catch (IllegalArgumentException e) {
			System.err.println("[CRDT_BENCH] " + e.getMessage());
			System.exit(2);
		}

		int status = 1;
		try {
			KvInterface kvi = Benchmark.getKvi(Config.get().LIB_TYPE, false);
			status = run(kvi, p, arm) ? 0 : 1;
		} catch (Throwable t) {
			t.printStackTrace();
			System.out.println("[CRDT_BENCH] arm=" + arm + " result=FAIL reason=exception");
		}
		// Same teardown as main.Main: SPDK thread state has to go before JVM shutdown.
		ZnsKv.cleanupZns();
		System.exit(status);
	}

	// ---------------------------------------------------------------------------------------

	/** One thread's counts for one phase. */
	private static final class Tally {
		final BitSet acked = new BitSet();
		final LatencyHist latency = new LatencyHist();
		long updates = 0; // update numbers used, whether or not the transaction committed
		long attempts = 0;
		long ackedTx = 0;
		long aborts = 0;
		long errors = 0;
		long startNs = 0;
		long endNs = 0;
	}

	private static final class Phase {
		final CrdtObjects objects;
		final int sec;
		final Tally[] tallies;
		volatile long deadlineNs;

		Phase(CrdtObjects objects, int sec, int threads) {
			this.objects = objects;
			this.sec = sec;
			this.tallies = new Tally[threads];
		}
	}

	private static final int MAX_ERRORS_PRINTED = 10;

	private final KvInterface kvi;
	private final Params p;
	private final AtomicInteger errorsPrinted = new AtomicInteger();
	// Set on anything that makes the rest of the run meaningless; threads then stop early.
	private volatile boolean stopped = false;
	private volatile boolean exhausted = false;

	private CrdtMicroBench(KvInterface kvi, Params p) {
		this.kvi = kvi;
		this.p = p;
	}

	/** Runs one point and prints its line. True if the result is valid. */
	static boolean run(KvInterface kvi, Params p, String arm) throws Exception {
		return new CrdtMicroBench(kvi, p).run(arm);
	}

	private boolean run(String arm) throws Exception {
		if (p.merge.equals("custom")) {
			CrdtObjects.register(p.type, kvi);
		}
		// The warm-up has objects of its own, so the check sees the measured updates only.
		Phase warm = new Phase(CrdtObjects.create(p.type, kvi, "w", p.n, p.cap, p.warmSec), p.warmSec, p.threads);
		Phase measured = new Phase(CrdtObjects.create(p.type, kvi, "m", p.n, p.cap, p.runSec), p.runSec, p.threads);
		long t0 = System.nanoTime();
		warm.objects.load();
		measured.objects.load();
		System.out.println(String.format(Locale.ROOT, "[CRDT_BENCH] phase=load arm=%s objects=%d sec=%.1f",
				arm, warm.objects.keyCount() + measured.objects.keyCount(), (System.nanoTime() - t0) / 1e9));

		runThreads(warm, measured);

		t0 = System.nanoTime();
		List<BitSet> acked = new ArrayList<>();
		long[] updates = new long[p.threads];
		Tally sum = new Tally();
		sum.startNs = Long.MAX_VALUE;
		sum.endNs = Long.MIN_VALUE;
		long ackedUpdates = 0;
		long warmErrors = 0;
		for (int t = 0; t < p.threads; t++) {
			warmErrors += warm.tallies[t].errors;
			Tally x = measured.tallies[t];
			acked.add(x.acked);
			updates[t] = x.updates;
			ackedUpdates += x.acked.cardinality();
			sum.latency.merge(x.latency);
			sum.attempts += x.attempts;
			sum.ackedTx += x.ackedTx;
			sum.aborts += x.aborts;
			sum.errors += x.errors;
			sum.startNs = Math.min(sum.startNs, x.startNs);
			sum.endNs = Math.max(sum.endNs, x.endNs);
		}
		CrdtObjects.Check c = measured.objects.verify(acked, updates);
		System.out.println(String.format(Locale.ROOT, "[CRDT_BENCH] phase=check arm=%s sec=%.1f",
				arm, (System.nanoTime() - t0) / 1e9));

		String why = verdict(arm, sum, warmErrors, c);
		double sec = (sum.endNs - sum.startNs) / 1e9;
		System.out.println(String.format(Locale.ROOT,
				"[CRDT_BENCH] phase=final arm=%s type=%s n=%d k=%d threads=%d cap=%d seed=%d sec=%.3f"
						+ " attempts=%d acked_tx=%d aborts=%d errors=%d warm_errors=%d"
						+ " acked_upd=%d reflected_upd=%d lost=%d dup=%d ghost=%d exhausted=%d max_elems=%d"
						+ " goodput_tps=%.1f reflected_ups=%.1f abort_pct=%.3f lost_pct=%.3f"
						+ " lat_p50_us=%.1f lat_p99_us=%.1f result=%s",
				arm, p.type, p.n, p.k, p.threads, p.cap, p.seed, sec,
				sum.attempts, sum.ackedTx, sum.aborts, sum.errors, warmErrors,
				ackedUpdates, c.reflected, c.lost, c.dup, c.ghost, exhausted ? 1 : 0, c.maxElems,
				sum.ackedTx / sec, c.reflected / sec, pct(sum.aborts, sum.attempts), pct(c.lost, ackedUpdates),
				sum.latency.quantileUs(0.50), sum.latency.quantileUs(0.99),
				why == null ? "PASS" : "FAIL reason=" + why));
		return why == null;
	}

	/** Null if the run can be used, else what is wrong with it. */
	private String verdict(String arm, Tally sum, long warmErrors, CrdtObjects.Check c) {
		boolean cc = arm.equals("lww") || arm.equals("block") || arm.equals("custom");
		boolean mayLose = arm.equals("lww") || arm.equals("block");
		if (exhausted) {
			return "exhausted";
		}
		if (stopped || sum.errors > 0 || warmErrors > 0) {
			return "errors";
		}
		if (sum.ackedTx == 0) {
			return "nothing_committed";
		}
		if (c.dup > 0 || c.ghost > 0) {
			return "unexpected_updates";
		}
		if (c.lost > 0 && !mayLose) {
			return "lost_updates";
		}
		if (sum.aborts > 0 && cc) {
			return "aborts_under_cc";
		}
		return null;
	}

	private static double pct(long part, long whole) {
		return whole == 0 ? 0 : 100.0 * part / whole;
	}

	private void runThreads(Phase... phases) throws Exception {
		// The last thread to arrive starts the clock for everyone.
		final AtomicInteger next = new AtomicInteger();
		final CyclicBarrier barrier = new CyclicBarrier(p.threads, () -> {
			Phase ph = phases[next.getAndIncrement()];
			ph.deadlineNs = System.nanoTime() + ph.sec * 1_000_000_000L;
		});
		Thread[] threads = new Thread[p.threads];
		for (int t = 0; t < p.threads; t++) {
			final int id = t;
			threads[t] = new Thread(() -> {
				SplittableRandom rnd = new SplittableRandom(p.seed * 1_000_003L + id);
				for (Phase ph : phases) {
					Tally tally = new Tally();
					ph.tallies[id] = tally;
					try {
						barrier.await();
						loop(ph, tally, id, rnd);
					} catch (Throwable e) {
						stopped = true;
						tally.errors++;
						tally.endNs = System.nanoTime();
						printError(e);
					}
				}
			}, "crdt-" + t);
			threads[t].start();
		}
		for (Thread th : threads) {
			th.join();
		}
	}

	private void loop(Phase ph, Tally tally, int id, SplittableRandom rnd) {
		final int[] picked = new int[p.k];
		tally.startNs = System.nanoTime();
		long now = tally.startNs;
		while (now < ph.deadlineNs && !stopped) {
			pick(rnd, picked);
			long first = tally.updates;
			tally.updates += p.k;
			tally.attempts++;
			long begin = System.nanoTime();
			Object txn = null;
			try {
				txn = kvi.begin();
				for (int i = 0; i < p.k; i++) {
					ph.objects.update(txn, picked[i], CrdtObjects.elem(id, first + i));
				}
				boolean committed = kvi.commit(txn);
				now = System.nanoTime();
				if (committed) {
					tally.ackedTx++;
					tally.acked.set((int) first, (int) first + p.k);
					tally.latency.add(now - begin);
				} else {
					tally.aborts++;
				}
			} catch (CrdtObjects.ExhaustedException e) {
				exhausted = true;
				stopped = true;
				printError(e);
				abortQuietly(txn);
			} catch (Exception e) {
				// A failed read or write invalidates the run, so there is no point finishing it.
				tally.errors++;
				stopped = true;
				printError(e);
				abortQuietly(txn);
			}
		}
		tally.endNs = System.nanoTime();
	}

	private void pick(SplittableRandom rnd, int[] out) {
		for (int i = 0; i < out.length; i++) {
			boolean again;
			do {
				out[i] = rnd.nextInt(p.n);
				again = false;
				for (int j = 0; j < i && !again; j++) {
					again = out[j] == out[i];
				}
			} while (again);
		}
	}

	private void abortQuietly(Object txn) {
		if (txn == null) {
			return;
		}
		try {
			kvi.abort(txn);
		} catch (Exception e) {
			printError(e);
		}
	}

	private void printError(Throwable e) {
		if (errorsPrinted.getAndIncrement() < MAX_ERRORS_PRINTED) {
			System.err.println("[CRDT_BENCH] error: " + e);
		}
	}
}
