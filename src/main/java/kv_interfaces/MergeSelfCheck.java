package kv_interfaces;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import bench.Benchmark;
import kvstore.exceptions.KvException;
import main.Config;

/**
 * Checks application-defined merge end to end, from Java through the JNI library into the
 * engine's commit path: registration, concurrent commits to a COUNTER and a GROW_SET object,
 * and lastCommittedValue. Prints one [MERGE_CHECK] line per check plus a summary.
 *
 * Usage, from the CobraBench root, with a ZNS config whose ISOLATION_LEVEL is 2 (Causal
 * Consistency):
 *   ZNSTX_MERGE_POLICY=merge mvn -q exec:java -Dexec.mainClass=kv_interfaces.MergeSelfCheck -Dexec.args=CONFIG.yaml
 *
 * Under ZNSTX_MERGE_POLICY=merge every check must pass (exit 0, else 1). Under =lww the same
 * workload runs as a contrast: last-writer-wins overwrites concurrent commits, so the counter
 * and the set come up short. Those numbers are reported, not judged, and the exit status is 0
 * unless something other than the merge itself failed.
 */
public class MergeSelfCheck {

	private static final int THREADS = 8;
	private static final int COUNTER_INCREMENTS = 200;   // per thread
	private static final int SET_ADDS = 50;              // per thread
	private static final int ELEM = 8;                   // GROW_SET element size

	private final KvInterface kvi;
	private final boolean merge;
	private final String prefix;
	private final List<String> failures = new ArrayList<>();
	private int passed = 0;

	private MergeSelfCheck(KvInterface kvi, boolean merge) {
		this.kvi = kvi;
		this.merge = merge;
		this.prefix = "mcheck/" + System.nanoTime() + "/";
	}

	public static void main(String[] args) {
		if (args.length != 1) {
			System.out.println("Usage: MergeSelfCheck config.yaml");
			System.exit(2);
		}
		Config.readConfig(args[0]);
		String policy = System.getenv("ZNSTX_MERGE_POLICY");
		if (Config.get().LIB_TYPE != Config.LibType.ZNS_LIB || Config.get().ISOLATION_LEVEL != 2
				|| policy == null || !(policy.equals("merge") || policy.equals("lww"))) {
			System.out.println("[MERGE_CHECK] needs LIB_TYPE: 8, ISOLATION_LEVEL: 2 and "
					+ "ZNSTX_MERGE_POLICY=merge|lww (got LIB_TYPE=" + Config.get().LIB_TYPE
					+ " ISOLATION_LEVEL=" + Config.get().ISOLATION_LEVEL + " policy=" + policy + ")");
			System.exit(2);
		}
		KvInterface kvi = Benchmark.getKvi(Config.get().LIB_TYPE, false);
		MergeSelfCheck check = new MergeSelfCheck(kvi, policy.equals("merge"));
		System.out.println("[MERGE_CHECK] policy=" + policy + " threads=" + THREADS
				+ " prefix=" + check.prefix);

		int status;
		try {
			check.runAll();
			status = check.failures.isEmpty() ? 0 : 1;
		} catch (Throwable t) {
			t.printStackTrace();
			check.failures.add("unexpected: " + t);
			status = 1;
		}
		System.out.println("[MERGE_CHECK] result=" + (status == 0 ? (check.merge ? "PASS" : "CONTRAST") : "FAIL")
				+ " passed=" + check.passed + " failed=" + check.failures.size());
		for (String f : check.failures) {
			System.out.println("[MERGE_CHECK]   failed: " + f);
		}

		// Same teardown as main.Main: SPDK thread state has to go before JVM shutdown.
		ZnsKv.cleanupZns();
		System.exit(status);
	}

	// ---------------------------------------------------------------------------------------

	private void runAll() throws Exception {
		final String ctrPrefix = prefix + "ctr/";
		final String setPrefix = prefix + "set/";
		final String ctr = ctrPrefix + "0";
		final String set = setPrefix + "0";
		final String plain = prefix + "plain";

		// 1. Registration, and the three ways it is refused.
		kvi.registerMerge(ctrPrefix, "COUNTER", new byte[0]);
		kvi.registerMerge(setPrefix, "GROW_SET", MergeBytes.i32(ELEM));
		report("1a COUNTER and GROW_SET register", true, "");
		expectRefusal("1b unknown function is refused", prefix + "x/", "NO_SUCH_FN", new byte[0], "no merge function");
		expectRefusal("1c overlapping prefix is refused", ctrPrefix + "sub/", "COUNTER", new byte[0], "overlaps");
		expectRefusal("1d GROW_SET with element size 0 is refused", prefix + "y/", "GROW_SET", MergeBytes.i32(0), "refuses");

		// Objects that take merges are created before the concurrent writers start.
		{
			Object txn = kvi.begin();
			kvi.putBytes(txn, ctr, MergeBytes.i64(0));
			kvi.putBytes(txn, set, MergeBytes.i32(0));
			kvi.putBytes(txn, plain, MergeBytes.i64(7));
			boolean ok = kvi.commit(txn);
			report("1e objects created", ok, "commit=" + ok);
		}

		// 2. COUNTER: THREADS x COUNTER_INCREMENTS read-increment-write transactions.
		final ConcurrentLinkedQueue<Long> positions = new ConcurrentLinkedQueue<>();
		final AtomicInteger ctrFailedCommits = new AtomicInteger();
		final AtomicInteger ctrMissingValue = new AtomicInteger();
		runThreads(t -> {
			for (int i = 0; i < COUNTER_INCREMENTS; i++) {
				Object txn = kvi.begin();
				long v = MergeBytes.getI64(kvi.readRange(txn, ctr, 0, 8), 0);
				kvi.writeRange(txn, ctr, 0, MergeBytes.i64(v + 1));
				if (!kvi.commit(txn)) {
					ctrFailedCommits.incrementAndGet();
					continue;
				}
				byte[] mine = kvi.lastCommittedRange(ctr, 0, 8);
				if (mine == null) {
					ctrMissingValue.incrementAndGet();
				} else {
					positions.add(MergeBytes.getI64(mine, 0));
				}
			}
		});
		final int total = THREADS * COUNTER_INCREMENTS;
		long ctrFinal;
		{
			Object txn = kvi.begin();
			ctrFinal = MergeBytes.getI64(kvi.readRange(txn, ctr, 0, 8), 0);
			kvi.commit(txn);
		}
		List<Long> sorted = new ArrayList<>(positions);
		sorted.sort(null);
		boolean exactlyOneToN = sorted.size() == total;
		for (int i = 0; exactlyOneToN && i < total; i++) {
			exactlyOneToN = sorted.get(i) == i + 1;
		}
		judge("2a counter ends at " + total, ctrFinal == total,
				"final=" + ctrFinal + " failed_commits=" + ctrFailedCommits.get());
		judge("2b lastCommittedValue gives each commit a distinct position 1.." + total, exactlyOneToN,
				"values=" + sorted.size() + " distinct=" + new HashSet<>(sorted).size()
						+ " missing_value=" + ctrMissingValue.get());

		// 3. GROW_SET: every thread adds its own SET_ADDS elements.
		final AtomicInteger setFailedCommits = new AtomicInteger();
		runThreads(t -> {
			for (int i = 0; i < SET_ADDS; i++) {
				long elem = ((long) (t + 1) << 32) | i;
				Object txn = kvi.begin();
				int n = MergeBytes.getI32(kvi.readRange(txn, set, 0, 4), 0);
				// The element after the snapshot's last one, then the count.
				kvi.writeRange(txn, set, 4 + (long) n * ELEM, MergeBytes.i64(elem));
				kvi.writeRange(txn, set, 0, MergeBytes.i32(n + 1));
				if (!kvi.commit(txn)) {
					setFailedCommits.incrementAndGet();
				}
			}
		});
		final int setTotal = THREADS * SET_ADDS;
		int setCount;
		Set<Long> present = new HashSet<>();
		{
			Object txn = kvi.begin();
			byte[] all = kvi.getBytes(txn, set);
			kvi.commit(txn);
			setCount = MergeBytes.getI32(all, 0);
			for (int k = 0; k < setCount && 4 + (k + 1) * ELEM <= all.length; k++) {
				present.add(MergeBytes.getI64(all, 4 + k * ELEM));
			}
		}
		int missing = 0;
		for (int t = 0; t < THREADS; t++) {
			for (int i = 0; i < SET_ADDS; i++) {
				if (!present.contains(((long) (t + 1) << 32) | i)) {
					missing++;
				}
			}
		}
		judge("3 set holds all " + setTotal + " elements once", setCount == setTotal && missing == 0,
				"count=" + setCount + " distinct=" + present.size() + " missing=" + missing
						+ " failed_commits=" + setFailedCommits.get());

		// 4. lastCommittedRange is a slice of lastCommittedValue, and an unregistered key has none.
		{
			Object txn = kvi.begin();
			long v = MergeBytes.getI64(kvi.readRange(txn, ctr, 0, 8), 0);
			kvi.writeRange(txn, ctr, 0, MergeBytes.i64(v + 1));
			kvi.writeRange(txn, plain, 0, MergeBytes.i64(8));
			boolean ok = kvi.commit(txn);
			byte[] whole = kvi.lastCommittedValue(ctr);
			byte[] range = kvi.lastCommittedRange(ctr, 0, 8);
			byte[] outside = whole == null ? null : kvi.lastCommittedRange(ctr, whole.length, 1);
			byte[] unregistered = kvi.lastCommittedValue(plain);
			report("4a lastCommittedRange is the slice of lastCommittedValue",
					ok && whole != null && range != null && whole.length % 4096 == 0
							&& Arrays.equals(range, Arrays.copyOfRange(whole, 0, 8))
							&& MergeBytes.getI64(range, 0) == v + 1,
					"commit=" + ok + " whole=" + (whole == null ? "null" : whole.length + " bytes"));
			report("4b a range past the value is null", outside == null, "");
			report("4c an unregistered key has no last committed value", unregistered == null, "");
		}
	}

	// ---------------------------------------------------------------------------------------

	private interface Worker {
		void run(int thread) throws Exception;
	}

	private void runThreads(Worker w) throws Exception {
		Thread[] threads = new Thread[THREADS];
		final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
		for (int t = 0; t < THREADS; t++) {
			final int id = t;
			threads[t] = new Thread(() -> {
				try {
					w.run(id);
				} catch (Throwable e) {
					errors.add(e);
				}
			});
			threads[t].start();
		}
		for (Thread th : threads) {
			th.join();
		}
		if (!errors.isEmpty()) {
			throw new RuntimeException("worker failed", errors.peek());
		}
	}

	private void expectRefusal(String name, String prefix, String fn, byte[] params, String reason) {
		String msg = null;
		try {
			kvi.registerMerge(prefix, fn, params);
		} catch (KvException e) {
			msg = e.toString();
		}
		report(name, msg != null && msg.contains(reason), "got=" + msg);
	}

	/** A check whose outcome depends on merging: judged under merge, only reported under lww. */
	private void judge(String name, boolean ok, String detail) {
		if (merge) {
			report(name, ok, detail);
		} else {
			System.out.println("[MERGE_CHECK] LWW " + name + " (" + detail + ")");
		}
	}

	private void report(String name, boolean ok, String detail) {
		System.out.println("[MERGE_CHECK] " + (ok ? "PASS" : "FAIL") + " " + name
				+ (detail.isEmpty() ? "" : " (" + detail + ")"));
		if (ok) {
			passed++;
		} else {
			failures.add(name + (detail.isEmpty() ? "" : " (" + detail + ")"));
		}
	}
}
