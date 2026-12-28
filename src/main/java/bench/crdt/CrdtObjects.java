package bench.crdt;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import kv_interfaces.KvInterface;
import kv_interfaces.MergeBytes;
import kvstore.exceptions.KvException;
import kvstore.exceptions.TxnException;

/**
 * The objects one phase of {@link CrdtMicroBench} updates: how they are laid out, what one
 * update does, and how to count afterwards which updates are really there.
 *
 * Every object is created before the threads start. Objects are little-endian and match the
 * formats of the merge functions in jni/merge_fn_common.hpp, but nothing here depends on a merge
 * function being registered: the same bytes are written under every setting.
 */
abstract class CrdtObjects {

	/** No prepared generation is left for some set, so the run cannot continue as designed. */
	static final class ExhaustedException extends RuntimeException {
		private static final long serialVersionUID = 1L;

		ExhaustedException(String msg) {
			super(msg);
		}
	}

	/** What a read-back found, against what the clients were told. */
	static final class Check {
		long reflected; // updates present in the objects
		long lost;      // acknowledged but absent
		long dup;       // present more than once
		long ghost;     // present but never acknowledged
		long maxElems;  // sets: most elements in one object
	}

	/** Creates and reads back objects in parallel; neither is part of the measurement. */
	private static final int IO_THREADS = 64;
	private static final int LOAD_BATCH = 32;

	protected final KvInterface kvi;
	protected final int n;

	private CrdtObjects(KvInterface kvi, int n) {
		this.kvi = kvi;
		this.n = n;
	}

	static CrdtObjects create(String type, KvInterface kvi, String phase, int n, int cap, int sec) {
		if (type.equals("counter")) {
			return new Counters(kvi, phase, n);
		}
		return new GrowSets(kvi, phase, n, cap, GrowSets.generations(n, cap, sec));
	}

	/** Key prefix, merge function name and params for {@link KvInterface#registerMerge}. */
	static void register(String type, KvInterface kvi) throws KvException {
		if (type.equals("counter")) {
			kvi.registerMerge(Counters.PREFIX, "COUNTER", new byte[0]);
		} else {
			kvi.registerMerge(GrowSets.PREFIX, "GROW_SET", MergeBytes.i32(GrowSets.ELEM));
		}
	}

	abstract int keyCount();

	abstract String keyAt(int i);

	abstract byte[] initialValue();

	/**
	 * Applies one update to object {@code o} inside {@code txn}. {@code elem} identifies the
	 * update; it is unique over the phase.
	 */
	abstract void update(Object txn, int o, long elem) throws KvException, TxnException;

	/**
	 * Reads every object back once the threads have stopped.
	 *
	 * @param acked    per thread, the update numbers it was told had committed
	 * @param attempts per thread, how many update numbers it used
	 */
	abstract Check verify(List<BitSet> acked, long[] attempts) throws Exception;

	static long elem(int thread, long seq) {
		return ((long) thread << 40) | seq;
	}

	final void load() throws Exception {
		final int total = keyCount();
		final int batches = (total + LOAD_BATCH - 1) / LOAD_BATCH;
		inParallel(batches, b -> {
			Object txn = kvi.begin();
			int end = Math.min(total, (b + 1) * LOAD_BATCH);
			for (int i = b * LOAD_BATCH; i < end; i++) {
				if (!kvi.putBytes(txn, keyAt(i), initialValue())) {
					throw new KvException("creating " + keyAt(i) + " failed");
				}
			}
			if (!kvi.commit(txn)) {
				throw new KvException("creating objects: commit failed at batch " + b);
			}
		});
	}

	protected final byte[] read(Object txn, String key, long offset, int length)
			throws KvException, TxnException {
		byte[] b = kvi.readRange(txn, key, offset, length);
		if (b == null) {
			throw new KvException("reading " + length + " bytes at " + offset + " of " + key + " failed");
		}
		return b;
	}

	protected final void write(Object txn, String key, long offset, byte[] data)
			throws KvException, TxnException {
		if (!kvi.writeRange(txn, key, offset, data)) {
			throw new KvException("writing " + data.length + " bytes at " + offset + " of " + key + " failed");
		}
	}

	protected final void finishRead(Object txn) throws KvException, TxnException {
		if (!kvi.commit(txn)) {
			throw new KvException("a read-back transaction did not commit");
		}
	}

	protected interface Job {
		void run(int i) throws Exception;
	}

	protected static void inParallel(int jobs, Job job) throws Exception {
		final AtomicInteger next = new AtomicInteger();
		final List<Throwable> failed = new ArrayList<>();
		Thread[] threads = new Thread[Math.min(IO_THREADS, Math.max(1, jobs))];
		for (int t = 0; t < threads.length; t++) {
			threads[t] = new Thread(() -> {
				try {
					for (int i = next.getAndIncrement(); i < jobs; i = next.getAndIncrement()) {
						job.run(i);
					}
				} catch (Throwable e) {
					next.set(jobs);
					synchronized (failed) {
						failed.add(e);
					}
				}
			});
			threads[t].start();
		}
		for (Thread th : threads) {
			th.join();
		}
		if (!failed.isEmpty()) {
			throw new Exception("creating or reading back objects failed", failed.get(0));
		}
	}

	// ======== Counter: one int64 at offset 0 ========

	private static final class Counters extends CrdtObjects {
		static final String PREFIX = "cnt/";
		private final String[] keys;

		Counters(KvInterface kvi, String phase, int n) {
			super(kvi, n);
			keys = new String[n];
			for (int o = 0; o < n; o++) {
				keys[o] = PREFIX + phase + "/" + o;
			}
		}

		@Override
		int keyCount() {
			return n;
		}

		@Override
		String keyAt(int i) {
			return keys[i];
		}

		@Override
		byte[] initialValue() {
			return MergeBytes.i64(0);
		}

		@Override
		void update(Object txn, int o, long elem) throws KvException, TxnException {
			long v = MergeBytes.getI64(read(txn, keys[o], 0, 8), 0);
			write(txn, keys[o], 0, MergeBytes.i64(v + 1));
		}

		// Only the total is known, so a lost and a doubly applied increment would cancel out
		// here. The set check tells the two apart.
		@Override
		Check verify(List<BitSet> acked, long[] attempts) throws Exception {
			final AtomicLong sum = new AtomicLong();
			inParallel(n, o -> {
				Object txn = kvi.begin();
				long v = MergeBytes.getI64(read(txn, keys[o], 0, 8), 0);
				finishRead(txn);
				sum.addAndGet(v);
			});
			long ackedTotal = 0;
			for (BitSet b : acked) {
				ackedTotal += b.cardinality();
			}
			Check c = new Check();
			c.reflected = sum.get();
			c.lost = Math.max(0, ackedTotal - c.reflected);
			c.ghost = Math.max(0, c.reflected - ackedTotal);
			return c;
		}
	}

	// ======== Grow-only set: [count u32][elem 8 B]... ========
	//
	// A set stops growing at `cap` elements: the merge function never drops an element, so an
	// unbounded set would outgrow what one object can hold, and the cost of a merge would drift
	// with its size during the run. Each logical set is therefore a row of prepared generations,
	// and an update that finds the current one full moves on to the next. Transactions that
	// started before a generation filled up may still add to it, at most one per thread.

	private static final class GrowSets extends CrdtObjects {
		static final String PREFIX = "set/";
		static final int ELEM = 8;
		private static final int HEADER = 4;

		// Generous bounds on update rates, used only to decide how many generations to prepare.
		private static final double MAX_RATE_ONE_SET = 100_000;
		private static final double MAX_RATE_ALL_SETS = 3_000_000;

		private final String phase;
		private final int cap;
		private final int gens;
		// Where updates currently go. Only a shortcut: whether a generation is full is decided
		// from the count in the transaction's own snapshot.
		private final AtomicIntegerArray current;

		GrowSets(KvInterface kvi, String phase, int n, int cap, int gens) {
			super(kvi, n);
			this.phase = phase;
			this.cap = cap;
			this.gens = gens;
			this.current = new AtomicIntegerArray(n);
		}

		static int generations(int n, int cap, int sec) {
			double perSet = Math.min(MAX_RATE_ONE_SET, MAX_RATE_ALL_SETS / n) * sec;
			return (int) Math.ceil(perSet / cap) + 1;
		}

		private String key(int o, int g) {
			return PREFIX + phase + "/" + o + "/" + g;
		}

		@Override
		int keyCount() {
			return Math.multiplyExact(n, gens);
		}

		@Override
		String keyAt(int i) {
			return key(i / gens, i % gens);
		}

		@Override
		byte[] initialValue() {
			return MergeBytes.i32(0);
		}

		@Override
		void update(Object txn, int o, long elem) throws KvException, TxnException {
			int g = current.get(o);
			String key = key(o, g);
			int count = MergeBytes.getI32(read(txn, key, 0, HEADER), 0);
			while (count >= cap) {
				if (g + 1 >= gens) {
					throw new ExhaustedException("set " + o + " used all " + gens + " generations");
				}
				current.compareAndSet(o, g, g + 1);
				g++;
				key = key(o, g);
				count = MergeBytes.getI32(read(txn, key, 0, HEADER), 0);
			}
			write(txn, key, HEADER + (long) count * ELEM, MergeBytes.i64(elem));
			write(txn, key, 0, MergeBytes.i32(count + 1));
		}

		@Override
		Check verify(List<BitSet> acked, long[] attempts) throws Exception {
			final AtomicLongArray[] seen = new AtomicLongArray[attempts.length];
			for (int t = 0; t < seen.length; t++) {
				seen[t] = new AtomicLongArray((int) (attempts[t] / 64) + 1);
			}
			final AtomicLong dup = new AtomicLong();
			final AtomicLong unknown = new AtomicLong();
			final AtomicLong maxElems = new AtomicLong();

			// Generations past the current one were never written.
			final List<String> used = new ArrayList<>();
			for (int o = 0; o < n; o++) {
				for (int g = 0; g <= current.get(o); g++) {
					used.add(key(o, g));
				}
			}
			inParallel(used.size(), i -> {
				Object txn = kvi.begin();
				String key = used.get(i);
				int count = MergeBytes.getI32(read(txn, key, 0, HEADER), 0);
				byte[] elems = count == 0 ? new byte[0] : read(txn, key, HEADER, count * ELEM);
				finishRead(txn);
				maxElems.accumulateAndGet(count, Math::max);
				for (int k = 0; k < count; k++) {
					long e = MergeBytes.getI64(elems, k * ELEM);
					long thread = e >>> 40;
					long seq = e & ((1L << 40) - 1);
					if (thread >= attempts.length || seq >= attempts[(int) thread]) {
						unknown.incrementAndGet(); // bytes no thread ever wrote
						continue;
					}
					int word = (int) (seq / 64);
					long bit = 1L << (seq % 64);
					if ((seen[(int) thread].getAndAccumulate(word, bit, (a, b) -> a | b) & bit) != 0) {
						dup.incrementAndGet();
					}
				}
			});

			Check c = new Check();
			c.dup = dup.get();
			c.ghost = unknown.get();
			c.maxElems = maxElems.get();
			for (int t = 0; t < seen.length; t++) {
				BitSet ack = acked.get(t);
				for (int seq = 0; seq < attempts[t]; seq++) {
					boolean present = (seen[t].get(seq / 64) & (1L << (seq % 64))) != 0;
					if (present) {
						c.reflected++;
						if (!ack.get(seq)) {
							c.ghost++;
						}
					} else if (ack.get(seq)) {
						c.lost++;
					}
				}
			}
			return c;
		}
	}
}
