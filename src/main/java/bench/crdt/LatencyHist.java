package bench.crdt;

/**
 * Latency histogram for one thread: 32 linear buckets per power of two, so a reported value is
 * within about 3% of the true one. Not thread-safe; merge the per-thread ones at the end.
 */
final class LatencyHist {
	private static final int SUB_BITS = 5;
	private static final int SUB = 1 << SUB_BITS;

	private final long[] buckets = new long[(64 - SUB_BITS + 1) * SUB];
	private long total = 0;

	void add(long ns) {
		buckets[index(Math.max(0, ns))]++;
		total++;
	}

	void merge(LatencyHist other) {
		for (int i = 0; i < buckets.length; i++) {
			buckets[i] += other.buckets[i];
		}
		total += other.total;
	}

	/** The value below or at which a fraction {@code q} of the samples lie; 0 with no samples. */
	double quantileUs(double q) {
		if (total == 0) {
			return 0;
		}
		long rank = Math.max(1, (long) Math.ceil(q * total));
		long seen = 0;
		for (int i = 0; i < buckets.length; i++) {
			seen += buckets[i];
			if (seen >= rank) {
				return midpoint(i) / 1000.0;
			}
		}
		throw new IllegalStateException("histogram total does not match its buckets");
	}

	private static int index(long v) {
		if (v < SUB) {
			return (int) v;
		}
		int shift = 63 - Long.numberOfLeadingZeros(v) - SUB_BITS;
		return (shift + 1) * SUB + (int) ((v >>> shift) - SUB);
	}

	private static double midpoint(int index) {
		if (index < SUB) {
			return index;
		}
		int shift = index / SUB - 1;
		double low = (double) (SUB + index % SUB) * (1L << shift);
		return low + (1L << shift) / 2.0;
	}
}
