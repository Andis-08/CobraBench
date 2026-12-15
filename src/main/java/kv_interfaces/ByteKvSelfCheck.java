package kv_interfaces;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import bench.Benchmark;
import kvstore.exceptions.KvException;
import main.Config;

/**
 * Checks the byte path (KvInterface getBytes / putBytes / readRange / writeRange) against the
 * backend a config selects, and prints one [BYTE_CHECK] line per check plus a summary.
 *
 * Usage, from the CobraBench root:
 *   mvn -q exec:java -Dexec.mainClass=kv_interfaces.ByteKvSelfCheck -Dexec.args=CONFIG.yaml
 *
 * Exit status 0 when every check passes, 1 otherwise. Keys are written under a per-run prefix,
 * so a persistent backend can be checked repeatedly. USE_INSTRUMENT is ignored: the byte path
 * is not instrumented, and the check talks to the backend directly.
 */
public class ByteKvSelfCheck {

	private static final int BLOCK = 4096;

	private final KvInterface kvi;
	private final boolean zns;
	private final String prefix;
	private final List<String> failures = new ArrayList<>();
	private int passed = 0;
	private int skipped = 0;

	private ByteKvSelfCheck(KvInterface kvi) {
		this.kvi = kvi;
		this.zns = kvi instanceof ZnsKv;
		this.prefix = "bytecheck/" + System.nanoTime() + "/";
	}

	public static void main(String[] args) {
		if (args.length != 1) {
			System.out.println("Usage: ByteKvSelfCheck config.yaml");
			System.exit(2);
		}
		Config.readConfig(args[0]);
		KvInterface kvi = Benchmark.getKvi(Config.get().LIB_TYPE, false);
		ByteKvSelfCheck check = new ByteKvSelfCheck(kvi);
		System.out.println("[BYTE_CHECK] backend=" + kvi.getClass().getSimpleName()
				+ " read_buffer=" + Config.get().ZNS_READ_BUFFER_SIZE + " prefix=" + check.prefix);

		int status;
		try {
			check.runAll();
			status = check.failures.isEmpty() ? 0 : 1;
		} catch (Throwable t) {
			t.printStackTrace();
			check.failures.add("unexpected: " + t);
			status = 1;
		}
		System.out.println("[BYTE_CHECK] result=" + (status == 0 ? "PASS" : "FAIL")
				+ " passed=" + check.passed + " failed=" + check.failures.size()
				+ " skipped=" + check.skipped);
		for (String f : check.failures) {
			System.out.println("[BYTE_CHECK]   failed: " + f);
		}

		// Same teardown as main.Main: SPDK thread state has to go before JVM shutdown.
		ZnsKv.cleanupZns();
		System.exit(status);
	}

	// ---------------------------------------------------------------------------------------

	private void runAll() throws Exception {
		final String obj = prefix + "obj";
		final byte[] pattern = pattern(2 * BLOCK);

		// 1. Raw bytes in, the same bytes out, with no length prefix in front of them.
		{
			Object txn = kvi.begin();
			boolean put = kvi.putBytes(txn, obj, pattern);
			boolean committed = kvi.commit(txn);
			txn = kvi.begin();
			byte[] got = kvi.getBytes(txn, obj);
			kvi.commit(txn);
			boolean sizeOk = got != null
					&& (zns ? got.length >= pattern.length && got.length % BLOCK == 0
							: got.length == pattern.length);
			report("1 putBytes/getBytes round trip",
					put && committed && sizeOk && prefixEquals(got, pattern),
					"put=" + put + " commit=" + committed + " len=" + (got == null ? -1 : got.length));
		}

		// 2. A range that crosses the boundary between block 0 and block 1.
		{
			Object txn = kvi.begin();
			byte[] got = kvi.readRange(txn, obj, BLOCK - 6, 20);
			kvi.commit(txn);
			report("2 readRange across a block boundary",
					got != null && Arrays.equals(got, Arrays.copyOfRange(pattern, BLOCK - 6, BLOCK + 14)),
					"got=" + (got == null ? "null" : got.length + " bytes"));
		}

		// 3. Partial writes, read back in the same transaction and after commit; the bytes
		//    around them keep their old values.
		final byte[] expected = pattern.clone();
		{
			byte[] a = fill(20, (byte) 0xAB);
			byte[] b = fill(16, (byte) 0xCD);
			Object txn = kvi.begin();
			boolean wa = kvi.writeRange(txn, obj, BLOCK - 10, a);
			boolean wb = kvi.writeRange(txn, obj, 5000, b);
			System.arraycopy(a, 0, expected, BLOCK - 10, a.length);
			System.arraycopy(b, 0, expected, 5000, b.length);
			byte[] own = kvi.readRange(txn, obj, BLOCK - 16, 32);
			boolean committed = kvi.commit(txn);
			report("3a writeRange, read your own writes",
					wa && wb && own != null
							&& Arrays.equals(own, Arrays.copyOfRange(expected, BLOCK - 16, BLOCK + 16)),
					"wa=" + wa + " wb=" + wb + " own=" + (own == null ? "null" : own.length + " bytes"));

			txn = kvi.begin();
			byte[] got = kvi.getBytes(txn, obj);
			kvi.commit(txn);
			report("3b writeRange, committed value", committed && prefixEquals(got, expected),
					"commit=" + committed + " len=" + (got == null ? -1 : got.length));
		}

		// 4. A key that does not exist.
		{
			String missing = prefix + "missing";
			Object txn = kvi.begin();
			byte[] whole = kvi.getBytes(txn, missing);
			byte[] range = kvi.readRange(txn, missing, 0, 16);
			kvi.abort(txn);
			report("4 missing key reads as null", whole == null && range == null,
					"getBytes=" + (whole == null ? "null" : whole.length + " bytes")
							+ " readRange=" + (range == null ? "null" : range.length + " bytes"));
		}

		// 5. A range in a block that was never written: ZNS cannot read it, RocksDB reads zeros.
		{
			String small = prefix + "small";
			Object txn = kvi.begin();
			kvi.writeRange(txn, small, 0, fill(100, (byte) 0x11));
			kvi.commit(txn);
			txn = kvi.begin();
			byte[] got = kvi.readRange(txn, small, 2 * BLOCK, 16);
			kvi.abort(txn);
			if (zns) {
				report("5 range in an unwritten block fails (ZNS)", got == null,
						"got=" + (got == null ? "null" : got.length + " bytes"));
			} else {
				report("5 range past the value reads zeros (RocksDB)",
						got != null && Arrays.equals(got, new byte[16]),
						"got=" + (got == null ? "null" : got.length + " bytes"));
			}
		}

		// 6. An object longer than the read buffer is refused, not truncated (ZNS only: the
		//    buffer is a ZNS setting).
		if (zns) {
			String big = prefix + "big";
			int cap = Config.get().ZNS_READ_BUFFER_SIZE;
			Object txn = kvi.begin();
			boolean put = kvi.putBytes(txn, big, pattern(cap + BLOCK));
			kvi.commit(txn);
			txn = kvi.begin();
			boolean refused = false;
			try {
				kvi.getBytes(txn, big);
			} catch (KvException e) {
				refused = true;
			}
			kvi.abort(txn);
			report("6 getBytes refuses an object larger than the read buffer", put && refused,
					"put=" + put + " refused=" + refused);
		} else {
			skip("6 getBytes refuses an object larger than the read buffer");
		}

		// 7. The String path still works beside it, on its own key.
		{
			String str = prefix + "str";
			Object txn = kvi.begin();
			boolean set = kvi.set(txn, str, "hello");
			kvi.commit(txn);
			txn = kvi.begin();
			String got = kvi.get(txn, str);
			kvi.commit(txn);
			report("7 String path unchanged", set && "hello".equals(got), "got=" + got);
		}
	}

	// ---------------------------------------------------------------------------------------

	private void report(String name, boolean ok, String detail) {
		System.out.println("[BYTE_CHECK] " + (ok ? "PASS" : "FAIL") + " " + name + " (" + detail + ")");
		if (ok) {
			passed++;
		} else {
			failures.add(name + " (" + detail + ")");
		}
	}

	private void skip(String name) {
		System.out.println("[BYTE_CHECK] SKIP " + name + " (not this backend)");
		skipped++;
	}

	/** Every byte value, repeated: a String round trip or a length prefix would show. */
	private static byte[] pattern(int n) {
		byte[] b = new byte[n];
		for (int i = 0; i < n; i++) {
			b[i] = (byte) (i * 7 + (i >>> 8));
		}
		return b;
	}

	private static byte[] fill(int n, byte v) {
		byte[] b = new byte[n];
		Arrays.fill(b, v);
		return b;
	}

	private static boolean prefixEquals(byte[] got, byte[] want) {
		return got != null && got.length >= want.length
				&& Arrays.equals(Arrays.copyOfRange(got, 0, want.length), want);
	}
}
