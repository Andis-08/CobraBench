package kv_interfaces;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Little-endian integers for objects that a merge function reads.
 *
 * The C++ merge functions read integers in their native (x86, little-endian) order, while
 * java.nio.ByteBuffer defaults to big-endian: a counter written with a plain ByteBuffer would
 * reach the merge function byte-swapped. Every integer in a merge-registered object and in
 * registerMerge params goes through these helpers.
 */
public final class MergeBytes {

	private MergeBytes() {
	}

	private static ByteBuffer le(byte[] b) {
		return ByteBuffer.wrap(b).order(ByteOrder.LITTLE_ENDIAN);
	}

	public static long getI64(byte[] b, int at) {
		return le(b).getLong(at);
	}

	public static int getI32(byte[] b, int at) {
		return le(b).getInt(at);
	}

	public static void putI64(byte[] b, int at, long v) {
		le(b).putLong(at, v);
	}

	public static void putI32(byte[] b, int at, int v) {
		le(b).putInt(at, v);
	}

	/** A new 8-byte array holding {@code v}. */
	public static byte[] i64(long v) {
		byte[] b = new byte[8];
		putI64(b, 0, v);
		return b;
	}

	/** A new 4-byte array holding {@code v}. */
	public static byte[] i32(int v) {
		byte[] b = new byte[4];
		putI32(b, 0, v);
		return b;
	}
}
