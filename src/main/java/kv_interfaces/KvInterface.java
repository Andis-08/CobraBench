package kv_interfaces;

import kvstore.exceptions.KvException;
import kvstore.exceptions.TxnException;

public interface KvInterface {
	
	public Object begin() throws KvException,TxnException;
	public boolean commit(Object txn) throws KvException,TxnException;
	public boolean abort(Object txn) throws KvException,TxnException;
	public boolean insert(Object txn, String key, String value) throws KvException,TxnException;
	public boolean delete(Object txn, String key) throws KvException,TxnException;
	public String get(Object txn, String key) throws KvException,TxnException;
	public boolean set(Object txn, String key, String value) throws KvException,TxnException;
	
	// the client is responsible to call rollback() when it catches a TxnExecption
	// and if the client wants to manually abort a txn, then only abort() is needed to call.
	public boolean rollback(Object txn);
	public boolean isalive(Object txn);
	public long getTxnId(Object txn);
	public Object getTxn(long txnid);
	public boolean isInstrumented();

	// ======== Byte path ========
	//
	// Values stored as raw bytes, with no length prefix and no String conversion, so that the
	// bytes an application lays out are the bytes the storage engine sees. A merge function
	// registered with the ZNS engine reads object formats at fixed offsets, which the String
	// path cannot give it: that path prepends a 4-byte length, and an arbitrary byte[] does
	// not survive a round trip through String.
	//
	// Contract, shared by every backend that implements it:
	//  - One key, one path. A key written through the byte path is never read or written
	//    through the String methods above, and the reverse; the two formats do not mix.
	//  - Formats carry their own length (a count field, a fixed size). A backend may return
	//    more bytes than were written: the ZNS engine stores whole 4 KiB blocks and pads the
	//    last one with zeros, and putBytes over a longer value leaves that value's tail in
	//    place there, while RocksDB replaces the value. Bytes past what the application wrote
	//    are not part of the contract.
	//  - There is no byte-path delete. Objects that take part in merges are created up front
	//    and never removed.
	//  - Writing an empty value is an error.
	//  - The default implementations throw: a backend without the byte path fails loudly.

	/**
	 * Reads the whole value.
	 *
	 * @return the stored bytes (possibly with trailing padding), or null if the key does not
	 *         exist
	 */
	public default byte[] getBytes(Object txn, String key) throws KvException, TxnException {
		throw new UnsupportedOperationException(getClass().getSimpleName() + " has no byte path");
	}

	/**
	 * Writes {@code value} at offset 0, creating the key if it does not exist.
	 */
	public default boolean putBytes(Object txn, String key, byte[] value)
			throws KvException, TxnException {
		throw new UnsupportedOperationException(getClass().getSimpleName() + " has no byte path");
	}

	/**
	 * Reads {@code length} bytes starting at {@code offset}. The range must lie within what has
	 * been written: on ZNS a range that reaches a 4 KiB block never written fails.
	 *
	 * @return exactly {@code length} bytes, or null if the key does not exist or the range
	 *         cannot be read
	 */
	public default byte[] readRange(Object txn, String key, long offset, int length)
			throws KvException, TxnException {
		throw new UnsupportedOperationException(getClass().getSimpleName() + " has no byte path");
	}

	/**
	 * Writes {@code data} at {@code offset}, leaving the rest of the value as it was. Creates the
	 * key if it does not exist; a key created this way should start at offset 0, since on ZNS
	 * the blocks in front of the first write are never readable.
	 */
	public default boolean writeRange(Object txn, String key, long offset, byte[] data)
			throws KvException, TxnException {
		throw new UnsupportedOperationException(getClass().getSimpleName() + " has no byte path");
	}

}