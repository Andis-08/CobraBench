package kv_interfaces;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import kvstore.exceptions.KvException;
import kvstore.exceptions.TxnException;
import site.ycsb.db.ZnsTxClient;
import main.Config;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ZnsKv implements KvInterface {
    private static final Logger logger = LoggerFactory.getLogger(ZnsKv.class);

    // Harness-level tombstone: native putObj rejects empty payloads and has no
    // deleteObj, so we emulate delete by writing this sentinel and translating
    // it back to null on read.
    private static final byte[] TOMBSTONE =
        "__ZNS_TOMBSTONE__".getBytes(StandardCharsets.UTF_8);

    // Native reads return data padded with 0x00 up to the next 4KB block
    // boundary, so we prepend a big-endian 32-bit payload length and use it on
    // read to trim back to the exact bytes that were written.
    private static final int LENGTH_PREFIX_BYTES = 4;

    // We only want to initialize the native connection once per process
    private static ZnsKv instance = null;
    private static boolean isInitialized = false;
    
    public synchronized static ZnsKv getInstance() {
        if (instance == null) {
            instance = new ZnsKv();
        }
        return instance;
    }
    
    public ZnsKv() {
        if (!isInitialized) {
            // First time initialization
            Config cfg = Config.get();
            int isolation = cfg.ISOLATION_LEVEL;
            int durability = cfg.DURABILITY_LEVEL;
            boolean enableRecovery = cfg.ENABLE_RECOVERY;
            boolean enableNodeCheckpointing = cfg.ENABLE_NODE_CHECKPOINTING;
            boolean enablePeriodicGc = cfg.ENABLE_PERIODIC_GC;
            boolean enableEval = cfg.ENABLE_EVAL;
            boolean enableBatchedNodeCheckpoint = cfg.ENABLE_BATCHED_NODE_CHECKPOINT;
            boolean enableDebug = cfg.ENABLE_DEBUG;
            int driveCount = cfg.DRIVE_COUNT;

            logger.info("Initializing ZnsKv with Isolation={}, Durability={}, Recovery={}, "
                        + "Checkpoint={}, BatchedCheckpoint={}, PeriodicGC={}, Eval={}, Debug={}, "
                        + "DriveCount={}",
                        isolation, durability, enableRecovery,
                        enableNodeCheckpointing, enableBatchedNodeCheckpoint, enablePeriodicGc,
                        enableEval, enableDebug, driveCount);

            int result = ZnsTxClient.nativeInitTx(
                isolation, durability, enableRecovery,
                enableNodeCheckpointing,
                enablePeriodicGc,
                enableEval,
                enableBatchedNodeCheckpoint,
                enableDebug,
                driveCount);
            if (result != 0) {
                throw new RuntimeException("ZnsTxClient.nativeInitTx failed with code: " + result);
            }

            isInitialized = true;
        }
    }
    
    public synchronized static void cleanupZns() {
        if (isInitialized) {
            logger.info("Cleaning up native ZNS TX manually due to SPDK JNI threading constraints...");
            try {
                ZnsTxClient.nativeCleanTx();
                logger.info("ZNS native cleanup successful.");
            } catch (Exception e) {
                logger.error("ZnsTxClient.nativeCleanTx failed", e);
            }
            isInitialized = false;
        }
    }

    @Override
    public Object begin() throws KvException, TxnException {
        long txId = ZnsTxClient.nativeBeginTx();
        return txId;
    }

    @Override
    public boolean commit(Object txn) throws KvException, TxnException {
        int result = ZnsTxClient.nativeEndTx();
        return result == 0;
    }

    @Override
    public boolean abort(Object txn) throws KvException, TxnException {
        int result = ZnsTxClient.nativeAbortTx();
        return result == 0;
    }

    @Override
    public boolean insert(Object txn, String key, String value) throws KvException, TxnException {
        byte[] payload = value.isEmpty() ? TOMBSTONE : value.getBytes();
        byte[] wrapped = withLengthPrefix(payload);
        int result = ZnsTxClient.nativePutObj(key, wrapped);
        // if (result != 0) {
        //     System.err.println("[ZNS-PUT-FAIL] key=" + key + " rc=" + result + " payloadLen=" + payload.length);
        // }
        return result == 0;
    }

    @Override
    public boolean delete(Object txn, String key) throws KvException, TxnException {
        int result = ZnsTxClient.nativePutObj(key, withLengthPrefix(TOMBSTONE));
        return result == 0;
    }

    @Override
    public String get(Object txn, String key) throws KvException, TxnException {
        byte[] data = ZnsTxClient.nativeGetObj(key, Config.get().ZNS_READ_BUFFER_SIZE);
        if (data == null || data.length < LENGTH_PREFIX_BYTES) return null;
        int len = ((data[0] & 0xFF) << 24)
                | ((data[1] & 0xFF) << 16)
                | ((data[2] & 0xFF) <<  8)
                |  (data[3] & 0xFF);
        if (len <= 0 || len > data.length - LENGTH_PREFIX_BYTES) return null;
        int start = LENGTH_PREFIX_BYTES;
        if (len == TOMBSTONE.length
                && Arrays.equals(data, start, start + len, TOMBSTONE, 0, TOMBSTONE.length)) {
            return null;
        }
        return new String(data, start, len);
    }

    private static byte[] withLengthPrefix(byte[] payload) {
        byte[] wrapped = new byte[LENGTH_PREFIX_BYTES + payload.length];
        int len = payload.length;
        wrapped[0] = (byte) (len >>> 24);
        wrapped[1] = (byte) (len >>> 16);
        wrapped[2] = (byte) (len >>>  8);
        wrapped[3] = (byte)  len;
        System.arraycopy(payload, 0, wrapped, LENGTH_PREFIX_BYTES, len);
        return wrapped;
    }

    @Override
    public boolean set(Object txn, String key, String value) throws KvException, TxnException {
        return insert(txn, key, value);
    }

    // ======== Byte path (KvInterface) ========
    //
    // The native calls as they are: no length prefix, no tombstone, no String conversion, so
    // offset 0 here is offset 0 for the engine and for any merge function registered on the key.

    // nativeGetObj returns only a prefix when the object does not fit, and says so on stderr
    // once per process. Asking for one block more than the configured cap makes the overflow
    // visible here instead: a result longer than the cap means the object is longer than it.
    private static final int OVERFLOW_PROBE_BYTES = 4096;

    @Override
    public byte[] getBytes(Object txn, String key) throws KvException, TxnException {
        final int cap = Config.get().ZNS_READ_BUFFER_SIZE;
        byte[] data = ZnsTxClient.nativeGetObj(key, cap + OVERFLOW_PROBE_BYTES);
        if (data != null && data.length > cap) {
            throw new KvException("getBytes: object " + key + " is larger than ZNS_READ_BUFFER_SIZE ("
                                  + cap + " bytes); raise it or read the object with readRange");
        }
        return data;
    }

    @Override
    public boolean putBytes(Object txn, String key, byte[] value) throws KvException, TxnException {
        if (value == null || value.length == 0) {
            throw new KvException("putBytes: empty value for " + key);
        }
        return ZnsTxClient.nativePutObj(key, value) == 0;
    }

    @Override
    public byte[] readRange(Object txn, String key, long offset, int length)
            throws KvException, TxnException {
        if (offset < 0 || length < 0) {
            throw new KvException("readRange: negative offset or length for " + key);
        }
        return ZnsTxClient.nativeReadObj(key, offset, length);
    }

    @Override
    public boolean writeRange(Object txn, String key, long offset, byte[] data)
            throws KvException, TxnException {
        if (offset < 0 || data == null || data.length == 0) {
            throw new KvException("writeRange: negative offset or empty data for " + key);
        }
        return ZnsTxClient.nativeWriteObj(key, offset, data) == 0;
    }

    // ======== Application-defined merge (KvInterface) ========

    @Override
    public void registerMerge(String prefix, String fn, byte[] params) throws KvException {
        int rc = ZnsTxClient.nativeRegisterMerge(prefix, fn, params == null ? new byte[0] : params);
        if (rc == 0) {
            return;
        }
        String why;
        switch (rc) {
            case -1: why = "empty prefix"; break;
            case -2: why = "prefix overlaps a registered prefix"; break;
            case -3: why = "no merge function named " + fn + " in the JNI library"; break;
            case -4: why = fn + " refuses these params"; break;
            default: why = "rc=" + rc; break;
        }
        throw new KvException("registerMerge(" + prefix + ", " + fn + "): " + why);
    }

    @Override
    public byte[] lastCommittedValue(String key) throws KvException {
        return ZnsTxClient.nativeLastCommittedValue(key);
    }

    @Override
    public byte[] lastCommittedRange(String key, long offset, int length) throws KvException {
        if (offset < 0 || length < 0) {
            throw new KvException("lastCommittedRange: negative offset or length for " + key);
        }
        return ZnsTxClient.nativeLastCommittedRange(key, offset, length);
    }

    @Override
    public boolean rollback(Object txn) {
        try {
            return abort(txn);
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public boolean isalive(Object txn) {
        return true; 
    }

    @Override
    public long getTxnId(Object txn) {
        return (Long) txn;
    }

    @Override
    public Object getTxn(long txnid) {
        return txnid;
    }

    @Override
    public boolean isInstrumented() {
        return false;
    }
}