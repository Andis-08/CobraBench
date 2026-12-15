package site.ycsb.db;

public class ZnsTxClient {
    static {
        System.loadLibrary("zns_tx_jni");
    }

    // Signature must match the JNI handler in jni/zns_tx_jni.cpp (9 args).
    // The previous 3-arg declaration was a silent mismatch: the JNI symbol reads
    // 6 extra slots off the stack regardless, so the extra args here were undefined
    // garbage that happened to land in valid ranges most of the time.
    public static native int nativeInitTx(int isolationLevel, int durabilityLevel, boolean enableRecovery,
        boolean enableNodeCheckpointing, boolean enablePeriodicGc, boolean enableEval,
        boolean enableBatchedNodeCheckpoint, boolean enableDebug, int driveCount);
    public static native void nativeCleanTx();
    public static native int nativeBeginTx();
    public static native int nativeEndTx();
    public static native int nativeAbortTx();
    public static native int nativeCreateObj(String objKey);
    public static native int nativeWriteObj(String objKey, long offset, byte[] data);
    public static native byte[] nativeReadObj(String objKey, long offset, int length);
    public static native int nativePutObj(String objKey, byte[] data);
    public static native byte[] nativeGetObj(String objKey, int maxLength);

    // Application-defined merge (jni/merge_functions.hpp). fn names a C++ merge function in
    // the JNI library; integers in params and in objects are little-endian.
    // 0 on success; -1 empty prefix, -2 overlapping prefix, -3 unknown fn, -4 bad params.
    public static native int nativeRegisterMerge(String prefix, String fn, byte[] params);
    // What this thread's last commit installed for a registered key, or null.
    public static native byte[] nativeLastCommittedValue(String objKey);
    public static native byte[] nativeLastCommittedRange(String objKey, long offset, int length);
}
