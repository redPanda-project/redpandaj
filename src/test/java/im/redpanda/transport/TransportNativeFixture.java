package im.redpanda.transport;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 10): AES-GCM in a native library, out of reach of every rule that reads class files. Test source
 * only, never run.
 */
public final class TransportNativeFixture {

  private TransportNativeFixture() {}

  static native byte[] aesGcmSeal(byte[] key, byte[] nonce, byte[] plaintext);

  public static void load() {
    System.loadLibrary("aesgcm");
    Runtime.getRuntime().load("/tmp/libaesgcm.so");
  }
}
