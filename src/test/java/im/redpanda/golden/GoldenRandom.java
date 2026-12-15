package im.redpanda.golden;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.Provider;
import java.security.SecureRandom;
import java.security.Security;
import java.util.Arrays;

/**
 * Fixed randomness for the golden tests — without any seam in production code.
 *
 * <p><b>Why.</b> The golden tests pin the exact bytes the node produces (handshake keys and frames,
 * garlic packets, padded DHT records, ...). Those bytes depend on randomness that production code
 * draws from {@code new SecureRandom()} objects it keeps in {@code static final} fields, instance
 * fields or locals. The MS-CA refactoring moves these fields around, so the tests cannot reach in
 * and replace them — and they must not be edited while the refactoring runs.
 *
 * <p><b>How.</b> {@link GoldenRandomProvider} is installed at JCA provider position 1 before any
 * production class is loaded (see {@link GoldenRandomBootstrapEngine}). From then on every {@code
 * new SecureRandom()} in the JVM is a {@link GoldenRandomSpi}, which
 *
 * <ul>
 *   <li>normally delegates to the JDK's real default PRNG — all other tests behave as before, and
 *   <li>on a thread inside {@link #activate(String)} serves a deterministic byte stream: {@code
 *       SHA-256(seed || counter_be64)} for counter 0, 1, 2, ..., concatenated. There is one stream
 *       per activation; every {@code SecureRandom} object used on that thread reads from it, in
 *       call order.
 * </ul>
 *
 * <p>Consequently a golden value changes if, and only if, the production code changes the order or
 * the sizes of its random draws, or what it computes from them — which is exactly what
 * "byte-identical" means for the refactoring.
 *
 * <p><b>Never vacuous.</b> {@link #activate(String)} refuses to start unless the provider was
 * installed by the bootstrap (a later, lazy install would miss {@code static final SecureRandom}
 * fields of classes loaded earlier in a reused Surefire fork) and unless a canary draw through a
 * fresh {@code new SecureRandom()} really returns the deterministic bytes.
 *
 * <p>Only flows that draw their randomness on the calling thread are deterministic; anything a
 * production flow hands to another thread keeps real randomness.
 */
public final class GoldenRandom {

  /** Who installed the provider; {@code null} until {@link #install(String)} ran. */
  private static volatile String installedBy;

  /** The JDK default PRNG as it was before the provider was installed. */
  private static volatile String realAlgorithm;

  private static volatile Provider realProvider;

  /** The call stack of the install, as evidence of when in the JVM's life it happened. */
  private static volatile String installStack;

  /**
   * What {@link #install(String)} threw, if it failed. Kept instead of thrown: the install runs in
   * the static initialiser of {@link GoldenRandomBootstrapEngine}, which the launcher loads through
   * {@code ServiceLoader} — an exception there would abort every test of the JVM, not only the
   * golden ones. {@link #assertEffective()} reports it in the golden tests.
   */
  private static volatile Throwable installFailure;

  private static final ThreadLocal<Stream> ACTIVE = new ThreadLocal<>();

  static final String BOOTSTRAP = "GoldenRandomBootstrapEngine";

  private static final String CANARY_SEED = "redpanda-golden-canary";

  private GoldenRandom() {}

  /**
   * Installs the provider at position 1. Idempotent. Called by {@link GoldenRandomBootstrapEngine}
   * when the JUnit Platform launcher is created, i.e. before any test or production class is
   * initialised.
   */
  static synchronized void install(String by) {
    if (installedBy != null || installFailure != null) {
      return;
    }
    try {
      SecureRandom jdkDefault = new SecureRandom();
      realAlgorithm = jdkDefault.getAlgorithm();
      realProvider = jdkDefault.getProvider();
      Security.insertProviderAt(new GoldenRandomProvider(), 1);
      StringBuilder stack = new StringBuilder();
      for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
        stack.append(frame.getClassName()).append('.').append(frame.getMethodName()).append('\n');
      }
      installStack = stack.toString();
      installedBy = by;
    } catch (Throwable t) {
      // never take the launcher (and with it every test of the JVM) down; see installFailure
      installFailure = t;
    }
  }

  /** What the install threw, or {@code null}. */
  static Throwable installFailure() {
    return installFailure;
  }

  /** A fresh instance of the PRNG {@code new SecureRandom()} would have returned without us. */
  static SecureRandom newRealRandom() {
    try {
      return SecureRandom.getInstance(realAlgorithm, realProvider);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("the JDK default PRNG vanished: " + realAlgorithm, e);
    }
  }

  static Stream activeStream() {
    return ACTIVE.get();
  }

  static String installedBy() {
    return installedBy;
  }

  static String installStack() {
    return installStack;
  }

  static String realAlgorithm() {
    return realAlgorithm;
  }

  /**
   * Switches the calling thread to the deterministic stream for {@code seed} until the returned
   * session is closed. Use with try-with-resources. Activations do not nest.
   *
   * @throws AssertionError if deterministic randomness cannot be guaranteed for this JVM
   */
  public static Session activate(String seed) {
    if (ACTIVE.get() != null) {
      throw new IllegalStateException("GoldenRandom is already active on this thread");
    }
    assertEffective();
    Stream stream = new Stream(seed);
    ACTIVE.set(stream);
    return new Session(stream);
  }

  /**
   * Proves that deterministic mode is in effect for every {@code SecureRandom} of this JVM — the
   * ones created from now on (canary) and the ones production classes created earlier (bootstrap).
   */
  static void assertEffective() {
    if (installFailure != null) {
      throw new AssertionError(
          "GoldenRandom: installing " + GoldenRandomProvider.NAME + " failed", installFailure);
    }
    if (!BOOTSTRAP.equals(installedBy)) {
      throw new AssertionError(
          "GoldenRandom: the provider was not installed by "
              + BOOTSTRAP
              + " (installedBy="
              + installedBy
              + "). The golden tests need it at JCA position 1 before any production class is"
              + " loaded; check src/test/resources/META-INF/services/"
              + "org.junit.platform.engine.TestEngine and that the test runs on the JUnit"
              + " Platform.");
    }
    byte[] expected = streamBytes(CANARY_SEED, 0, 48);
    byte[] actual = new byte[48];
    Stream canary = new Stream(CANARY_SEED);
    ACTIVE.set(canary);
    try {
      SecureRandom fresh = new SecureRandom();
      fresh.nextBytes(actual);
    } finally {
      ACTIVE.remove();
    }
    if (!Arrays.equals(expected, actual)) {
      throw new AssertionError(
          "GoldenRandom: canary failed, new SecureRandom() is not deterministic. JCA providers: "
              + Arrays.toString(Security.getProviders())
              + " — something moved "
              + GoldenRandomProvider.NAME
              + " away from position 1 or registered another SecureRandom in front of it.");
    }
  }

  /**
   * The bytes {@code [offset, offset + length)} of the stream for {@code seed}, computed without
   * touching any {@code SecureRandom}. Lets a test say "the first 32 random bytes of this flow are
   * the ephemeral private key" and cross-check production output against an independent
   * computation.
   */
  public static byte[] streamBytes(String seed, long offset, int length) {
    byte[] seedBytes = seed.getBytes(StandardCharsets.UTF_8);
    byte[] out = new byte[length];
    for (int i = 0; i < length; i++) {
      long position = offset + i;
      byte[] block = block(seedBytes, position / 32);
      out[i] = block[(int) (position % 32)];
    }
    return out;
  }

  private static byte[] block(byte[] seedBytes, long counter) {
    try {
      MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
      sha256.update(seedBytes);
      sha256.update(ByteBuffer.allocate(8).putLong(counter).array());
      return sha256.digest();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** One deterministic stream; confined to the thread that activated it. */
  static final class Stream {
    private final byte[] seedBytes;
    private long counter;
    private byte[] block = new byte[0];
    private int blockPosition;
    private long bytesDrawn;

    Stream(String seed) {
      this.seedBytes = seed.getBytes(StandardCharsets.UTF_8);
    }

    void fill(byte[] out) {
      for (int i = 0; i < out.length; i++) {
        if (blockPosition == block.length) {
          block = block(seedBytes, counter++);
          blockPosition = 0;
        }
        out[i] = block[blockPosition++];
      }
      bytesDrawn += out.length;
    }

    long bytesDrawn() {
      return bytesDrawn;
    }
  }

  /** An activation; closing it returns the thread to real randomness. */
  public static final class Session implements AutoCloseable {
    private final Stream stream;

    private Session(Stream stream) {
      this.stream = stream;
    }

    /** Random bytes the flow has consumed so far — pinned too, it is part of "same draws". */
    public long bytesDrawn() {
      return stream.bytesDrawn();
    }

    @Override
    public void close() {
      if (ACTIVE.get() != stream) {
        throw new IllegalStateException(
            "GoldenRandom session closed on another thread or twice: "
                + new String(stream.seedBytes, StandardCharsets.UTF_8));
      }
      ACTIVE.remove();
    }
  }
}
