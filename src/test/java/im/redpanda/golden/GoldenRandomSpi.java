package im.redpanda.golden;

import java.security.SecureRandom;
import java.security.SecureRandomSpi;

/**
 * The {@code SecureRandom} behind every {@code new SecureRandom()} of the test JVM.
 *
 * <p>Outside of a {@link GoldenRandom} activation it is a plain pass-through to an instance of the
 * JDK's real default PRNG (one per {@code SecureRandom} object, as without this provider). On a
 * thread that activated {@link GoldenRandom} it serves the bytes of that activation's deterministic
 * stream instead — whichever {@code SecureRandom} object the production code happens to hold.
 */
public final class GoldenRandomSpi extends SecureRandomSpi {

  private static final long serialVersionUID = 1L;

  private final transient SecureRandom real = GoldenRandom.newRealRandom();

  /** Instantiated reflectively by the JCA ({@code Provider.Service#newInstance}). */
  public GoldenRandomSpi() {
    // nothing to do: the delegate is created in the field initialiser
  }

  @Override
  protected void engineSetSeed(byte[] seed) {
    if (GoldenRandom.activeStream() == null) {
      real.setSeed(seed);
    }
    // deterministic mode: the stream is defined by the activation seed alone
  }

  @Override
  protected void engineNextBytes(byte[] bytes) {
    GoldenRandom.Stream stream = GoldenRandom.activeStream();
    if (stream == null) {
      real.nextBytes(bytes);
    } else {
      stream.fill(bytes);
    }
  }

  @Override
  protected byte[] engineGenerateSeed(int numBytes) {
    GoldenRandom.Stream stream = GoldenRandom.activeStream();
    if (stream == null) {
      return real.generateSeed(numBytes);
    }
    byte[] seed = new byte[numBytes];
    stream.fill(seed);
    return seed;
  }
}
