package im.redpanda.golden;

import java.security.Provider;
import java.util.Map;

/**
 * Test-only JCA provider with exactly one service: the {@code SecureRandom} implementation {@link
 * GoldenRandomSpi}. Installed at provider position 1 by {@link GoldenRandomBootstrapEngine}, so
 * every {@code new SecureRandom()} in the test JVM is backed by {@link GoldenRandomSpi}.
 *
 * <p>See {@link GoldenRandom} for what that buys and why it needs no seam in production code.
 */
public final class GoldenRandomProvider extends Provider {

  private static final long serialVersionUID = 1L;

  static final String NAME = "RedpandaGoldenRandom";
  static final String ALGORITHM = "GoldenDelegating";

  public GoldenRandomProvider() {
    super(NAME, "1.0", "redpandaj golden tests: thread-scoped deterministic SecureRandom");
    // ThreadSafe=true keeps java.security.SecureRandom from serialising nextBytes() on the
    // instance, exactly as for the JDK's NativePRNG/DRBG this provider delegates to.
    putService(
        new Service(
            this,
            "SecureRandom",
            ALGORITHM,
            GoldenRandomSpi.class.getName(),
            null,
            Map.of("ThreadSafe", "true")));
  }
}
