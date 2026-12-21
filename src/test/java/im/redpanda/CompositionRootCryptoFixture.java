package im.redpanda;

import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import java.security.SecureRandom;

/**
 * Fixture for {@code BoundedContextArchitectureTest}: a class in the composition-root package that
 * does the one thing the root is allowed to do with the adapter package (install the provider) and
 * one thing it is not (randomness of its own). Test source only, so it never reaches the production
 * class set the real rules check.
 */
public final class CompositionRootCryptoFixture {

  private CompositionRootCryptoFixture() {}

  public static void register() {
    BcProviderRegistration.ensureRegistered();
  }

  public static int ownRandom() {
    return new SecureRandom().nextInt();
  }
}
