package im.redpanda;

import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import java.security.SecureRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in the composition-root
 * package that is not the root. It does what only {@code App} may do with the adapter package
 * (install the provider) and what nobody outside the two homes may do (randomness of its own); the
 * package alone exempts it from neither. Test source only, so it never reaches the production class
 * set the real rules check.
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
