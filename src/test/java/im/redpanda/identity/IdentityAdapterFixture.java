package im.redpanda.identity;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: an {@code identity} class that
 * names a crypto adapter instead of going through the ports. Test source only, so it never reaches
 * the production class set the real rule checks.
 */
public final class IdentityAdapterFixture {

  private IdentityAdapterFixture() {}

  public static String describe() {
    return BcAlgorithmProvider.class.getName();
  }
}
