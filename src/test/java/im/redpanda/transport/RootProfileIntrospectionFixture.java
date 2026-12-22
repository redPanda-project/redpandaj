package im.redpanda.transport;

import im.redpanda.crypto.suite.RootSignatureSet;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: protocol code that asks a root
 * profile what it is. Test source only.
 */
public final class RootProfileIntrospectionFixture {

  private RootProfileIntrospectionFixture() {}

  public static String nameOfAProfile(RootSignatureSet profile) {
    return profile.name();
  }

  public static Object algorithmsOfAProfile(RootSignatureSet profile) {
    return profile.algIds();
  }
}
