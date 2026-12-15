package im.redpanda.crypto.provider.bc;

import java.security.Security;
import org.bouncycastle.jce.provider.BouncyCastleProvider;

/**
 * Registers the Bouncy Castle JCA provider — the one place for what {@code Security.addProvider(new
 * BouncyCastleProvider())} does in several static initializers today.
 *
 * <p>As before, the provider is appended <em>behind</em> the JDK providers, so algorithm lookups
 * without a provider name (AES-GCM, SHA-256, {@code SecureRandom}) keep resolving to the JDK.
 *
 * <p><b>Not required by any code path today.</b> Nothing asks for the provider "BC" by name (no
 * {@code getInstance(..., "BC")}); the adapters use Bouncy Castle's lightweight API directly, and
 * the JCA lookups resolve to SUN/SunJCE because "BC" comes last. The registration is kept only for
 * behavioural parity with {@code 0bcb045} (the provider list a running node shows stays the same)
 * and can be removed once nothing expects provider "BC" to be installed; the test that pins it is
 * {@code BcAlgorithmProviderTest.providerRegistrationIsIdempotentAndKeepsTheJdkFirst}.
 */
public final class BcProviderRegistration {

  private BcProviderRegistration() {}

  /**
   * Idempotent and thread-safe: registers the provider unless one named "BC" is installed.
   *
   * <p>No lock of our own: {@link Security#addProvider} is synchronized and refuses a second
   * provider of the same name (it returns -1), so two racing callers still end up with exactly one
   * "BC". The lookup in front only saves building a provider object that would be thrown away.
   */
  public static void ensureRegistered() {
    if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
      Security.addProvider(new BouncyCastleProvider());
    }
  }
}
