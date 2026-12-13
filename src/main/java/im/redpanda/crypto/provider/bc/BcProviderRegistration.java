package im.redpanda.crypto.provider.bc;

import java.security.Security;
import org.bouncycastle.jce.provider.BouncyCastleProvider;

/**
 * Registers the Bouncy Castle JCA provider — the one place for what {@code Security.addProvider(new
 * BouncyCastleProvider())} does in several static initializers today.
 *
 * <p>As before, the provider is appended <em>behind</em> the JDK providers, so algorithm lookups
 * without a provider name (AES-GCM, SHA-256, {@code SecureRandom}) keep resolving to the JDK.
 */
public final class BcProviderRegistration {

  private static final Object LOCK = new Object();

  private BcProviderRegistration() {}

  /** Idempotent and thread-safe: registers the provider unless one named "BC" is installed. */
  public static void ensureRegistered() {
    synchronized (LOCK) {
      if (Security.getProvider(BouncyCastleProvider.PROVIDER_NAME) == null) {
        Security.addProvider(new BouncyCastleProvider());
      }
    }
  }
}
