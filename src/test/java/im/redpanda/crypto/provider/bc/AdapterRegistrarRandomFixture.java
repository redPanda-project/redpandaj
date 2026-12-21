package im.redpanda.crypto.provider.bc;

import java.security.SecureRandom;
import org.bouncycastle.crypto.CipherParameters;
import org.bouncycastle.crypto.CryptoServicesConstraints;
import org.bouncycastle.crypto.CryptoServicesRegistrar;
import org.bouncycastle.crypto.params.ParametersWithRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (step 07, review pass 1, finding
 * 1): an adapter that lets BouncyCastle draw from its process-wide default randomness, which
 * anybody can replace through {@code CryptoServicesRegistrar.setSecureRandom}. Test source only,
 * never run.
 */
public final class AdapterRegistrarRandomFixture {

  private AdapterRegistrarRandomFixture() {}

  /** The overload without a random source: BouncyCastle fills in the registrar's default. */
  public static CipherParameters withoutRandom(CipherParameters key) {
    return new ParametersWithRandom(key);
  }

  public static SecureRandom registrarDefault() {
    return CryptoServicesRegistrar.getSecureRandom();
  }

  public static SecureRandom registrarDefaultOr(SecureRandom random) {
    return CryptoServicesRegistrar.getSecureRandom(random);
  }

  public static void replaceTheDefault(SecureRandom random) {
    CryptoServicesRegistrar.setSecureRandom(random);
  }

  /** Allowed: the adapter's own source handed to BouncyCastle. */
  public static CipherParameters allowedWithRandom(CipherParameters key, SecureRandom random) {
    return new ParametersWithRandom(key, random);
  }

  /** Allowed by this rule (not by the class list): a registrar member that is no randomness. */
  public static CryptoServicesConstraints allowedConstraints() {
    return CryptoServicesRegistrar.getServicesConstraints();
  }
}
