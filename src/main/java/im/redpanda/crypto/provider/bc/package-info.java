/**
 * BouncyCastle / JCA adapters behind the ports of {@code im.redpanda.crypto}: one class per
 * algorithm, plus {@link im.redpanda.crypto.provider.bc.BcAlgorithmProvider} (found through {@link
 * java.util.ServiceLoader}) and {@link im.redpanda.crypto.provider.bc.BcProviderRegistration}.
 *
 * <p>This is the only package that may refer to {@code org.bouncycastle} and {@code javax.crypto}
 * (SPEC-crypto-agility §8.1). {@code BoundedContextArchitectureTest} enforces this package's row of
 * the §8.1 table from step 01 of T189 on: the ports, BouncyCastle, {@code javax.crypto}, {@code
 * java.security} and the whitelisted pure JDK, no other context, and no randomness but {@link
 * java.security.SecureRandom}. That the libraries appear nowhere else is enforced from step 07 on;
 * until then the legacy call sites outside this package still exist. The adapter classes are
 * package-private on purpose: everything else reaches them through the ports.
 */
package im.redpanda.crypto.provider.bc;
