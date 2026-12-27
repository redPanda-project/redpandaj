/**
 * BouncyCastle / JCA adapters behind the ports of {@code im.redpanda.crypto}: one class per
 * algorithm, plus {@link im.redpanda.crypto.provider.bc.BcAlgorithmProvider} (found through {@link
 * java.util.ServiceLoader}) and {@link im.redpanda.crypto.provider.bc.BcProviderRegistration}.
 *
 * <p>This is the only package that may refer to {@code org.bouncycastle} and {@code javax.crypto}
 * (SPEC-crypto-agility §8.1) — enforced by {@code BoundedContextArchitectureTest}: this package may
 * use the ports, BouncyCastle, {@code javax.crypto}, {@code java.security} and the allow-listed
 * pure JDK, no other context, and no randomness but {@link java.security.SecureRandom}. The adapter
 * classes are package-private on purpose: everything else reaches them through the ports.
 */
package im.redpanda.crypto.provider.bc;
