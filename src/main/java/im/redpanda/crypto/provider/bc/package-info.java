/**
 * BouncyCastle / JCA adapters behind the ports of {@code im.redpanda.crypto}: one class per
 * algorithm, plus {@link im.redpanda.crypto.provider.bc.BcAlgorithmProvider} (found through {@link
 * java.util.ServiceLoader}) and {@link im.redpanda.crypto.provider.bc.BcProviderRegistration}.
 *
 * <p>This is the only package that may refer to {@code org.bouncycastle} and {@code javax.crypto}
 * (SPEC-crypto-agility §8.1) — enforced by {@code BoundedContextArchitectureTest} from step 07 of
 * T189 on; until then the legacy call sites outside this package still exist. The adapter classes
 * are package-private on purpose: everything else reaches them through the ports.
 */
package im.redpanda.crypto.provider.bc;
