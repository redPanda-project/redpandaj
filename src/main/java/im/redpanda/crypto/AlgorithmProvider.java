package im.redpanda.crypto;

import java.util.Optional;

/**
 * Service provider interface through which adapters hand their port implementations to the
 * registry: one lookup per role, by {@link AlgId}.
 *
 * <p>Implementations are discovered with {@link java.util.ServiceLoader} ({@code
 * META-INF/services/im.redpanda.crypto.AlgorithmProvider}), so that nothing outside the adapter
 * package refers to an adapter class. Tests may construct a provider directly and hand it to a
 * registry.
 *
 * <p>A lookup returns the same stateless, thread-safe instance on every call, or empty if this
 * provider does not implement the algorithm in that role.
 */
public interface AlgorithmProvider {

  Optional<Kem> kem(AlgId algId);

  Optional<DiffieHellman> diffieHellman(AlgId algId);

  Optional<Signer> signer(AlgId algId);

  Optional<Verifier> verifier(AlgId algId);

  Optional<Aead> aead(AlgId algId);

  Optional<Kdf> kdf(AlgId algId);
}
