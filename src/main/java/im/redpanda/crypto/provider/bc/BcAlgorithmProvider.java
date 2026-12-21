package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.util.Map;
import java.util.Optional;

/**
 * The {@link AlgorithmProvider} of this package: raw X25519, Ed25519, AES-256-GCM,
 * ChaCha20-Poly1305, HKDF-SHA-256 and HKDF-SHA-512. Registered in {@code
 * META-INF/services/im.redpanda.crypto.AlgorithmProvider}; the public no-arg constructor is what
 * {@link java.util.ServiceLoader} needs.
 *
 * <p>The adapters are stateless, so one instance of each is shared by all providers and threads.
 */
public final class BcAlgorithmProvider implements AlgorithmProvider {

  private static final BcX25519 X25519 = new BcX25519();
  private static final BcEd25519 ED25519 = new BcEd25519();
  private static final BcAes256Gcm AES_256_GCM = new BcAes256Gcm();
  private static final BcChaCha20Poly1305 CHACHA20_POLY1305 = new BcChaCha20Poly1305();
  private static final BcHkdfSha256 HKDF_SHA_256 = new BcHkdfSha256();
  private static final BcHkdfSha512 HKDF_SHA_512 = new BcHkdfSha512();
  private static final BcSha256 SHA_256 = new BcSha256();
  private static final BcSha512 SHA_512 = new BcSha512();

  private static final Map<AlgId, DiffieHellman> DIFFIE_HELLMAN = Map.of(X25519.algId(), X25519);
  private static final Map<AlgId, Signer> SIGNERS = Map.of(ED25519.algId(), ED25519);
  private static final Map<AlgId, Verifier> VERIFIERS = Map.of(ED25519.algId(), ED25519);
  private static final Map<AlgId, Aead> AEADS =
      Map.of(AES_256_GCM.algId(), AES_256_GCM, CHACHA20_POLY1305.algId(), CHACHA20_POLY1305);
  private static final Map<AlgId, Kdf> KDFS =
      Map.of(HKDF_SHA_256.algId(), HKDF_SHA_256, HKDF_SHA_512.algId(), HKDF_SHA_512);
  private static final Map<AlgId, Digest> DIGESTS =
      Map.of(SHA_256.algId(), SHA_256, SHA_512.algId(), SHA_512);

  /** No KEM in phase 1: protocol 23 runs raw X25519, not DHKEM. */
  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    return Optional.ofNullable(DIFFIE_HELLMAN.get(algId));
  }

  @Override
  public Optional<Signer> signer(AlgId algId) {
    return Optional.ofNullable(SIGNERS.get(algId));
  }

  @Override
  public Optional<Verifier> verifier(AlgId algId) {
    return Optional.ofNullable(VERIFIERS.get(algId));
  }

  @Override
  public Optional<Aead> aead(AlgId algId) {
    return Optional.ofNullable(AEADS.get(algId));
  }

  @Override
  public Optional<Kdf> kdf(AlgId algId) {
    return Optional.ofNullable(KDFS.get(algId));
  }

  @Override
  public Optional<Digest> digest(AlgId algId) {
    return Optional.ofNullable(DIGESTS.get(algId));
  }
}
