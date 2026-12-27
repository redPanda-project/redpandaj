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
 * The {@link AlgorithmProvider} of this package: raw X25519, ML-KEM-1024, the named hybrid KEM
 * RP-MLKEM1024-X25519, Ed25519, ML-DSA-87, SLH-DSA-SHA2-256s, AES-256-GCM, ChaCha20-Poly1305,
 * HKDF-SHA-256, HKDF-SHA-512, SHA-256 and SHA-512. Registered in {@code
 * META-INF/services/im.redpanda.crypto.AlgorithmProvider}; the public no-arg constructor is what
 * {@link java.util.ServiceLoader} needs.
 *
 * <p>The adapters are stateless, so one instance of each is shared by all providers and threads.
 */
public final class BcAlgorithmProvider implements AlgorithmProvider {

  private static final BcX25519 X25519 = new BcX25519();
  private static final BcMlKem1024 ML_KEM_1024 = new BcMlKem1024();
  private static final BcMlKem1024X25519 ML_KEM_1024_X25519 = new BcMlKem1024X25519();
  private static final BcEd25519 ED25519 = new BcEd25519();
  private static final BcMlDsa87 ML_DSA_87 = new BcMlDsa87();
  private static final BcSlhDsaSha2256s SLH_DSA_SHA2_256S = new BcSlhDsaSha2256s();
  private static final BcAes256Gcm AES_256_GCM = new BcAes256Gcm();
  private static final BcChaCha20Poly1305 CHACHA20_POLY1305 = new BcChaCha20Poly1305();
  private static final BcHkdfSha256 HKDF_SHA_256 = new BcHkdfSha256();
  private static final BcHkdfSha512 HKDF_SHA_512 = new BcHkdfSha512();
  private static final BcSha256 SHA_256 = new BcSha256();
  private static final BcSha512 SHA_512 = new BcSha512();

  private static final Map<AlgId, Kem> KEMS =
      Map.of(ML_KEM_1024.algId(), ML_KEM_1024, ML_KEM_1024_X25519.algId(), ML_KEM_1024_X25519);
  private static final Map<AlgId, DiffieHellman> DIFFIE_HELLMAN = Map.of(X25519.algId(), X25519);
  private static final Map<AlgId, Signer> SIGNERS =
      Map.of(
          ED25519.algId(), ED25519,
          ML_DSA_87.algId(), ML_DSA_87,
          SLH_DSA_SHA2_256S.algId(), SLH_DSA_SHA2_256S);
  private static final Map<AlgId, Verifier> VERIFIERS =
      Map.of(
          ED25519.algId(), ED25519,
          ML_DSA_87.algId(), ML_DSA_87,
          SLH_DSA_SHA2_256S.algId(), SLH_DSA_SHA2_256S);
  private static final Map<AlgId, Aead> AEADS =
      Map.of(AES_256_GCM.algId(), AES_256_GCM, CHACHA20_POLY1305.algId(), CHACHA20_POLY1305);
  private static final Map<AlgId, Kdf> KDFS =
      Map.of(HKDF_SHA_256.algId(), HKDF_SHA_256, HKDF_SHA_512.algId(), HKDF_SHA_512);
  private static final Map<AlgId, Digest> DIGESTS =
      Map.of(SHA_256.algId(), SHA_256, SHA_512.algId(), SHA_512);

  /** ML-KEM-1024 and RP-MLKEM1024-X25519; no DHKEM: protocol 23 runs raw X25519. */
  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.ofNullable(KEMS.get(algId));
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
