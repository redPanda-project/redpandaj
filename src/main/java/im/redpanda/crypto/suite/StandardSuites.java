package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * The single source of truth for what the node ships (SPEC-crypto-agility §2.1): every algorithm id
 * and every suite row is written down here and nowhere else. {@code crypto-registry.md} and {@code
 * crypto-registry.json} are rendered from it ({@link CryptoRegistry}).
 *
 * <p><b>What protocol 23 runs today</b> (the content of MS-CA phase 1; the registry stays at phase
 * 1 until the protocol-24 suite rows land):
 *
 * <ul>
 *   <li>{@code 0x0100} L-P23, {@code 0x0201} O-C1, {@code 0x0301} E-C1 — key agreement <b>raw</b>
 *       X25519 ({@code 0x0181}, not the DHKEM {@code 0x0101}), AES-256-GCM ({@code 0x0301}),
 *       HKDF-SHA-256 ({@code 0x0401});
 *   <li>the signature scheme S-C: Ed25519 ({@code 0x0201}), raw signatures;
 *   <li>the fixed-purpose hashes of §8.2: SHA-256 ({@code 0x0501}) for fingerprint, proof of work
 *       and negative cache, SHA-512 ({@code 0x0502}) for the update digest; and SHA-256 for the
 *       node seed expansion of §3.3 (the X25519 key of {@code NodeId.fromSeed} is SHA-256 of the
 *       seed).
 * </ul>
 *
 * <p><b>L-P23, not L-C1</b> (SPEC-crypto-agility §2.3): {@code 0x0101} L-C1 and {@code 0x0102} L-C2
 * are reserved ids and are not shipped; the LINK suites of protocol 24 are {@code 0x0111} L-H1 and
 * {@code 0x0112} L-H2 over the named hybrid KEM RP-MLKEM1024-X25519 ({@code 0x0120}), and they
 * enter the registry with phase 2. Today's protocol-23 link runs raw X25519 and therefore has its
 * own row {@code 0x0100} L-P23, which is deleted with protocol 23 at the flag day. A registry id is
 * never redefined; {@code crypto-registry-published.txt} keeps every published row. O-C1 and E-C1
 * keep raw X25519 as their composition and are listed as specified.
 *
 * <p><b>Registered for protocol 24, not yet used</b> (MS-CA phase 2, T216): the post-quantum
 * signature algorithms ML-DSA-87 ({@code 0x0203}, FIPS 204) and SLH-DSA-SHA2-256s ({@code 0x0210},
 * FIPS 205) as rows of the algorithm table, the signature sets S-C (Ed25519) and S-H (Ed25519 +
 * ML-DSA-87) of §2.3 and the node anchor set {@value #ANCHOR_SET_NODE_V1} (Ed25519 + ML-DSA-87 +
 * SLH-DSA-SHA2-256s, §3.1 rule (b)), all signing with the composite encoding {@code rp-sig-v1} of
 * §2.4 ({@link SignatureSet}). The protocol-23 signature scheme S-C above stays as it is; the set
 * S-C is a different entry of the same name (sets and the scheme are separate namespaces). A set's
 * composition is fixed for good under its name ({@code crypto-registry-published.txt}).
 *
 * <p>The node does not run end-to-end crypto itself; E-C1 is registered because the registry is
 * shared with the light client. The protocol-24 suite rows (hybrid KEM, L-H1, L-H2) and the further
 * post-quantum and drill rows arrive with their phases.
 *
 * <p>Access is restricted (§8.2): protocol code never calls this class and never names an id — it
 * goes through {@link Protocol23Suites}. The class is package-private, so the compiler enforces
 * that nothing outside {@code crypto.suite} reaches it.
 */
final class StandardSuites {

  /** The protocol-23 link; never reuse the reserved 0x0101 (L-C1) or 0x0102 (L-C2) for it. */
  static final SuiteId L_P23 = SuiteId.of(0x0100);

  static final SuiteId O_C1 = SuiteId.of(0x0201);
  static final SuiteId E_C1 = SuiteId.of(0x0301);

  /** Name of the signature set of §2.3 that today's single Ed25519 scheme stands in for. */
  static final String SIGNATURE_SET_S_C = "S-C";

  /** Name of the signature set S-H of §2.3 (node identities under protocol 24). */
  static final String SIGNATURE_SET_S_H = "S-H";

  /** Name of the one node anchor set at the flag day (§3.1 rule (b)); never renamed. */
  static final String ANCHOR_SET_NODE_V1 = "anchor-node-v1";

  private static final AlgId X25519_RAW = AlgId.of(0x0181);
  private static final AlgId ED25519 = AlgId.of(0x0201);
  private static final AlgId ML_DSA_87 = AlgId.of(0x0203);
  private static final AlgId SLH_DSA_SHA2_256S = AlgId.of(0x0210);
  private static final AlgId AES_256_GCM = AlgId.of(0x0301);
  private static final AlgId HKDF_SHA_256 = AlgId.of(0x0401);
  private static final AlgId SHA_256 = AlgId.of(0x0501);
  private static final AlgId SHA_512 = AlgId.of(0x0502);

  /** The fixed purposes of SPEC-crypto-agility §8.2, in registry order. */
  static final String FINGERPRINT = "fingerprint";

  static final String PROOF_OF_WORK = "proofOfWork";
  static final String NEGATIVE_CACHE = "negativeCache";
  static final String UPDATE_DIGEST = "updateDigest";

  /**
   * SPEC-crypto-agility §3.3 "the seed expansion per algorithm fixed in the registry": the hash
   * that turns a node seed into the private key of the key agreement (protocol 23: SHA-256 of the
   * seed is the X25519 key; the signing key is the seed itself).
   */
  static final String NODE_SEED_EXPANSION = "nodeSeedExpansion";

  /** Size of one garlic packet on the wire under O-C1, in bytes. */
  private static final int O_C1_CELL_SIZE = 2048;

  private StandardSuites() {}

  /**
   * Builds the registry of this build from the port implementations of a provider.
   *
   * <p>This is the production path: it registers no suite of the test-only range {@code
   * 0xFF00}-{@code 0xFFFF}, and the builder it uses would reject one.
   *
   * @throws IllegalStateException if the provider lacks an algorithm a row needs, or hands out a
   *     port that reports another algorithm id — a startup error, the node cannot run
   */
  static SuiteRegistry registry(AlgorithmProvider provider) {
    Objects.requireNonNull(provider, "provider");

    DiffieHellman x25519 =
        require(
            provider.diffieHellman(X25519_RAW), DiffieHellman::algId, "DH", X25519_RAW, provider);
    Aead aes256Gcm =
        require(provider.aead(AES_256_GCM), Aead::algId, "AEAD", AES_256_GCM, provider);
    Kdf hkdfSha256 = require(provider.kdf(HKDF_SHA_256), Kdf::algId, "KDF", HKDF_SHA_256, provider);
    Signer ed25519Signer =
        require(provider.signer(ED25519), Signer::algId, "SIG (signer)", ED25519, provider);
    Verifier ed25519Verifier =
        require(provider.verifier(ED25519), Verifier::algId, "SIG (verifier)", ED25519, provider);
    SignatureSet.Member ed25519 = new SignatureSet.Member(ed25519Signer, ed25519Verifier);
    SignatureSet.Member mlDsa87 =
        new SignatureSet.Member(
            require(provider.signer(ML_DSA_87), Signer::algId, "SIG (signer)", ML_DSA_87, provider),
            require(
                provider.verifier(ML_DSA_87),
                Verifier::algId,
                "SIG (verifier)",
                ML_DSA_87,
                provider));
    SignatureSet.Member slhDsa =
        new SignatureSet.Member(
            require(
                provider.signer(SLH_DSA_SHA2_256S),
                Signer::algId,
                "SIG (signer)",
                SLH_DSA_SHA2_256S,
                provider),
            require(
                provider.verifier(SLH_DSA_SHA2_256S),
                Verifier::algId,
                "SIG (verifier)",
                SLH_DSA_SHA2_256S,
                provider));
    Digest sha256 = require(provider.digest(SHA_256), Digest::algId, "HASH", SHA_256, provider);
    Digest sha512 = require(provider.digest(SHA_512), Digest::algId, "HASH", SHA_512, provider);

    return SuiteRegistry.builder()
        .algorithm(X25519_RAW, "X25519 Diffie-Hellman (raw, RFC 7748)")
        .algorithm(ED25519, "Ed25519 (RFC 8032)")
        .algorithm(ML_DSA_87, "ML-DSA-87 (FIPS 204)")
        .algorithm(SLH_DSA_SHA2_256S, "SLH-DSA-SHA2-256s (FIPS 205)")
        .algorithm(AES_256_GCM, "AES-256-GCM")
        .algorithm(HKDF_SHA_256, "HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash)")
        .algorithm(SHA_256, "SHA-256 (FIPS 180-4)")
        .algorithm(SHA_512, "SHA-512 (FIPS 180-4)")
        .fixedPurpose(FINGERPRINT, sha256)
        .fixedPurpose(PROOF_OF_WORK, sha256)
        .fixedPurpose(NEGATIVE_CACHE, sha256)
        .fixedPurpose(UPDATE_DIGEST, sha512)
        .fixedPurpose(NODE_SEED_EXPANSION, sha256)
        .link(
            new LinkSuite(
                L_P23,
                "L-P23",
                x25519,
                aes256Gcm,
                hkdfSha256,
                "Protocol 23 link; removed with protocol 23 at the flag day"))
        .onion(
            new OnionSuite(
                O_C1,
                "O-C1",
                x25519,
                aes256Gcm,
                hkdfSha256,
                O_C1_CELL_SIZE,
                "Today's layers, cell 2048 B"))
        .e2e(
            new E2eSuite(
                E_C1, "E-C1", x25519, aes256Gcm, hkdfSha256, "Today's ratchet and group crypto"))
        .signature(
            new SignatureScheme(
                SIGNATURE_SET_S_C,
                ed25519Signer,
                ed25519Verifier,
                "Usage under protocol 23: node identity records, DHT record signers, mailbox"
                    + " auth, group members and channel auth keys (clients), update signature."
                    + " With protocol 24 node identities move to S-H and the update signature to"
                    + " the root profile (spec section 7)"))
        .signatureSet(new SignatureSet(SIGNATURE_SET_S_C, List.of(ed25519)))
        .signatureSet(new SignatureSet(SIGNATURE_SET_S_H, List.of(ed25519, mlDsa87)))
        .anchorSet(new SignatureSet(ANCHOR_SET_NODE_V1, List.of(ed25519, mlDsa87, slhDsa)))
        .build();
  }

  private static <T> T require(
      Optional<T> port,
      Function<T, AlgId> algIdOf,
      String role,
      AlgId algId,
      AlgorithmProvider provider) {
    T found =
        port.orElseThrow(
            () ->
                new IllegalStateException(
                    "crypto registry: no "
                        + role
                        + " implementation for algorithm "
                        + algId
                        + " in provider "
                        + provider.getClass().getName()));
    if (!algId.equals(algIdOf.apply(found))) {
      throw new IllegalStateException(
          "crypto registry: provider "
              + provider.getClass().getName()
              + " answered the "
              + role
              + " lookup for algorithm "
              + algId
              + " with an implementation of "
              + algIdOf.apply(found));
    }
    return found;
  }
}
