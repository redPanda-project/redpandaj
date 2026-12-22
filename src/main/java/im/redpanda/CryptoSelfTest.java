package im.redpanda;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.suite.E2eSuite;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.SignatureScheme;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/**
 * Known-answer self test of the protocol-23 crypto ports, run once by {@link App#main} before any
 * node state is touched. Building the registry loads the adapters but runs no algorithm; the
 * libraries an adapter computes with are loaded on first use. A class path that lacks part of them
 * (an incomplete BouncyCastle in the jar) would otherwise only show at the first handshake, garlic
 * message or identity load.
 *
 * <p>Each port of each suite and of the signature scheme, and the node seed expansion digest,
 * computes one fixed, published vector. No step draws randomness or touches a file: keys come from
 * the vectors, the AEAD nonce is the vector's, and Ed25519 signatures are deterministic. Only port
 * methods are used.
 *
 * <p>Besides the positive vectors, the two security-relevant directions are checked negatively: the
 * verifier must reject the RFC 8032 TEST 1 signature with one bit flipped, and the AEAD must refuse
 * to open the GCM test case 16 ciphertext with one tag bit flipped.
 */
final class CryptoSelfTest {

  private static final HexFormat HEX = HexFormat.of();

  // RFC 7748 section 6.1 (X25519 Diffie-Hellman)
  private static final byte[] X25519_ALICE_PRIVATE =
      hex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a");
  private static final byte[] X25519_ALICE_PUBLIC =
      hex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a");
  private static final byte[] X25519_BOB_PUBLIC =
      hex("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
  private static final byte[] X25519_SHARED =
      hex("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742");

  // RFC 5869 appendix A.1 (HKDF-SHA-256, basic test case)
  private static final byte[] HKDF_IKM = hex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b");
  private static final byte[] HKDF_SALT = hex("000102030405060708090a0b0c");
  private static final byte[] HKDF_INFO = hex("f0f1f2f3f4f5f6f7f8f9");
  private static final byte[] HKDF_PRK =
      hex("077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5");
  private static final byte[] HKDF_OKM =
      hex("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf34007208d5b887185865");

  // FIPS 180-2 appendix B.1 (SHA-256 of "abc"), the suites' hash and the node seed expansion
  private static final byte[] SHA256_INPUT = {'a', 'b', 'c'};
  private static final byte[] SHA256_DIGEST =
      hex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

  // McGrew/Viega, "The Galois/Counter Mode of Operation (GCM)", test case 16 (AES-256, with AAD)
  private static final byte[] GCM_KEY =
      hex("feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308");
  private static final byte[] GCM_NONCE = hex("cafebabefacedbaddecaf888");
  private static final byte[] GCM_PLAINTEXT =
      hex(
          "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72"
              + "1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39");
  private static final byte[] GCM_AAD = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
  private static final byte[] GCM_CIPHERTEXT_AND_TAG =
      hex(
          "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa"
              + "8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662"
              + "76fc6ece0f4e1768cddf8853bb2d551b");
  // the same with the lowest bit of the last tag byte flipped: must not authenticate
  private static final byte[] GCM_CIPHERTEXT_AND_FORGED_TAG =
      flipLowestBit(GCM_CIPHERTEXT_AND_TAG, GCM_CIPHERTEXT_AND_TAG.length - 1);

  // RFC 8032 section 7.1, TEST 1 (Ed25519, empty message)
  private static final byte[] ED25519_SECRET =
      hex("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
  private static final byte[] ED25519_PUBLIC =
      hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
  private static final byte[] ED25519_MESSAGE = new byte[0];
  private static final byte[] ED25519_SIGNATURE =
      hex(
          "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555"
              + "fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b");
  // the same with the lowest bit of the first byte (of R) flipped: must not verify
  private static final byte[] ED25519_FORGED_SIGNATURE = flipLowestBit(ED25519_SIGNATURE, 0);

  private CryptoSelfTest() {}

  /**
   * Runs every vector against the ports of {@link Protocol23Suites}.
   *
   * <p>A suite is labelled by its accessor, not by {@code name()}: protocol code outside {@code
   * im.redpanda.crypto..} does not ask a suite what it is (MS-CA §8.2).
   *
   * @return the accessors whose suite or scheme passed every step, in the order checked (for the
   *     test that pins that every accessor of {@link Protocol23Suites} is checked)
   * @throws IllegalStateException if a port gives a wrong answer or fails; the message names the
   *     suite (by its accessor), the step and the failure, which is also the cause
   */
  static List<String> run() {
    List<String> checked = new ArrayList<>();
    LinkSuite link = Protocol23Suites.link();
    check("Protocol23Suites.link()", link.keyAgreement(), link.kdf(), link.aead(), checked);
    OnionSuite onion = Protocol23Suites.onion();
    check("Protocol23Suites.onion()", onion.keyAgreement(), onion.kdf(), onion.aead(), checked);
    E2eSuite e2e = Protocol23Suites.e2e();
    check("Protocol23Suites.e2e()", e2e.keyAgreement(), e2e.kdf(), e2e.aead(), checked);
    SignatureScheme signature = Protocol23Suites.signature();
    check("Protocol23Suites.signature()", signature.signer(), signature.verifier(), checked);
    check("Protocol23Suites.nodeSeedExpansion()", Protocol23Suites.nodeSeedExpansion(), checked);
    return checked;
  }

  private static void check(
      String suite, DiffieHellman dh, Kdf kdf, Aead aead, List<String> checked) {
    String agreement = suite + " key agreement (RFC 7748 6.1)";
    expect(
        agreement + ": public key",
        X25519_ALICE_PUBLIC,
        () -> dh.keyPairFromPrivate(X25519_ALICE_PRIVATE.clone()).publicKey().bytes());
    expect(
        agreement + ": shared secret",
        X25519_SHARED,
        () ->
            dh.agree(
                dh.keyPairFromPrivate(X25519_ALICE_PRIVATE.clone()).privateKey(),
                dh.publicKey(X25519_BOB_PUBLIC.clone())));

    String hkdf = suite + " KDF (RFC 5869 A.1)";
    expect(hkdf + ": extract", HKDF_PRK, () -> kdf.extract(HKDF_SALT.clone(), HKDF_IKM.clone()));
    expect(
        hkdf + ": expand",
        HKDF_OKM,
        () -> kdf.expand(HKDF_PRK.clone(), HKDF_INFO.clone(), HKDF_OKM.length));
    expect(
        suite + " hash (SHA-256 of \"abc\")", SHA256_DIGEST, () -> kdf.hash(SHA256_INPUT.clone()));

    String gcm = suite + " AEAD (GCM test case 16)";
    expect(
        gcm + ": seal",
        GCM_CIPHERTEXT_AND_TAG,
        () ->
            aead.seal(GCM_KEY.clone(), GCM_NONCE.clone(), GCM_PLAINTEXT.clone(), GCM_AAD.clone()));
    expect(
        gcm + ": open",
        GCM_PLAINTEXT,
        () ->
            aead.open(
                GCM_KEY.clone(),
                GCM_NONCE.clone(),
                GCM_CIPHERTEXT_AND_TAG.clone(),
                GCM_AAD.clone()));
    expectNotAuthenticated(
        gcm + ": open with one tag bit flipped",
        () ->
            aead.open(
                GCM_KEY.clone(),
                GCM_NONCE.clone(),
                GCM_CIPHERTEXT_AND_FORGED_TAG.clone(),
                GCM_AAD.clone()));
    checked.add(suite);
  }

  private static void check(String scheme, Signer signer, Verifier verifier, List<String> checked) {
    String what = scheme + " signature (RFC 8032 7.1 TEST 1)";
    expect(
        what + ": public key",
        ED25519_PUBLIC,
        () -> signer.keyPairFromPrivate(ED25519_SECRET.clone()).publicKey().bytes());
    expect(
        what + ": sign",
        ED25519_SIGNATURE,
        () ->
            signer.sign(
                signer.keyPairFromPrivate(ED25519_SECRET.clone()).privateKey(),
                ED25519_MESSAGE.clone()));
    expect(
        what + ": verify",
        true,
        () ->
            verifier.verify(
                verifier.publicKey(ED25519_PUBLIC.clone()),
                ED25519_MESSAGE.clone(),
                ED25519_SIGNATURE.clone()));
    expect(
        what + ": verify with one signature bit flipped",
        false,
        () ->
            verifier.verify(
                verifier.publicKey(ED25519_PUBLIC.clone()),
                ED25519_MESSAGE.clone(),
                ED25519_FORGED_SIGNATURE.clone()));
    checked.add(scheme);
  }

  private static void check(String purpose, Digest digest, List<String> checked) {
    expect(
        purpose + " hash (SHA-256 of \"abc\")",
        SHA256_DIGEST,
        () -> digest.hash(SHA256_INPUT.clone()));
    checked.add(purpose);
  }

  /** One step of a vector: computes a value from fixed inputs. */
  private interface Step {
    Object compute() throws GeneralSecurityException;
  }

  private static void expect(String what, Object expected, Step step) {
    Object actual;
    try {
      actual = step.compute();
    } catch (GeneralSecurityException | RuntimeException | LinkageError e) {
      throw new IllegalStateException("crypto self test: " + what + " failed: " + e, e);
    }
    if (!Objects.deepEquals(expected, actual)) {
      throw new IllegalStateException("crypto self test: " + what + " gave a wrong answer");
    }
  }

  /** A step that must be refused with {@link AeadAuthenticationException}. */
  private static void expectNotAuthenticated(String what, Step step) {
    try {
      step.compute();
    } catch (AeadAuthenticationException expected) {
      return;
    } catch (GeneralSecurityException | RuntimeException | LinkageError e) {
      throw new IllegalStateException("crypto self test: " + what + " failed: " + e, e);
    }
    throw new IllegalStateException(
        "crypto self test: " + what + " was accepted (it must not authenticate)");
  }

  private static byte[] flipLowestBit(byte[] bytes, int index) {
    byte[] flipped = bytes.clone();
    flipped[index] ^= 1;
    return flipped;
  }

  private static byte[] hex(String hex) {
    return HEX.parseHex(hex);
  }
}
