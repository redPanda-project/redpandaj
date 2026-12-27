package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;

/**
 * Conformance checks that every registry row must pass, whatever its algorithms
 * (SPEC-crypto-agility §8.2): per layer the round trip a layer performs — key agreement, key
 * derivation, AEAD — and for the signature scheme sign/verify. A LINK row runs its own key
 * agreement (§8): a Diffie-Hellman exchange for a DH row (L-P23), a KEM encapsulation and
 * decapsulation for a KEM row (the protocol-24 rows L-H1 and L-H2). All lengths are taken from the
 * suite and its ports; nothing here knows a number of X25519, ML-KEM, AES-GCM, ChaCha20-Poly1305,
 * HKDF or Ed25519.
 *
 * <p>These are suite-level round trips, not today's wire formats: the key schedules below are
 * generic. The steps that migrate the real handshake and onion codecs onto suites add their
 * protocol-level checks next to these and run them over the same rows ({@link
 * TestSuites#registry()}), e.g. by adding a line to {@link #tests(SuiteRegistry)}.
 */
public final class SuiteConformance {

  private static final byte[] PLAINTEXT =
      "suite conformance plaintext, longer than one cipher block".getBytes(StandardCharsets.UTF_8);
  private static final byte[] AAD = "suite conformance aad".getBytes(StandardCharsets.UTF_8);
  private static final byte[] MESSAGE =
      "suite conformance message".getBytes(StandardCharsets.UTF_8);

  private SuiteConformance() {}

  /** One dynamic test per row of the registry, plus one for its signature scheme. */
  public static Stream<DynamicTest> tests(SuiteRegistry registry) {
    List<DynamicTest> tests = new ArrayList<>();
    for (Suite suite : registry.suites()) {
      String name = suite.layer() + " " + suite.id() + " " + suite.name();
      tests.add(DynamicTest.dynamicTest(name, () -> check(suite)));
    }
    SignatureScheme signature = registry.signature();
    tests.add(
        DynamicTest.dynamicTest(
            "SIG " + signature.algId() + " " + signature.name(), () -> signature(signature)));
    return tests.stream();
  }

  /** Runs the checks of the row's layer. */
  public static void check(Suite suite) throws Exception {
    switch (suite) {
      case LinkSuite link -> link(link);
      case OnionSuite onion -> onion(onion);
      case E2eSuite e2e -> e2e(e2e);
    }
  }

  /** LINK: the row's key agreement (DH or KEM), then one key per direction and talk both ways. */
  public static void link(LinkSuite suite) throws Exception {
    if (suite.usesKem()) {
      kemLink(suite);
    } else {
      dhLink(suite);
    }
  }

  /**
   * LINK over a raw Diffie-Hellman: both sides contribute a fresh key pair and exchange the encoded
   * public keys.
   */
  private static void dhLink(LinkSuite suite) throws Exception {
    DiffieHellman dh = suite.keyAgreement();
    KeyPair dialer = dh.generateKeyPair();
    KeyPair listener = dh.generateKeyPair();
    byte[] dialerHello = dialer.publicKey().bytes();
    byte[] listenerHello = listener.publicKey().bytes();
    assertThat(dialerHello).hasSize(dh.publicKeyLength());

    byte[] dialerSecret = dh.agree(dialer.privateKey(), dh.publicKey(listenerHello));
    byte[] listenerSecret = dh.agree(listener.privateKey(), dh.publicKey(dialerHello));
    assertThat(dialerSecret).hasSize(dh.sharedSecretLength()).isEqualTo(listenerSecret);

    talkBothWays(suite, concat(dialerHello, listenerHello), dialerSecret, listenerSecret);
  }

  /**
   * LINK over a KEM: the listener sends a fresh public key, the dialer encapsulates to it and sends
   * the ciphertext, the listener decapsulates — both hold the same secret of the KEM's length. A
   * modified ciphertext never yields the dialer's secret (an exception or, with implicit rejection,
   * an unrelated secret).
   */
  private static void kemLink(LinkSuite suite) throws Exception {
    Kem kem = suite.kem();
    KeyPair listener = kem.generateKeyPair();
    byte[] listenerHello = listener.publicKey().bytes();
    assertThat(listenerHello).hasSize(kem.publicKeyLength());
    assertThat(listener.privateKey().bytes()).hasSize(kem.privateKeyLength());

    Encapsulation encapsulation = kem.encapsulate(kem.publicKey(listenerHello));
    byte[] dialerHello = encapsulation.ciphertext();
    byte[] dialerSecret = encapsulation.sharedSecret();
    assertThat(dialerHello).hasSize(kem.ciphertextLength());
    byte[] listenerSecret = kem.decapsulate(listener.privateKey(), dialerHello);
    assertThat(dialerSecret).hasSize(kem.sharedSecretLength()).isEqualTo(listenerSecret);

    byte[] modified = dialerHello.clone();
    modified[modified.length / 2] ^= 0x01;
    byte[] rejected;
    try {
      rejected = kem.decapsulate(listener.privateKey(), modified);
    } catch (GeneralSecurityException expected) {
      rejected = null;
    }
    assertThat(rejected)
        .as("a modified ciphertext must not yield the secret")
        .isNotEqualTo(dialerSecret);

    talkBothWays(suite, concat(dialerHello, listenerHello), dialerSecret, listenerSecret);
  }

  /** Derives one key per direction from each side's secret and talks both ways. */
  private static void talkBothWays(
      LinkSuite suite, byte[] salt, byte[] dialerSecret, byte[] listenerSecret) throws Exception {
    Kdf kdf = suite.kdf();
    Aead aead = suite.aead();
    byte[][] dialerKeys = directionKeys(kdf, aead, salt, dialerSecret);
    byte[][] listenerKeys = directionKeys(kdf, aead, salt, listenerSecret);
    assertThat(dialerKeys[0]).isNotEqualTo(dialerKeys[1]);

    for (int direction = 0; direction < 2; direction++) {
      byte[] nonce = nonce(aead, direction + 1);
      byte[] frame = aead.seal(dialerKeys[direction], nonce, PLAINTEXT, AAD);
      assertThat(frame).hasSize(PLAINTEXT.length + aead.tagLength());
      assertThat(aead.open(listenerKeys[direction], nonce, frame, AAD)).isEqualTo(PLAINTEXT);
      assertTamperingFails(aead, listenerKeys[direction], nonce, frame, AAD);
      byte[] otherDirection = listenerKeys[1 - direction];
      assertThatThrownBy(() -> aead.open(otherDirection, nonce, frame, AAD))
          .as("a frame does not open with the other direction's key")
          .isInstanceOf(AeadAuthenticationException.class);
    }
  }

  /**
   * ONION: a fresh key pair per layer against the hop's static key; the layer travels in a cell of
   * exactly the suite's cell size, laid out with the lengths of the suite's ports.
   */
  public static void onion(OnionSuite suite) throws Exception {
    DiffieHellman dh = suite.keyAgreement();
    Aead aead = suite.aead();
    KeyPair hop = dh.generateKeyPair();
    KeyPair ephemeral = dh.generateKeyPair();

    byte[] nonce = nonce(aead, 7);
    byte[] key = layerKey(suite.kdf(), aead, dh.agree(ephemeral.privateKey(), hop.publicKey()));
    byte[] sealed = aead.seal(key, nonce, PLAINTEXT, null);
    int header = aead.nonceLength() + dh.publicKeyLength() + Short.BYTES;
    assertThat(header + aead.tagLength())
        .as("nonce, ephemeral key, length and tag must leave room for a payload in the cell")
        .isLessThan(suite.cellSize());
    ByteBuffer cell = ByteBuffer.allocate(suite.cellSize());
    cell.put(nonce).put(ephemeral.publicKey().bytes()).putShort((short) sealed.length).put(sealed);

    ByteBuffer received = ByteBuffer.wrap(cell.array());
    byte[] receivedNonce = new byte[aead.nonceLength()];
    byte[] receivedEphemeral = new byte[dh.publicKeyLength()];
    received.get(receivedNonce).get(receivedEphemeral);
    byte[] receivedSealed = new byte[Short.toUnsignedInt(received.getShort())];
    received.get(receivedSealed);
    PublicKey sender = dh.publicKey(receivedEphemeral);
    byte[] hopKey = layerKey(suite.kdf(), aead, dh.agree(hop.privateKey(), sender));

    assertThat(aead.open(hopKey, receivedNonce, receivedSealed, null)).isEqualTo(PLAINTEXT);
    assertTamperingFails(aead, hopKey, receivedNonce, receivedSealed, null);
    byte[] wrongHopKey =
        layerKey(suite.kdf(), aead, dh.agree(dh.generateKeyPair().privateKey(), sender));
    assertThatThrownBy(() -> aead.open(wrongHopKey, receivedNonce, receivedSealed, null))
        .as("another hop cannot open the layer")
        .isInstanceOf(AeadAuthenticationException.class);
  }

  /** E2E: a sealed message from a fresh key pair to the recipient's static key, and its reply. */
  public static void e2e(E2eSuite suite) throws Exception {
    DiffieHellman dh = suite.keyAgreement();
    Aead aead = suite.aead();
    KeyPair recipient = dh.generateKeyPair();
    KeyPair sender = dh.generateKeyPair();

    byte[] senderKey =
        layerKey(suite.kdf(), aead, dh.agree(sender.privateKey(), recipient.publicKey()));
    byte[] recipientKey =
        layerKey(
            suite.kdf(),
            aead,
            dh.agree(recipient.privateKey(), dh.publicKey(sender.publicKey().bytes())));
    assertThat(recipientKey).isEqualTo(senderKey);

    byte[] nonce = nonce(aead, 1);
    byte[] sealed = aead.seal(senderKey, nonce, PLAINTEXT, AAD);
    assertThat(sealed).hasSize(PLAINTEXT.length + aead.tagLength());
    assertThat(aead.open(recipientKey, nonce, sealed, AAD)).isEqualTo(PLAINTEXT);
    assertTamperingFails(aead, recipientKey, nonce, sealed, AAD);

    byte[] replyNonce = nonce(aead, 2);
    byte[] reply = aead.seal(recipientKey, replyNonce, MESSAGE, AAD);
    assertThat(aead.open(senderKey, replyNonce, reply, AAD)).isEqualTo(MESSAGE);
  }

  /** Signature scheme: a signature verifies under its key and message and under nothing else. */
  public static void signature(SignatureScheme scheme) throws Exception {
    Signer signer = scheme.signer();
    Verifier verifier = scheme.verifier();
    assertThat(verifier.algId()).isEqualTo(scheme.algId());
    KeyPair keys = signer.generateKeyPair();
    PublicKey received = verifier.publicKey(keys.publicKey().bytes());
    assertThat(keys.publicKey().bytes()).hasSize(verifier.publicKeyLength());

    byte[] signature = signer.sign(keys.privateKey(), MESSAGE);

    assertThat(signature).hasSize(signer.signatureLength()).hasSize(verifier.signatureLength());
    assertThat(verifier.verify(received, MESSAGE, signature)).isTrue();
    assertThat(verifier.verify(received, PLAINTEXT, signature)).as("other message").isFalse();
    byte[] modified = signature.clone();
    modified[modified.length / 2] ^= 0x01;
    assertThat(verifier.verify(received, MESSAGE, modified)).as("modified signature").isFalse();
    PublicKey otherKey = signer.generateKeyPair().publicKey();
    assertThat(verifier.verify(otherKey, MESSAGE, signature)).as("other key").isFalse();
  }

  /** Two keys of the AEAD's key length from one shared secret: dialer to listener, and back. */
  private static byte[][] directionKeys(Kdf kdf, Aead aead, byte[] salt, byte[] secret) {
    byte[] prk = kdf.extract(salt, secret);
    assertThat(prk).hasSize(kdf.hashLength());
    byte[] okm =
        kdf.expand(prk, "conformance link".getBytes(StandardCharsets.UTF_8), 2 * aead.keyLength());
    return new byte[][] {
      Arrays.copyOfRange(okm, 0, aead.keyLength()),
      Arrays.copyOfRange(okm, aead.keyLength(), 2 * aead.keyLength())
    };
  }

  private static byte[] layerKey(Kdf kdf, Aead aead, byte[] secret) {
    byte[] info = "conformance layer".getBytes(StandardCharsets.UTF_8);
    return kdf.expand(kdf.extract(null, secret), info, aead.keyLength());
  }

  private static void assertTamperingFails(
      Aead aead, byte[] key, byte[] nonce, byte[] sealed, byte[] aad) {
    int[] positions = {0, sealed.length - aead.tagLength(), sealed.length - 1};
    for (int position : positions) {
      byte[] tampered = sealed.clone();
      tampered[position] ^= 0x01;
      assertThatThrownBy(() -> aead.open(key, nonce, tampered, aad))
          .as("byte %d of ciphertext and tag modified", position)
          .isInstanceOf(AeadAuthenticationException.class);
    }
    byte[] truncated = Arrays.copyOf(sealed, sealed.length - 1);
    assertThatThrownBy(() -> aead.open(key, nonce, truncated, aad))
        .as("truncated")
        .isInstanceOf(AeadAuthenticationException.class);
    byte[] otherNonce = nonce.clone();
    otherNonce[otherNonce.length - 1] ^= 0x01;
    assertThatThrownBy(() -> aead.open(key, otherNonce, sealed, aad))
        .as("other nonce")
        .isInstanceOf(AeadAuthenticationException.class);
    byte[] otherAad = aad == null ? new byte[] {0x01} : aad.clone();
    if (aad != null) {
      otherAad[otherAad.length - 1] ^= 0x01;
    }
    assertThatThrownBy(() -> aead.open(key, nonce, sealed, otherAad))
        .as("other associated data")
        .isInstanceOf(AeadAuthenticationException.class);
    if (aad != null) {
      assertThatThrownBy(() -> aead.open(key, nonce, sealed, null))
          .as("associated data left out")
          .isInstanceOf(AeadAuthenticationException.class);
    }
  }

  private static byte[] nonce(Aead aead, int counter) {
    byte[] nonce = new byte[aead.nonceLength()];
    nonce[nonce.length - 1] = (byte) counter;
    return nonce;
  }

  private static byte[] concat(byte[] first, byte[] second) {
    byte[] out = Arrays.copyOf(first, first.length + second.length);
    System.arraycopy(second, 0, out, first.length, second.length);
    return out;
  }
}
