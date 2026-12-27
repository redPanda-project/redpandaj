package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.DiffieHellmanContract;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import org.bouncycastle.crypto.agreement.X25519Agreement;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;
import org.junit.jupiter.api.Test;

/**
 * {@link BcX25519} against the {@link DiffieHellmanContract}, the known-answer vectors of RFC 7748
 * and the degenerate inputs of RFC 7748 §6.1.
 */
class BcX25519Test extends DiffieHellmanContract {

  private static final HexFormat HEX = HexFormat.of();
  private static final AlgId X25519 = AlgId.of(0x0181);

  private final BcX25519 x25519 = new BcX25519();

  @Override
  protected DiffieHellman dh() {
    return x25519;
  }

  @Test
  void declaresTheRegistryRowOfRawX25519() {
    // SPEC-crypto-agility §2.2: 0x0181, public key 32 bytes.
    assertThat(x25519.algId()).isEqualTo(X25519);
    assertThat(x25519.publicKeyLength()).isEqualTo(32);
    assertThat(x25519.privateKeyLength()).isEqualTo(32);
    assertThat(x25519.seedLength()).isEqualTo(32);
    assertThat(x25519.sharedSecretLength()).isEqualTo(32);
  }

  /** RFC 7748 §5.2, first X25519 test vector (scalar, u-coordinate, output u-coordinate). */
  @Test
  void rfc7748_section5_2_vector1() throws Exception {
    assertThat(
            agree(
                "a546e36bf0527c9d3b16154b82465edd62144c0ac1fc5a18506a2244ba449ac4",
                "e6db6867583030db3594c1a424b15f7c726624ec26b3353b10a903a6d0ab1c4c"))
        .isEqualTo(
            HEX.parseHex("c3da55379de9c6908e94ea4df28d084f32eccf03491c71f754b4075577a28552"));
  }

  /**
   * RFC 7748 §5.2, second X25519 test vector. Its u-coordinate has the most significant bit set,
   * which an implementation must mask.
   */
  @Test
  void rfc7748_section5_2_vector2() throws Exception {
    assertThat(
            agree(
                "4b66e9d4d1b4673c5ad22691957d6af5c11b6421e0ea01d42ca4169e7918ba0d",
                "e5210f12786811d3f4b7959d0538ae2c31dbe7106fc03c3efc4cd549c715a493"))
        .isEqualTo(
            HEX.parseHex("95cbde9476e8907d7aade45cb4b873f88b595a68799fa152e6f8f7647aac7957"));
  }

  /**
   * RFC 7748 §5.2, iterated test: start with k = u = 9, then repeatedly set (k, u) = (X25519(k, u),
   * k). Expected values after 1 and after 1,000 iterations.
   */
  @Test
  void rfc7748_section5_2_iterated() throws Exception {
    byte[] k = HEX.parseHex("0900000000000000000000000000000000000000000000000000000000000000");
    byte[] u = k.clone();

    for (int i = 1; i <= 1000; i++) {
      byte[] result = x25519.agree(new PrivateKey(X25519, k), x25519.publicKey(u));
      u = k;
      k = result;
      if (i == 1) {
        assertThat(k)
            .isEqualTo(
                HEX.parseHex("422c8e7a6227d7bca1350b3e2bb7279f7897b87bb6854b783c60e80311ae3079"));
      }
    }

    assertThat(k)
        .isEqualTo(
            HEX.parseHex("684cf59ba83309552800ef566f2f4d3c1c3887c49360e3875f2eb94d99532c51"));
  }

  /** RFC 7748 §6.1: Alice's and Bob's key pairs and their shared secret K. */
  @Test
  void rfc7748_section6_1_diffieHellman() throws Exception {
    byte[] alicePrivate =
        HEX.parseHex("77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a");
    byte[] alicePublic =
        HEX.parseHex("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a");
    byte[] bobPrivate =
        HEX.parseHex("5dab087e624a8a4b79e17f8b83800ee66f3bb1292618b6fd1c2f8b27ff88e0eb");
    byte[] bobPublic =
        HEX.parseHex("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
    byte[] shared =
        HEX.parseHex("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742");

    KeyPair alice = x25519.keyPairFromPrivate(alicePrivate);
    KeyPair bob = x25519.keyPairFromPrivate(bobPrivate);

    assertThat(alice.publicKey().bytes()).isEqualTo(alicePublic);
    assertThat(bob.publicKey().bytes()).isEqualTo(bobPublic);
    assertThat(alice.privateKey().bytes()).as("stored unclamped, as given").isEqualTo(alicePrivate);
    assertThat(x25519.agree(alice.privateKey(), bob.publicKey())).isEqualTo(shared);
    assertThat(x25519.agree(bob.privateKey(), alice.publicKey())).isEqualTo(shared);
    // The seed of deriveKeyPair is the private key itself.
    assertThat(x25519.deriveKeyPair(alicePrivate, NO_LABEL)).isEqualTo(alice);
  }

  /**
   * The degenerate peer keys of RFC 7748 §6.1 (contributory behaviour), a superset of those the
   * former {@code CryptoUtilsX25519ValidationTest} checked: every point of small order and its
   * non-canonical encodings force an all-zero output whatever our private key is: {@code u = 0},
   * {@code u = 1}, the two points of order 8, {@code u = p - 1}, and {@code u = p}, {@code u = p +
   * 1} ({@code 0} and {@code 1} in disguise) — the list libsodium rejects — each also with the top
   * bit set, which RFC 7748 §5 masks.
   *
   * <p>The library signals them with an unchecked exception; the port turns that into the checked
   * one packet parsers catch.
   */
  @Override
  protected List<byte[]> degeneratePeerKeys() {
    List<byte[]> keys = new ArrayList<>();
    for (String canonical :
        new String[] {
          "0000000000000000000000000000000000000000000000000000000000000000",
          "0100000000000000000000000000000000000000000000000000000000000000",
          "e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800",
          "5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157",
          "ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
          "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
          "eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
        }) {
      byte[] key = HEX.parseHex(canonical);
      keys.add(key);
      byte[] highBit = key.clone();
      highBit[31] |= (byte) 0x80;
      keys.add(highBit);
    }
    return keys;
  }

  /**
   * When a degenerate key is rejected, as at {@code 0bcb045} ({@code X25519PublicKeyParameters}
   * plus {@code CryptoUtils.x25519}): wrapping the 32 bytes into a handle succeeds, only {@code
   * agree} throws. A caller that parses a peer key and agrees later sees the same exception at the
   * same point as before the port existed.
   */
  @Test
  void publicKeyAcceptsADegenerateEncoding_agreeRejectsIt() throws Exception {
    PrivateKey ours = x25519.generateKeyPair().privateKey();
    for (byte[] encoded : degeneratePeerKeys()) {
      PublicKey peer = x25519.publicKey(encoded);

      assertThat(peer.bytes()).isEqualTo(encoded);
      assertThat(peer.algId()).isEqualTo(X25519);
      assertThatThrownBy(() -> x25519.agree(ours, peer)).isInstanceOf(InvalidKeyException.class);
    }
  }

  /**
   * Interop guard: a conforming peer derives its public key from a random scalar, which is never a
   * degenerate point (probability ~2^-125), so the check cannot reject a well-behaved client.
   */
  @Test
  void agree_acceptsEveryHonestlyGeneratedKeyPair() throws Exception {
    for (int i = 0; i < 500; i++) {
      KeyPair ours = x25519.generateKeyPair();
      KeyPair theirs = x25519.generateKeyPair();

      assertThat(x25519.agree(ours.privateKey(), theirs.publicKey()))
          .isEqualTo(x25519.agree(theirs.privateKey(), ours.publicKey()))
          .hasSize(32);
    }
  }

  @Test
  void agree_rejectsAnEd25519KeyHandle() throws Exception {
    BcEd25519 ed25519 = new BcEd25519();
    KeyPair ours = x25519.generateKeyPair();
    KeyPair signing = ed25519.generateKeyPair();

    assertThatThrownBy(() -> x25519.agree(ours.privateKey(), signing.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> x25519.agree(signing.privateKey(), ours.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> x25519.agree(null, ours.publicKey()))
        .isInstanceOf(InvalidKeyException.class);
    assertThatThrownBy(() -> x25519.agree(ours.privateKey(), null))
        .isInstanceOf(InvalidKeyException.class);
  }

  /** Phase 1 defines no labelled derivation: a non-empty label is rejected, never ignored. */
  @Test
  void deriveKeyPair_rejectsANonEmptyLabel() {
    assertThatThrownBy(() -> x25519.deriveKeyPair(new byte[32], new byte[] {1}))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Key generation draws from the random source exactly as {@code new
   * X25519PrivateKeyParameters(random)} does (what {@code NodeId.generate} and the handshake do
   * today): same number and size of draws, same resulting key.
   */
  @Test
  void generateKeyPair_drawsRandomnessExactlyAsBouncyCastleDoes() {
    RecordingRandom reference = new RecordingRandom();
    X25519PrivateKeyParameters expected = new X25519PrivateKeyParameters(reference);
    RecordingRandom random = new RecordingRandom();

    KeyPair generated = new BcX25519(random).generateKeyPair();

    assertThat(random.draws()).isEqualTo(reference.draws()).isNotEmpty();
    assertThat(generated.privateKey().bytes()).isEqualTo(expected.getEncoded());
    assertThat(generated.publicKey().bytes()).isEqualTo(expected.generatePublicKey().getEncoded());
  }

  private byte[] agree(String scalarHex, String uHex) throws InvalidKeyException {
    return x25519.agree(
        new PrivateKey(X25519, HEX.parseHex(scalarHex)), x25519.publicKey(HEX.parseHex(uHex)));
  }

  /**
   * Independent expectation: key handles hold exactly the library's encodings and {@code agree} is
   * the library's {@code X25519Agreement} — the call protocol 23 made before the ports existed —
   * for any 32 bytes as peer key, also with the top bit set (which X25519 ignores).
   */
  @Test
  void agree_equalsTheAgreementOfTheLibrary_forArbitraryPeerKeys() throws Exception {
    Random random = new Random(0x4D53_4341L); // fixed seed: test data, not key material
    for (int i = 0; i < 400; i++) {
      byte[] ourPrivate = new byte[32];
      byte[] peer = new byte[32];
      random.nextBytes(ourPrivate);
      random.nextBytes(peer);
      if (i % 2 == 0) {
        peer[31] |= (byte) 0x80;
      }
      KeyPair ours = x25519.keyPairFromPrivate(ourPrivate);
      X25519PrivateKeyParameters libraryOurs = new X25519PrivateKeyParameters(ourPrivate, 0);
      X25519Agreement agreement = new X25519Agreement();
      agreement.init(libraryOurs);
      byte[] expected = new byte[agreement.getAgreementSize()];
      agreement.calculateAgreement(new X25519PublicKeyParameters(peer, 0), expected, 0);

      assertThat(ours.privateKey().bytes()).isEqualTo(libraryOurs.getEncoded());
      assertThat(ours.publicKey().bytes()).isEqualTo(libraryOurs.generatePublicKey().getEncoded());
      assertThat(x25519.agree(ours.privateKey(), x25519.publicKey(peer))).isEqualTo(expected);
    }
  }
}
