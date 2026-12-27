package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Test-only key agreement for the fake suite {@code 0xFF01}: the real key agreement of the standard
 * registry under a test AlgId, with every encoding re-framed so that <b>no length equals the real
 * one</b> — public key one marker byte longer, private key two, seed one, shared secret three. The
 * different id and lengths make sure that nothing run over the fake suite depends on X25519's
 * numbers: a codec that hard-codes 32 for any of them fails here.
 *
 * <p>Degenerate peer keys are those of the wrapped key agreement behind the marker byte ({@link
 * #publicEncoding}): {@link #agree} hands the real part to the real {@code agree}, which rejects
 * them with {@link InvalidKeyException}.
 */
final class FakeDiffieHellman implements DiffieHellman {

  static final AlgId ALG_ID = AlgId.of(0xFF81);

  private static final byte PUBLIC_MARKER = (byte) 0xFD;
  private static final byte PRIVATE_MARKER = (byte) 0xFC;
  private static final int PRIVATE_TRAILER = 2;
  private static final int SECRET_TRAILER = 3;

  private final DiffieHellman real;

  FakeDiffieHellman(DiffieHellman real) {
    this.real = Objects.requireNonNull(real, "real");
  }

  @Override
  public AlgId algId() {
    return ALG_ID;
  }

  @Override
  public int publicKeyLength() {
    return real.publicKeyLength() + 1;
  }

  @Override
  public int privateKeyLength() {
    return real.privateKeyLength() + PRIVATE_TRAILER;
  }

  @Override
  public int seedLength() {
    return real.seedLength() + 1;
  }

  @Override
  public int sharedSecretLength() {
    return real.sharedSecretLength() + SECRET_TRAILER;
  }

  @Override
  public KeyPair generateKeyPair() {
    return retag(real.generateKeyPair());
  }

  /** The extra seed byte is folded into the real seed, so every byte of the seed counts. */
  @Override
  public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
    Objects.requireNonNull(seed, "seed");
    Objects.requireNonNull(label, "label");
    if (seed.length != seedLength()) {
      throw new IllegalArgumentException("fake DH seed must be exactly " + seedLength() + " bytes");
    }
    byte[] realSeed = Arrays.copyOf(seed, real.seedLength());
    realSeed[0] ^= seed[seed.length - 1];
    return retag(real.deriveKeyPair(realSeed, label));
  }

  @Override
  public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
    return retag(real.keyPairFromPrivate(realPrivate(encodedPrivateKey)));
  }

  @Override
  public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != publicKeyLength() || encoded[0] != PUBLIC_MARKER) {
      throw new InvalidKeyException("not a fake DH public key");
    }
    return new PublicKey(ALG_ID, encoded);
  }

  /**
   * The real shared secret, followed by its first bytes in reverse order. A peer key whose real
   * part is degenerate for the wrapped algorithm is rejected by it.
   */
  @Override
  public byte[] agree(PrivateKey privateKey, PublicKey peerPublicKey) throws InvalidKeyException {
    if (privateKey == null || !ALG_ID.equals(privateKey.algId())) {
      throw new InvalidKeyException("not a fake DH private key");
    }
    if (peerPublicKey == null || !ALG_ID.equals(peerPublicKey.algId())) {
      throw new InvalidKeyException("not a fake DH public key");
    }
    byte[] peer = publicKey(peerPublicKey.bytes()).bytes();
    byte[] realSecret =
        real.agree(
            new PrivateKey(real.algId(), realPrivate(privateKey.bytes())),
            real.publicKey(Arrays.copyOfRange(peer, 1, peer.length)));
    byte[] secret = Arrays.copyOf(realSecret, realSecret.length + SECRET_TRAILER);
    for (int i = 0; i < SECRET_TRAILER; i++) {
      secret[realSecret.length + i] = realSecret[SECRET_TRAILER - 1 - i];
    }
    return secret;
  }

  private byte[] realPrivate(byte[] encoded) throws InvalidKeyException {
    if (encoded == null || encoded.length != privateKeyLength()) {
      throw new InvalidKeyException("not a fake DH private key");
    }
    for (int i = real.privateKeyLength(); i < encoded.length; i++) {
      if (encoded[i] != PRIVATE_MARKER) {
        throw new InvalidKeyException("not a fake DH private key");
      }
    }
    return Arrays.copyOf(encoded, real.privateKeyLength());
  }

  /** The fake encoding of a public key of the wrapped algorithm: the marker byte, then the key. */
  static byte[] publicEncoding(byte[] realPublic) {
    byte[] fakePublic = new byte[realPublic.length + 1];
    fakePublic[0] = PUBLIC_MARKER;
    System.arraycopy(realPublic, 0, fakePublic, 1, realPublic.length);
    return fakePublic;
  }

  private static KeyPair retag(KeyPair realPair) {
    byte[] fakePublic = publicEncoding(realPair.publicKey().bytes());
    byte[] realPrivate = realPair.privateKey().bytes();
    byte[] fakePrivate = Arrays.copyOf(realPrivate, realPrivate.length + PRIVATE_TRAILER);
    Arrays.fill(fakePrivate, realPrivate.length, fakePrivate.length, PRIVATE_MARKER);
    return new KeyPair(new PrivateKey(ALG_ID, fakePrivate), new PublicKey(ALG_ID, fakePublic));
  }
}
