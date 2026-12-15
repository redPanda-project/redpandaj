package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KemContract;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/**
 * Runs the {@link KemContract} against a trivial KEM, so that the contract itself is exercised
 * before phase 2 brings real ones. <b>Test only and NOT RFC 9180 DHKEM</b>: no labelled
 * extract/expand, no suite id, no {@code SerializePublicKey}; the shared secret is simply {@code
 * HKDF-SHA-256(salt = enc || pkR, ikm = X25519(eph, pkR))}. It uses the test-only id {@code
 * 0xFF81}, which no registry row and no production code knows.
 */
class TestOnlyDhKemTest extends KemContract {

  @Override
  protected Kem kem() {
    return new TestOnlyDhKem(new BcX25519(), new BcHkdfSha256());
  }

  /**
   * Computed once outside the KEM from the RFC-vector-tested {@link BcX25519} and {@link
   * BcHkdfSha256}: recipient {@code deriveKeyPair(0x31 * 32)}, {@code enc} the public key of {@code
   * deriveKeyPair(0x32 * 32)}, secret {@code HKDF-Extract(salt = enc || pkR, ikm = X25519(skR,
   * enc))} with {@code pkR = 04f5f291…2b8f3a}. A combiner that ignores the DH output fails it.
   */
  @Override
  protected List<KnownAnswer> knownAnswers() {
    byte[] seed = new byte[32];
    Arrays.fill(seed, (byte) 0x31);
    HexFormat hex = HexFormat.of();
    return List.of(
        new KnownAnswer(
            seed,
            NO_LABEL,
            hex.parseHex("59d9225473451efffe6b36dbcaefdbf7b1895de62084509a7f5b58bf01d06418"),
            hex.parseHex("a2a60d09348788add92059e4507243cf1a6bc8f7bd371d6ebab3fcfab3d7f795")));
  }

  /** A DH-based KEM: the degenerate X25519 keys of RFC 7748 §6.1, as for {@link BcX25519}. */
  @Override
  protected List<byte[]> degenerateRecipientKeys() {
    return new BcX25519Test().degeneratePeerKeys();
  }

  /** The KEM itself; see the class comment of the test. */
  private record TestOnlyDhKem(DiffieHellman dh, Kdf kdf) implements Kem {

    private static final AlgId ALG_ID = AlgId.of(0xFF81);

    @Override
    public AlgId algId() {
      return ALG_ID;
    }

    @Override
    public int publicKeyLength() {
      return dh.publicKeyLength();
    }

    @Override
    public int privateKeyLength() {
      return dh.privateKeyLength();
    }

    @Override
    public int seedLength() {
      return dh.seedLength();
    }

    @Override
    public int ciphertextLength() {
      return dh.publicKeyLength();
    }

    @Override
    public int sharedSecretLength() {
      return kdf.hashLength();
    }

    @Override
    public KeyPair generateKeyPair() {
      return relabel(dh.generateKeyPair(), ALG_ID);
    }

    @Override
    public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
      return relabel(dh.deriveKeyPair(seed, label), ALG_ID);
    }

    @Override
    public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
      return new PublicKey(ALG_ID, dh.publicKey(encoded).bytes());
    }

    @Override
    public Encapsulation encapsulate(PublicKey recipient) throws InvalidKeyException {
      PublicKey recipientDh = dh.publicKey(own(recipient.algId(), recipient.bytes()));
      KeyPair ephemeral = dh.generateKeyPair();
      byte[] enc = ephemeral.publicKey().bytes();
      byte[] secret = dh.agree(ephemeral.privateKey(), recipientDh);
      return new Encapsulation(enc, combine(secret, enc, recipientDh.bytes()));
    }

    @Override
    public byte[] decapsulate(PrivateKey privateKey, byte[] ciphertext)
        throws GeneralSecurityException {
      KeyPair recipient = dh.keyPairFromPrivate(own(privateKey.algId(), privateKey.bytes()));
      byte[] secret = dh.agree(recipient.privateKey(), dh.publicKey(ciphertext));
      return combine(secret, ciphertext, recipient.publicKey().bytes());
    }

    private byte[] combine(byte[] dhSecret, byte[] enc, byte[] recipientPublic) {
      byte[] context = Arrays.copyOf(enc, enc.length + recipientPublic.length);
      System.arraycopy(recipientPublic, 0, context, enc.length, recipientPublic.length);
      return kdf.extract(context, dhSecret);
    }

    private static byte[] own(AlgId algId, byte[] bytes) throws InvalidKeyException {
      if (!ALG_ID.equals(algId)) {
        throw new InvalidKeyException("not a key of the test-only KEM: " + algId);
      }
      return bytes;
    }

    private static KeyPair relabel(KeyPair keys, AlgId algId) {
      return new KeyPair(
          new PrivateKey(algId, keys.privateKey().bytes()),
          new PublicKey(algId, keys.publicKey().bytes()));
    }
  }
}
