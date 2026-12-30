package im.redpanda.mailbox;

import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Sha256Hash;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * What the owner of a mailbox signs for the node that hosts it, and the form in which the announce
 * record carries it.
 *
 * <p>Signature: {@code Ed25519} with the OH auth key over {@code 0x02 || "redpanda.oh.owner.v1" ||
 * oh_id(20) || node_id(20) || expires_at_ms(8 BE)}. The byte after the version byte ({@code 'r'} =
 * 114) is no signed command byte, so the layout cannot be read as a command.
 *
 * <p>Proof ({@code OhNodeRecord.owner_proof}): {@code nonce(12) || AES-256-GCM(K, nonce,
 * oh_auth_public_key(32) || expires_at_ms(8) || owner_signature(64))} with {@code K =
 * SHA-256("redpanda.oh.owner.proof.v1" || oh_id)} and no associated data. It is encrypted so that
 * only those who already know the oh_id learn the auth key: the record itself names the mailbox by
 * {@code SHA-256(oh_id)} only.
 *
 * <p>This class holds the byte layouts; {@link OutboundAuth} signs off on them with the algorithms.
 */
final class OwnerProof {

  private static final byte[] SIGNATURE_TAG =
      "redpanda.oh.owner.v1".getBytes(StandardCharsets.US_ASCII);
  private static final byte[] KEY_TAG =
      "redpanda.oh.owner.proof.v1".getBytes(StandardCharsets.US_ASCII);

  private OwnerProof() {}

  /** The decrypted content of a proof. Nothing in it is verified yet. */
  record Content(byte[] publicKey, long expiresAtMs, byte[] signature) {}

  /** The bytes the owner signs, version byte included. */
  static byte[] signingBytes(OhId ohId, KademliaId nodeId, long expiresAtMs) {
    ByteBuffer buffer =
        ByteBuffer.allocate(
            1 + SIGNATURE_TAG.length + ohId.length() + KademliaId.ID_LENGTH_BYTES + Long.BYTES);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(SIGNATURE_TAG);
    ohId.writeTo(buffer);
    buffer.put(nodeId.getBytes()).putLong(expiresAtMs);
    return buffer.array();
  }

  /** The encryption key of the proof of this mailbox. */
  static byte[] key(OhId ohId) {
    ByteBuffer input = ByteBuffer.allocate(KEY_TAG.length + ohId.length()).put(KEY_TAG);
    ohId.writeTo(input);
    return Sha256Hash.create(input.array()).getBytes();
  }

  /** The plaintext of a proof. */
  static byte[] plaintext(Content content) {
    return ByteBuffer.allocate(content.publicKey().length + Long.BYTES + content.signature().length)
        .put(content.publicKey())
        .putLong(content.expiresAtMs())
        .put(content.signature())
        .array();
  }

  /** Splits a plaintext of exactly {@code publicKeyLength + 8 + signatureLength} bytes. */
  static Content parse(byte[] plaintext, int publicKeyLength, int signatureLength) {
    ByteBuffer input = ByteBuffer.wrap(plaintext);
    byte[] publicKey = new byte[publicKeyLength];
    input.get(publicKey);
    long expiresAtMs = input.getLong();
    byte[] signature = new byte[signatureLength];
    input.get(signature);
    return new Content(publicKey, expiresAtMs, signature);
  }
}
