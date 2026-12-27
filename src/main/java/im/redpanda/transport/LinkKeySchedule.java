package im.redpanda.transport;

import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.LinkSuite;
import java.security.InvalidKeyException;
import java.util.Arrays;

/**
 * The key schedule of the protocol-v23 TCP handshake, and nothing else: from the two ephemeral keys
 * and the two identity verify keys to the two per-direction session keys. No socket, no peer, no
 * handshake state — every input is a parameter, the {@link LinkSuite} included, so the schedule
 * runs unchanged over any registry row (MS-CA §8.2).
 *
 * <pre>
 * shared    = keyAgreement(ourEphemeral, theirEphemeral)
 * clientKey = KDF(salt = min(verifyKeys), ikm = shared, info = "tcp-client", aead.keyLength)
 * serverKey = KDF(salt = max(verifyKeys), ikm = shared, info = "tcp-server", aead.keyLength)
 * </pre>
 *
 * <p>{@code min}/{@code max} order the two verify keys as unsigned byte strings, so both sides pick
 * the same salts without knowing who is who. The TCP client (the side that opened the connection)
 * sends with {@code clientKey} and receives with {@code serverKey}; the TCP server the other way
 * round.
 */
final class LinkKeySchedule {

  /** KDF info strings of the per-direction session keys. */
  static final byte[] INFO_TCP_CLIENT = "tcp-client".getBytes();

  static final byte[] INFO_TCP_SERVER = "tcp-server".getBytes();

  private LinkKeySchedule() {}

  /** The two session keys of one side of a connection. */
  static final class SessionKeys {
    private final byte[] sendKey;
    private final byte[] receiveKey;

    private SessionKeys(byte[] sendKey, byte[] receiveKey) {
      this.sendKey = sendKey;
      this.receiveKey = receiveKey;
    }

    /** The key this side encrypts with. */
    byte[] sendKey() {
      return sendKey.clone();
    }

    /** The key this side decrypts with. */
    byte[] receiveKey() {
      return receiveKey.clone();
    }
  }

  /**
   * Derives the session keys of one side.
   *
   * @param suite the link suite of this connection; key agreement, KDF and the session key length
   *     (the AEAD's) are taken from it
   * @param ourEphemeral the private half of our ephemeral key pair
   * @param theirEphemeralPublic the peer's encoded ephemeral public key as received
   * @param ourVerifyKey our identity verify key
   * @param theirVerifyKey the peer's identity verify key
   * @param initiatedByUs true if we are the TCP client of this connection
   * @throws PeerProtocolException if the peer's ephemeral key is not usable: not an encoding of the
   *     suite's key agreement, or a degenerate point (RFC 7748 contributory-behaviour check, see
   *     {@link DiffieHellman#agree}). A conforming client derives its ephemeral public key from a
   *     random scalar and can never produce one, so this only ever fires for a broken or hostile
   *     peer: drop the handshake quietly, like every other protocol violation on this path.
   */
  static SessionKeys derive(
      LinkSuite suite,
      PrivateKey ourEphemeral,
      byte[] theirEphemeralPublic,
      byte[] ourVerifyKey,
      byte[] theirVerifyKey,
      boolean initiatedByUs)
      throws PeerProtocolException {
    DiffieHellman keyAgreement = suite.keyAgreement();
    PublicKey theirs;
    try {
      theirs = keyAgreement.publicKey(theirEphemeralPublic);
    } catch (InvalidKeyException e) {
      throw new PeerProtocolException(
          "malformed ephemeral X25519 key from peer: " + e.getMessage());
    }
    byte[] shared;
    try {
      shared = keyAgreement.agree(ourEphemeral, theirs);
    } catch (InvalidKeyException e) {
      throw new PeerProtocolException(
          "degenerate ephemeral X25519 key from peer: " + e.getMessage());
    }

    byte[] minKey =
        Arrays.compareUnsigned(ourVerifyKey, theirVerifyKey) <= 0 ? ourVerifyKey : theirVerifyKey;
    byte[] maxKey = minKey == ourVerifyKey ? theirVerifyKey : ourVerifyKey;

    Kdf kdf = suite.kdf();
    int keyLength = suite.aead().keyLength();
    // Kdf.extract takes (salt, ikm): the verify key is the salt, the shared secret the key
    // material.
    byte[] clientKey = kdf.expand(kdf.extract(minKey, shared), INFO_TCP_CLIENT, keyLength);
    byte[] serverKey = kdf.expand(kdf.extract(maxKey, shared), INFO_TCP_SERVER, keyLength);

    return initiatedByUs
        ? new SessionKeys(clientKey, serverKey)
        : new SessionKeys(serverKey, clientKey);
  }
}
