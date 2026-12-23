package im.redpanda.transport.v24;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.policy.NegotiatedSuite;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * The key schedule of one handshake (SPEC-crypto-agility §4.5). With {@code extract}, {@code
 * expand} and the hash {@code H} of the suite, {@code L} the hash length and {@code Z} L zero
 * bytes:
 *
 * <pre>
 * E(secret, label, ctx, n) = expand(secret,
 *     u16(n) ‖ u16(suite_id) ‖ u8(len(label)) ‖ label ‖ u8(len(ctx)) ‖ ctx, n)
 * early  = extract(Z, Z)
 * hs     = extract(E(early, "rp24 derived", H(""), L), kem_shared_secret)
 * master = extract(E(hs, "rp24 derived", H(""), L), Z)
 * handshake keys   E(hs, "rp24 s hs" | "rp24 c hs" [+ " iv"], TH(ServerHello), n)
 * finished keys    E(hs, "rp24 s fin" | "rp24 c fin", "", L)
 * traffic keys     E(master, "rp24 s ap" | "rp24 c ap" [+ " iv"], TH(Finished(C)), n)
 * finished MAC     extract(finished key, TH), which is HMAC
 * </pre>
 *
 * <p>Each record key is made once, so that no counter starts again under the same key. Not
 * thread-safe.
 *
 * <p>Who erases what: the schedule erases its own secrets in {@link #erase}. Each record key
 * belongs to whoever seals or opens with it, who erases it with {@link RecordKeyV24#erase}, the two
 * handshake keys as well as the two traffic keys. The KEM shared secret stays the caller's: the
 * schedule keeps no copy of the array, and the caller overwrites it.
 */
final class KeyScheduleV24 {

  /** The record keys after the handshake, by who seals with them. */
  record Traffic(RecordKeyV24 server, RecordKeyV24 client) {}

  private final Kdf kdf;
  private final Aead aead;
  private final byte[] suiteTag;
  private final RecordKeyV24 serverHandshake;
  private final RecordKeyV24 clientHandshake;
  private boolean trafficDerived;
  private boolean erased;

  // Package-visible for the tests and the handshake vectors.
  final byte[] early;
  final byte[] derivedEarly;
  final byte[] handshakeSecret;
  final byte[] derivedHandshake;
  final byte[] master;
  final byte[] serverFinishedKey;
  final byte[] clientFinishedKey;

  /**
   * @param kemSecret the shared secret of the suite's KEM; the caller erases it
   * @param serverHelloHash {@code TH(ServerHello)}
   * @throws IllegalArgumentException if one of them has the wrong length
   */
  KeyScheduleV24(NegotiatedSuite negotiated, byte[] kemSecret, byte[] serverHelloHash) {
    if (kemSecret.length != negotiated.suite().kem().sharedSecretLength()) {
      throw new IllegalArgumentException("not a shared secret of the suite's KEM");
    }
    this.kdf = negotiated.suite().kdf();
    requireHash(serverHelloHash);
    this.aead = negotiated.suite().aead();
    this.suiteTag = negotiated.tag();
    byte[] zeros = new byte[kdf.hashLength()];
    byte[] emptyHash = kdf.hash(new byte[0]);
    early = kdf.extract(zeros, zeros);
    derivedEarly = expand(early, "rp24 derived", emptyHash, kdf.hashLength());
    handshakeSecret = kdf.extract(derivedEarly, kemSecret);
    derivedHandshake = expand(handshakeSecret, "rp24 derived", emptyHash, kdf.hashLength());
    master = kdf.extract(derivedHandshake, zeros);
    serverHandshake = recordKey(handshakeSecret, "rp24 s hs", serverHelloHash);
    clientHandshake = recordKey(handshakeSecret, "rp24 c hs", serverHelloHash);
    serverFinishedKey = expand(handshakeSecret, "rp24 s fin", new byte[0], kdf.hashLength());
    clientFinishedKey = expand(handshakeSecret, "rp24 c fin", new byte[0], kdf.hashLength());
  }

  /** The key the accepting side seals its handshake frames with. */
  RecordKeyV24 serverHandshake() {
    return serverHandshake;
  }

  /** The key the dialer seals its handshake frames with. */
  RecordKeyV24 clientHandshake() {
    return clientHandshake;
  }

  byte[] serverFinished(byte[] transcriptHash) {
    return mac(serverFinishedKey, transcriptHash);
  }

  byte[] clientFinished(byte[] transcriptHash) {
    return mac(clientFinishedKey, transcriptHash);
  }

  /** Whether {@code mac} is the server's finished MAC, compared in constant time. */
  boolean verifyServerFinished(byte[] transcriptHash, byte[] mac) {
    return sameBytes(serverFinished(transcriptHash), mac);
  }

  /** Whether {@code mac} is the dialer's finished MAC, compared in constant time. */
  boolean verifyClientFinished(byte[] transcriptHash, byte[] mac) {
    return sameBytes(clientFinished(transcriptHash), mac);
  }

  /**
   * The traffic keys of both directions, once.
   *
   * @param clientFinishedHash {@code TH(Finished(C))}
   */
  Traffic traffic(byte[] clientFinishedHash) {
    requireSecrets();
    requireHash(clientFinishedHash);
    if (trafficDerived) {
      throw new IllegalStateException("traffic keys were derived already");
    }
    trafficDerived = true;
    return new Traffic(
        recordKey(master, "rp24 s ap", clientFinishedHash),
        recordKey(master, "rp24 c ap", clientFinishedHash));
  }

  /**
   * Overwrites the secrets of the schedule; no MAC and no further key comes out afterwards. The
   * record keys handed out live on until their holder calls {@link RecordKeyV24#erase}; the KEM
   * shared secret is the caller's to overwrite.
   */
  void erase() {
    erased = true;
    for (byte[] secret :
        new byte[][] {
          early,
          derivedEarly,
          handshakeSecret,
          derivedHandshake,
          master,
          serverFinishedKey,
          clientFinishedKey
        }) {
      Arrays.fill(secret, (byte) 0);
    }
  }

  /**
   * The {@code info} of one expand step.
   *
   * @throws IllegalArgumentException if label or context do not fit their one-byte length
   */
  static byte[] info(byte[] suiteTag, String label, byte[] context, int length) {
    byte[] name = label.getBytes(StandardCharsets.US_ASCII);
    if (name.length > 0xFF || context.length > 0xFF) {
      throw new IllegalArgumentException("label or context longer than 255 bytes");
    }
    return ByteBuffer.allocate(Short.BYTES + suiteTag.length + 1 + name.length + 1 + context.length)
        .putShort((short) length)
        .put(suiteTag)
        .put((byte) name.length)
        .put(name)
        .put((byte) context.length)
        .put(context)
        .array();
  }

  private byte[] expand(byte[] secret, String label, byte[] context, int length) {
    return kdf.expand(secret, info(suiteTag, label, context, length), length);
  }

  private RecordKeyV24 recordKey(byte[] secret, String label, byte[] context) {
    byte[] key = expand(secret, label, context, aead.keyLength());
    byte[] iv = expand(secret, label + " iv", context, aead.nonceLength());
    RecordKeyV24 recordKey = new RecordKeyV24(aead, key, iv, suiteTag);
    Arrays.fill(key, (byte) 0);
    Arrays.fill(iv, (byte) 0);
    return recordKey;
  }

  private byte[] mac(byte[] finishedKey, byte[] transcriptHash) {
    requireSecrets();
    requireHash(transcriptHash);
    return kdf.extract(finishedKey, transcriptHash);
  }

  private void requireHash(byte[] transcriptHash) {
    if (transcriptHash.length != kdf.hashLength()) {
      throw new IllegalArgumentException("not a transcript hash of the suite");
    }
  }

  private void requireSecrets() {
    if (erased) {
      throw new IllegalStateException("the secrets of this handshake are erased");
    }
  }

  private static boolean sameBytes(byte[] expected, byte[] actual) {
    if (expected.length != actual.length) {
      return false;
    }
    int difference = 0;
    for (int i = 0; i < expected.length; i++) {
      difference |= expected[i] ^ actual[i];
    }
    return difference == 0;
  }
}
