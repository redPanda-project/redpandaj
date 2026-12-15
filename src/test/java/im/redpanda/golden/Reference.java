package im.redpanda.golden;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.bouncycastle.math.ec.rfc7748.X25519;
import org.bouncycastle.math.ec.rfc8032.Ed25519;

/**
 * Independent reference implementation of the protocol-23 formats, written directly against the
 * primitives (BouncyCastle's RFC 7748 / RFC 8032 math, its HKDF, the JDK's AES-GCM) and against the
 * documented wire layouts — <b>never</b> through a production class. The golden tests use it to
 * cross-check what the node produces (can an independent implementation decrypt it, does it derive
 * the same keys) and to build the client-side packets the node only ever receives.
 *
 * <p>Everything here takes and returns plain bytes, so it compiles unchanged whatever the
 * refactoring does to production signatures.
 */
final class Reference {

  private Reference() {}

  static byte[] sha256(byte[]... parts) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      for (byte[] part : parts) {
        digest.update(part);
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** RFC 7748 X25519 public key of a 32-byte scalar (clamped by the function itself). */
  static byte[] x25519Public(byte[] privateKey) {
    byte[] publicKey = new byte[32];
    X25519.scalarMultBase(privateKey, 0, publicKey, 0);
    return publicKey;
  }

  /** RFC 7748 X25519 shared secret. */
  static byte[] x25519(byte[] privateKey, byte[] peerPublicKey) {
    byte[] shared = new byte[32];
    X25519.scalarMult(privateKey, 0, peerPublicKey, 0, shared, 0);
    return shared;
  }

  /** RFC 8032 Ed25519 public key of a 32-byte seed. */
  static byte[] ed25519Public(byte[] seed) {
    byte[] publicKey = new byte[32];
    Ed25519.generatePublicKey(seed, 0, publicKey, 0);
    return publicKey;
  }

  /** RFC 8032 pure Ed25519 signature. */
  static byte[] ed25519Sign(byte[] seed, byte[] message) {
    byte[] signature = new byte[64];
    Ed25519.sign(seed, 0, message, 0, message.length, signature, 0);
    return signature;
  }

  static boolean ed25519Verify(byte[] publicKey, byte[] message, byte[] signature) {
    return Ed25519.verify(signature, 0, publicKey, 0, message, 0, message.length);
  }

  // ---------------------------------------------------------------------------------------------
  // Ed25519 edge cases (RFC 8032 section 5.1.6/5.1.7), by hand: scalars as BigInteger, points only
  // through ed25519Public. Used to build the signatures a strict verifier must refuse.
  // ---------------------------------------------------------------------------------------------

  /** The order of the Ed25519 base point. */
  static final BigInteger ED25519_L =
      BigInteger.TWO.pow(252).add(new BigInteger("27742317777372353535851937790883648493"));

  /** The secret scalar of a seed: the clamped lower half of SHA-512(seed), little-endian. */
  static BigInteger ed25519Scalar(byte[] seed) {
    byte[] h = sha512(seed);
    h[0] &= (byte) 248;
    h[31] &= 127;
    h[31] |= 64;
    return littleEndian(java.util.Arrays.copyOf(h, 32));
  }

  /** The challenge {@code k = SHA-512(R || A || M) mod L}. */
  static BigInteger ed25519Challenge(byte[] r, byte[] publicKey, byte[] message) {
    return littleEndian(sha512(r, publicKey, message)).mod(ED25519_L);
  }

  /**
   * {@code R || S} with {@code S = (rScalar + k * aScalar) mod L}: the signature of the key {@code
   * publicKey} (secret scalar {@code aScalar}) whose first half is the given encoding {@code r} of
   * the point {@code [rScalar]B} — which need not be the canonical one.
   */
  static byte[] ed25519SignWithR(
      byte[] r, BigInteger rScalar, byte[] publicKey, BigInteger aScalar, byte[] message) {
    BigInteger s =
        rScalar.add(ed25519Challenge(r, publicKey, message).multiply(aScalar)).mod(ED25519_L);
    return concat(r, littleEndian32(s));
  }

  /** The signature with {@code L} added to its scalar half: same point equation, S not reduced. */
  static byte[] ed25519AddLToS(byte[] signature) {
    BigInteger s = littleEndian(java.util.Arrays.copyOfRange(signature, 32, 64));
    return concat(java.util.Arrays.copyOf(signature, 32), littleEndian32(s.add(ED25519_L)));
  }

  static byte[] sha512(byte[]... parts) {
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-512");
      for (byte[] part : parts) {
        digest.update(part);
      }
      return digest.digest();
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  static BigInteger littleEndian(byte[] bytes) {
    byte[] bigEndian = new byte[bytes.length];
    for (int i = 0; i < bytes.length; i++) {
      bigEndian[i] = bytes[bytes.length - 1 - i];
    }
    return new BigInteger(1, bigEndian);
  }

  static byte[] littleEndian32(BigInteger value) {
    byte[] bigEndian = value.toByteArray();
    byte[] out = new byte[32];
    for (int i = 0; i < bigEndian.length && i < 33; i++) {
      int target = bigEndian.length - 1 - i;
      if (i < 32) {
        out[i] = bigEndian[target];
      } else if (bigEndian[target] != 0) {
        throw new IllegalArgumentException("does not fit in 32 bytes: " + value);
      }
    }
    return out;
  }

  /** RFC 5869 HKDF-SHA-256. */
  static byte[] hkdfSha256(byte[] ikm, byte[] salt, byte[] info, int length) {
    HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA256Digest());
    hkdf.init(new HKDFParameters(ikm, salt, info));
    byte[] out = new byte[length];
    hkdf.generateBytes(out, 0, length);
    return out;
  }

  /** AES-256-GCM, 96-bit nonce, 128-bit tag appended. */
  static byte[] gcmEncrypt(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad) {
    return gcm(Cipher.ENCRYPT_MODE, key, nonce, plaintext, aad);
  }

  static byte[] gcmDecrypt(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad) {
    return gcm(Cipher.DECRYPT_MODE, key, nonce, ciphertextAndTag, aad);
  }

  private static byte[] gcm(int mode, byte[] key, byte[] nonce, byte[] input, byte[] aad) {
    try {
      Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
      cipher.init(mode, new SecretKeySpec(key, "AES"), new GCMParameterSpec(128, nonce));
      if (aad != null) {
        cipher.updateAAD(aad);
      }
      return cipher.doFinal(input);
    } catch (GeneralSecurityException e) {
      throw new AssertionError("reference AES-256-GCM failed: " + e, e);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Hybrid layer shared by garlic v2 and flaschenpost v2:
  //   key = HKDF-SHA-256(ikm = X25519(ephemeral, recipient), salt = ephemeral_pub, info)
  //   ciphertext = AES-256-GCM(key, nonce, plaintext, aad = 20-byte recipient KademliaId)
  // ---------------------------------------------------------------------------------------------

  static byte[] layerKey(
      byte[] ownPrivate, byte[] peerPublic, byte[] ephemeralPublic, String info) {
    return hkdfSha256(x25519(ownPrivate, peerPublic), ephemeralPublic, asciiBytes(info), 32);
  }

  /**
   * A parsed garlic-v2 message: {@code [1 0x02][4 len][20 dest][12 nonce][32 eph][4 ctLen][ct]}.
   */
  record Garlic(byte[] destination, byte[] nonce, byte[] ephemeralPublic, byte[] ciphertext) {

    static Garlic parse(byte[] packet) {
      ByteBuffer buffer = ByteBuffer.wrap(packet);
      if (buffer.get() != 0x02) {
        throw new AssertionError("not a garlic v2 message");
      }
      if (buffer.getInt() != buffer.remaining()) {
        throw new AssertionError("garlic v2 total length does not match");
      }
      byte[] destination = take(buffer, 20);
      byte[] nonce = take(buffer, 12);
      byte[] ephemeralPublic = take(buffer, 32);
      byte[] ciphertext = take(buffer, buffer.getInt());
      if (buffer.hasRemaining()) {
        throw new AssertionError("trailing bytes after the garlic v2 ciphertext");
      }
      return new Garlic(destination, nonce, ephemeralPublic, ciphertext);
    }

    byte[] decrypt(byte[] recipientX25519Private) {
      byte[] key = layerKey(recipientX25519Private, ephemeralPublic, ephemeralPublic, "garlic-v2");
      return gcmDecrypt(key, nonce, ciphertext, destination);
    }
  }

  /**
   * Client-side garlic-v2 message for the recipient with the given X25519 public key and
   * KademliaId, with a fixed nonce and ephemeral key.
   */
  static byte[] garlicPacket(
      byte[] recipientX25519Public,
      byte[] recipientKademliaId,
      byte[] plaintext,
      byte[] nonce,
      byte[] ephemeralPrivate) {
    byte[] ephemeralPublic = x25519Public(ephemeralPrivate);
    return garlicPacketForSharedSecret(
        x25519(ephemeralPrivate, recipientX25519Public),
        ephemeralPublic,
        recipientKademliaId,
        plaintext,
        nonce);
  }

  /**
   * A garlic-v2 message encrypted under the key that follows from {@code sharedSecret} and the
   * ephemeral public key on the wire — whatever that pair is. With a small-order ephemeral key and
   * the all-zero secret this is the packet of an attacker who does not know the recipient's key: a
   * node that accepted the degenerate X25519 result would open it.
   */
  static byte[] garlicPacketForSharedSecret(
      byte[] sharedSecret,
      byte[] ephemeralPublic,
      byte[] recipientKademliaId,
      byte[] plaintext,
      byte[] nonce) {
    byte[] key = hkdfSha256(sharedSecret, ephemeralPublic, asciiBytes("garlic-v2"), 32);
    byte[] ciphertext = gcmEncrypt(key, nonce, plaintext, recipientKademliaId);
    int length = 20 + 12 + 32 + 4 + ciphertext.length;
    return ByteBuffer.allocate(1 + 4 + length)
        .put((byte) 0x02)
        .putInt(length)
        .put(recipientKademliaId)
        .put(nonce)
        .put(ephemeralPublic)
        .putInt(ciphertext.length)
        .put(ciphertext)
        .array();
  }

  /** The plaintext of a garlic-v2 message: {@code [4 count]} then {@code [4 len][content]} each. */
  static byte[] garlicPlaintext(byte[]... contents) {
    int length = 4;
    for (byte[] content : contents) {
      length += 4 + content.length;
    }
    ByteBuffer buffer = ByteBuffer.allocate(length).putInt(contents.length);
    for (byte[] content : contents) {
      buffer.putInt(content.length).put(content);
    }
    return buffer.array();
  }

  /** A garlic ACK content: {@code [1 0x04][4 length = 4][4 ack id]}. */
  static byte[] garlicAck(int ackId) {
    return ByteBuffer.allocate(9).put((byte) 0x04).putInt(4).putInt(ackId).array();
  }

  /**
   * A parsed flaschenpost-v2 packet: {@code [1 0x02][4 packet_id][20 next_hop][12 nonce][32 eph][4
   * ctLen][ct][padding]}, always 2048 bytes.
   */
  record Flaschenpost(
      int packetId,
      byte[] nextHop,
      byte[] nonce,
      byte[] ephemeralPublic,
      byte[] ciphertext,
      byte[] padding) {

    static final int PACKET_SIZE = 2048;

    static Flaschenpost parse(byte[] packet) {
      if (packet.length != PACKET_SIZE) {
        throw new AssertionError("flaschenpost v2 packets are 2048 bytes, got " + packet.length);
      }
      ByteBuffer buffer = ByteBuffer.wrap(packet);
      if (buffer.get() != 0x02) {
        throw new AssertionError("not a flaschenpost v2 packet");
      }
      int packetId = buffer.getInt();
      byte[] nextHop = take(buffer, 20);
      byte[] nonce = take(buffer, 12);
      byte[] ephemeralPublic = take(buffer, 32);
      byte[] ciphertext = take(buffer, buffer.getInt());
      byte[] padding = take(buffer, buffer.remaining());
      return new Flaschenpost(packetId, nextHop, nonce, ephemeralPublic, ciphertext, padding);
    }

    byte[] decrypt(byte[] hopX25519Private) {
      byte[] key = layerKey(hopX25519Private, ephemeralPublic, ephemeralPublic, "flaschenpost-v2");
      return gcmDecrypt(key, nonce, ciphertext, nextHop);
    }
  }

  /**
   * Client-side flaschenpost-v2 layer body: {@code [12 nonce][32 eph_pub][4 ctLen][ct + tag]} for
   * the hop with the given X25519 public key and KademliaId.
   */
  static byte[] flaschenpostLayer(
      byte[] hopX25519Public,
      byte[] hopKademliaId,
      byte[] plaintext,
      byte[] nonce,
      byte[] ephemeralPrivate) {
    byte[] ephemeralPublic = x25519Public(ephemeralPrivate);
    return flaschenpostLayerForSharedSecret(
        x25519(ephemeralPrivate, hopX25519Public),
        ephemeralPublic,
        hopKademliaId,
        plaintext,
        nonce);
  }

  /**
   * A flaschenpost-v2 layer body encrypted under the key that follows from {@code sharedSecret} and
   * the ephemeral public key on the wire (see {@link #garlicPacketForSharedSecret}).
   */
  static byte[] flaschenpostLayerForSharedSecret(
      byte[] sharedSecret,
      byte[] ephemeralPublic,
      byte[] hopKademliaId,
      byte[] plaintext,
      byte[] nonce) {
    byte[] key = hkdfSha256(sharedSecret, ephemeralPublic, asciiBytes("flaschenpost-v2"), 32);
    byte[] ciphertext = gcmEncrypt(key, nonce, plaintext, hopKademliaId);
    return ByteBuffer.allocate(12 + 32 + 4 + ciphertext.length)
        .put(nonce)
        .put(ephemeralPublic)
        .putInt(ciphertext.length)
        .put(ciphertext)
        .array();
  }

  /** Client-side flaschenpost-v2 packet around a layer body, filled up with {@code padding}. */
  static byte[] flaschenpostPacket(int packetId, byte[] nextHop, byte[] body, byte[] padding) {
    ByteBuffer buffer = ByteBuffer.allocate(Flaschenpost.PACKET_SIZE);
    buffer.put((byte) 0x02).putInt(packetId).put(nextHop).put(body);
    buffer.put(padding, 0, buffer.remaining());
    return buffer.array();
  }

  private static final String BASE58_ALPHABET =
      "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

  /** Bitcoin-style Base58: big-endian number in the alphabet above, one '1' per leading zero. */
  static String base58(byte[] bytes) {
    StringBuilder out = new StringBuilder();
    BigInteger value = new BigInteger(1, bytes);
    BigInteger radix = BigInteger.valueOf(58);
    while (value.signum() > 0) {
      BigInteger[] divmod = value.divideAndRemainder(radix);
      out.append(BASE58_ALPHABET.charAt(divmod[1].intValue()));
      value = divmod[0];
    }
    for (int i = 0; i < bytes.length && bytes[i] == 0; i++) {
      out.append('1');
    }
    return out.reverse().toString();
  }

  private static byte[] asciiBytes(String text) {
    return text.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
  }

  static byte[] take(ByteBuffer buffer, int length) {
    byte[] bytes = new byte[length];
    buffer.get(bytes);
    return bytes;
  }

  static byte[] concat(byte[]... parts) {
    int length = 0;
    for (byte[] part : parts) {
      length += part.length;
    }
    ByteBuffer buffer = ByteBuffer.allocate(length);
    for (byte[] part : parts) {
      buffer.put(part);
    }
    return buffer.array();
  }
}
