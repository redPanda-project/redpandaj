package im.redpanda.transport;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.Objects;

/**
 * Protocol-v23 TCP stream encryption: framed AEAD with per-direction keys and counter nonces. The
 * AEAD is a parameter (the one of the connection's {@code LinkSuite}); with the protocol-23 link
 * suite this is AES-256-GCM, which gives the class its name.
 *
 * <p>Frame format (each direction); the nonce and tag lengths are those of the AEAD, 12 and 16
 * bytes for AES-256-GCM:
 *
 * <pre>
 * [4 length][nonce][ciphertext + tag]
 * </pre>
 *
 * <ul>
 *   <li>{@code length} = number of bytes after the length field (nonce + ciphertext + tag).
 *   <li>{@code nonce} = unsigned big-endian frame counter filling the AEAD's nonce length (96 bit
 *       for AES-256-GCM), starts at 0, incremented per frame per direction; the receiver enforces
 *       the expected counter value (replay/reorder protection).
 *   <li>Any authentication failure or framing violation throws a {@link PeerProtocolException} —
 *       the connection must be dropped, a flipped bit never yields silently corrupted plaintext.
 * </ul>
 */
public class GcmFramedStreams implements PeerChiperStreams {

  /** Maximum plaintext bytes per frame; larger writes are split into multiple frames. */
  public static final int MAX_PLAINTEXT_PER_FRAME = 32 * 1024;

  /** Size of the length field in front of every frame. */
  private static final int LENGTH_FIELD_LEN = Integer.BYTES;

  /** The frame counter is a {@code long}; a nonce must have room for it. */
  private static final int COUNTER_LEN = Long.BYTES;

  private final Aead aead;
  private final int nonceLen;
  private final int tagLen;
  private final int frameOverhead;
  private final int minFramePayloadLen;
  private final int maxFramePayloadLen;

  private final byte[] sendKey;
  private final byte[] receiveKey;

  private long sendCounter = 0;
  private long receiveCounter = 0;

  /** Buffered inbound ciphertext of a not-yet-complete frame (write mode). */
  private ByteBuffer inbound = ByteBuffer.allocate(4096);

  /**
   * @param aead the AEAD of the connection's link suite; key, nonce and tag lengths — and with them
   *     the frame overhead and the accepted frame lengths — are read from it
   * @throws IllegalArgumentException if a key does not have the AEAD's key length, or if the AEAD's
   *     nonce is too short to hold the 64-bit frame counter
   */
  public GcmFramedStreams(Aead aead, byte[] sendKey, byte[] receiveKey) {
    this.aead = Objects.requireNonNull(aead, "aead");
    this.nonceLen = aead.nonceLength();
    this.tagLen = aead.tagLength();
    if (nonceLen < COUNTER_LEN) {
      throw new IllegalArgumentException(
          "AEAD nonce of %s bytes cannot hold the %s-byte frame counter"
              .formatted(nonceLen, COUNTER_LEN));
    }
    if (sendKey.length != aead.keyLength() || receiveKey.length != aead.keyLength()) {
      throw new IllegalArgumentException(
          "GCM stream keys must be %s bytes".formatted(aead.keyLength()));
    }
    this.frameOverhead = frameOverhead(aead);
    this.minFramePayloadLen = nonceLen + tagLen;
    this.maxFramePayloadLen = nonceLen + MAX_PLAINTEXT_PER_FRAME + tagLen;
    this.sendKey = sendKey.clone();
    this.receiveKey = receiveKey.clone();
  }

  /**
   * Bytes a frame adds to its plaintext under the given AEAD: the length field, the nonce and the
   * tag (4 + 12 + 16 for AES-256-GCM).
   */
  public static int frameOverhead(Aead aead) {
    return LENGTH_FIELD_LEN + aead.nonceLength() + aead.tagLength();
  }

  /** Bytes each frame of this stream adds to its plaintext, see {@link #frameOverhead(Aead)}. */
  public int frameOverhead() {
    return frameOverhead;
  }

  @Override
  public void encrypt(ByteBuffer input, ByteBuffer output) {
    while (input.hasRemaining()) {
      int chunk =
          Math.min(
              Math.min(input.remaining(), MAX_PLAINTEXT_PER_FRAME),
              output.remaining() - frameOverhead);
      if (chunk <= 0) {
        // output buffer full — remaining plaintext stays in the input buffer for the next round
        return;
      }

      byte[] plaintext = new byte[chunk];
      input.get(plaintext);

      byte[] nonce = nonceFromCounter(nonceLen, sendCounter++);
      byte[] ciphertextAndTag;
      try {
        ciphertextAndTag = aead.seal(sendKey, nonce, plaintext, null);
      } catch (GeneralSecurityException e) {
        // only possible through programming errors (invalid key/params), never data-dependent
        throw new IllegalStateException("GCM frame encryption failed", e);
      }

      output.putInt(nonceLen + ciphertextAndTag.length);
      output.put(nonce);
      output.put(ciphertextAndTag);
    }
  }

  @Override
  public void decrypt(ByteBuffer input, ByteBuffer output) throws PeerProtocolException {
    appendToInbound(input);

    while (true) {
      if (inbound.position() < LENGTH_FIELD_LEN) {
        return;
      }
      int payloadLen = inbound.getInt(0);
      if (payloadLen < minFramePayloadLen || payloadLen > maxFramePayloadLen) {
        throw new PeerProtocolException("invalid GCM frame length: %s".formatted(payloadLen));
      }
      if (inbound.position() < LENGTH_FIELD_LEN + payloadLen) {
        return;
      }

      int plaintextLen = payloadLen - nonceLen - tagLen;
      if (output.remaining() < plaintextLen) {
        // not enough space in the output buffer — keep the complete frame buffered; the caller
        // sizes its buffer via pendingDecryptBytes() and calls again
        return;
      }

      // extract one complete frame
      inbound.flip();
      inbound.getInt();
      byte[] nonce = new byte[nonceLen];
      inbound.get(nonce);
      byte[] ciphertextAndTag = new byte[payloadLen - nonceLen];
      inbound.get(ciphertextAndTag);
      inbound.compact();

      byte[] expectedNonce = nonceFromCounter(nonceLen, receiveCounter);
      if (!java.util.Arrays.equals(nonce, expectedNonce)) {
        throw new PeerProtocolException(
            "unexpected GCM frame nonce (expected counter %s)".formatted(receiveCounter));
      }

      byte[] plaintext;
      try {
        plaintext = aead.open(receiveKey, nonce, ciphertextAndTag, null);
      } catch (AeadAuthenticationException e) {
        throw new PeerProtocolException("GCM frame authentication failed");
      } catch (GeneralSecurityException e) {
        throw new PeerProtocolException("GCM frame decryption failed: %s".formatted(e));
      }
      receiveCounter++;

      output.put(plaintext);
    }
  }

  @Override
  public int pendingDecryptBytes() {
    return inbound.position();
  }

  private void appendToInbound(ByteBuffer input) {
    if (inbound.remaining() < input.remaining()) {
      int newSize = Math.max(inbound.capacity() * 2, inbound.position() + input.remaining());
      ByteBuffer bigger = ByteBuffer.allocate(newSize);
      inbound.flip();
      bigger.put(inbound);
      inbound = bigger;
    }
    inbound.put(input);
  }

  /**
   * Builds the big-endian nonce of {@code nonceLen} bytes for the given frame counter: the counter
   * in the last eight bytes, zeroes in front (12 bytes for AES-256-GCM).
   */
  static byte[] nonceFromCounter(int nonceLen, long counter) {
    byte[] nonce = new byte[nonceLen];
    ByteBuffer.wrap(nonce, nonceLen - COUNTER_LEN, COUNTER_LEN).putLong(counter);
    return nonce;
  }
}
