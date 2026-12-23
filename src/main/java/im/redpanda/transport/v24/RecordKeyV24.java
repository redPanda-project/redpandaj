package im.redpanda.transport.v24;

import im.redpanda.crypto.Aead;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.Arrays;

/**
 * One key of the record layer (SPEC-crypto-agility §4.1) with its static IV and frame counter; it
 * serves one direction, either to seal or to open. The nonce is the IV XOR the left-padded u64
 * counter and is never sent; the associated data is {@code u8(type) ‖ u32(length) ‖ u16(suite_id)},
 * {@code length} counting ciphertext and tag.
 *
 * <p>The counters 0 to 2^32-2 are usable; the key fails instead of using 2^32-1. After any failure,
 * and after {@link #erase}, the key is dead. Not thread-safe: the link seals and queues in one step
 * so that the counters follow the order of the wire.
 */
public final class RecordKeyV24 {

  /** The first counter that is never used. */
  static final long COUNTER_LIMIT = 0xFFFF_FFFFL;

  private final Aead aead;
  private final byte[] key;
  private final byte[] iv;
  private final byte[] suiteTag;
  private long counter;
  private boolean dead;

  RecordKeyV24(Aead aead, byte[] key, byte[] iv, byte[] suiteTag) {
    this(aead, key, iv, suiteTag, 0);
  }

  /** With a preset counter, for tests of the limit; {@link #COUNTER_LIMIT} stands for used up. */
  RecordKeyV24(Aead aead, byte[] key, byte[] iv, byte[] suiteTag, long counter) {
    if (counter < 0 || counter > COUNTER_LIMIT) {
      throw new IllegalArgumentException("frame counter out of range: " + counter);
    }
    this.aead = aead;
    this.key = key.clone();
    this.iv = iv.clone();
    this.suiteTag = suiteTag.clone();
    this.counter = counter;
  }

  /**
   * Seals one frame. The counter advances before the AEAD is called, so that no nonce is used twice
   * whatever that call does.
   *
   * @return the whole frame, header included
   * @throws GeneralSecurityException if the key is dead or used up, or the AEAD fails
   */
  public byte[] seal(byte type, byte[] plaintext) throws GeneralSecurityException {
    requireUsable();
    boolean sealed = false;
    try {
      byte[] aad = aad(type, plaintext.length + aead.tagLength());
      byte[] body = aead.seal(key, nonce(counter++), plaintext, aad);
      sealed = true;
      return HandshakeCodecV24.frame(type, body);
    } finally {
      if (!sealed) {
        erase();
      }
    }
  }

  /**
   * Opens one received frame and advances the counter. Every encrypted frame has to pass here, also
   * one that is skipped afterwards, and in the order of the wire.
   *
   * @return the plaintext body
   * @throws GeneralSecurityException if the key is dead or used up, or the frame does not
   *     authenticate
   */
  public byte[] open(FrameReaderV24.Frame frame) throws GeneralSecurityException {
    requireUsable();
    boolean opened = false;
    try {
      byte[] body = frame.body();
      byte[] plaintext = aead.open(key, nonce(counter), body, aad(frame.type(), body.length));
      counter++;
      opened = true;
      return plaintext;
    } finally {
      if (!opened) {
        erase();
      }
    }
  }

  /**
   * Overwrites key and IV; the key is dead afterwards. Only the thread that uses the key may call
   * this, never while another one seals or opens: a frame could then be sealed under a partly
   * overwritten key.
   */
  public void erase() {
    dead = true;
    Arrays.fill(key, (byte) 0);
    Arrays.fill(iv, (byte) 0);
  }

  /** The nonce of one frame: {@code iv XOR (0^(nonceLen-8) ‖ u64(counter))}. */
  byte[] nonce(long frameCounter) {
    byte[] nonce = iv.clone();
    byte[] number = ByteBuffer.allocate(Long.BYTES).putLong(frameCounter).array();
    int offset = nonce.length - number.length;
    for (int i = 0; i < number.length; i++) {
      nonce[offset + i] ^= number[i];
    }
    return nonce;
  }

  byte[] key() {
    return key.clone();
  }

  byte[] iv() {
    return iv.clone();
  }

  private byte[] aad(byte type, int length) {
    return ByteBuffer.allocate(FrameReaderV24.HEADER_LENGTH + suiteTag.length)
        .put(type)
        .putInt(length)
        .put(suiteTag)
        .array();
  }

  private void requireUsable() throws GeneralSecurityException {
    if (dead) {
      throw new GeneralSecurityException("record key is dead");
    }
    if (counter >= COUNTER_LIMIT) {
      erase();
      throw new GeneralSecurityException("frame counter used up");
    }
  }
}
