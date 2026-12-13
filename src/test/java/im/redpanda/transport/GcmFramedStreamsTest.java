package im.redpanda.transport;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.suite.Protocol23Suites;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import org.junit.jupiter.api.Test;

/** MS03: framed AES-256-GCM TCP stream encryption (protocol v23). */
class GcmFramedStreamsTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private static byte[] randomKey() {
    byte[] key = new byte[32];
    RANDOM.nextBytes(key);
    return key;
  }

  /** A connected pair: what A sends, B receives (and vice versa). */
  private static GcmFramedStreams[] pair() {
    byte[] keyAtoB = randomKey();
    byte[] keyBtoA = randomKey();
    return new GcmFramedStreams[] {
      new GcmFramedStreams(Protocol23Suites.link().aead(), keyAtoB, keyBtoA),
      new GcmFramedStreams(Protocol23Suites.link().aead(), keyBtoA, keyAtoB)
    };
  }

  @Test
  void roundtripSingleFrame() throws Exception {
    GcmFramedStreams[] streams = pair();

    byte[] message = "hello redpanda v23".getBytes();
    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams[0].encrypt(ByteBuffer.wrap(message), wire);

    assertEquals(
        message.length + GcmFramedStreams.frameOverhead(Protocol23Suites.link().aead()),
        wire.position());

    wire.flip();
    ByteBuffer plain = ByteBuffer.allocate(1024);
    streams[1].decrypt(wire, plain);

    plain.flip();
    byte[] decrypted = new byte[plain.remaining()];
    plain.get(decrypted);
    assertArrayEquals(message, decrypted);
  }

  @Test
  void roundtripWithPartialDeliveryAndMultipleFrames() throws Exception {
    GcmFramedStreams[] streams = pair();

    byte[] message = new byte[100_000]; // forces multiple frames (> MAX_PLAINTEXT_PER_FRAME)
    RANDOM.nextBytes(message);

    ByteBuffer wire =
        ByteBuffer.allocate(
            message.length + 10 * GcmFramedStreams.frameOverhead(Protocol23Suites.link().aead()));
    streams[0].encrypt(ByteBuffer.wrap(message), wire);
    wire.flip();

    // deliver the ciphertext in odd-sized chunks to exercise the frame reassembly
    ByteBuffer plain = ByteBuffer.allocate(message.length + 1024);
    int chunkSize = 7777;
    while (wire.hasRemaining()) {
      int n = Math.min(chunkSize, wire.remaining());
      byte[] chunk = new byte[n];
      wire.get(chunk);
      streams[1].decrypt(ByteBuffer.wrap(chunk), plain);
    }

    plain.flip();
    byte[] decrypted = new byte[plain.remaining()];
    plain.get(decrypted);
    assertArrayEquals(message, decrypted);
    assertEquals(0, streams[1].pendingDecryptBytes());
  }

  @Test
  void flippedBitCausesDecryptionFailureNotSilentCorruption() throws Exception {
    GcmFramedStreams[] streams = pair();

    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams[0].encrypt(ByteBuffer.wrap("attack at dawn".getBytes()), wire);

    // flip one bit in the ciphertext part of the frame
    int ciphertextStart = 4 + 12;
    wire.put(ciphertextStart, (byte) (wire.get(ciphertextStart) ^ 0x01));
    wire.flip();

    ByteBuffer plain = ByteBuffer.allocate(1024);
    PeerProtocolException e =
        assertThrows(PeerProtocolException.class, () -> streams[1].decrypt(wire, plain));
    assertTrue(e.getMessage().contains("authentication failed"));
    assertEquals(0, plain.position(), "no plaintext may be produced");
  }

  @Test
  void replayedFrameIsRejectedByNonceCounter() throws Exception {
    GcmFramedStreams[] streams = pair();

    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams[0].encrypt(ByteBuffer.wrap("frame0".getBytes()), wire);
    wire.flip();
    byte[] frame = new byte[wire.remaining()];
    wire.get(frame);

    ByteBuffer plain = ByteBuffer.allocate(1024);
    streams[1].decrypt(ByteBuffer.wrap(frame), plain);

    // replaying the identical frame must fail (receive counter has advanced)
    assertThrows(
        PeerProtocolException.class,
        () -> streams[1].decrypt(ByteBuffer.wrap(frame), ByteBuffer.allocate(1024)));
  }

  @Test
  void decryptKeepsFrameBufferedWhenOutputBufferIsTooSmall() throws Exception {
    GcmFramedStreams[] streams = pair();

    byte[] message = new byte[256];
    RANDOM.nextBytes(message);
    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams[0].encrypt(ByteBuffer.wrap(message), wire);
    wire.flip();

    // undersized output: the complete frame must stay buffered, nothing is written
    ByteBuffer tooSmall = ByteBuffer.allocate(message.length - 1);
    streams[1].decrypt(wire, tooSmall);
    assertEquals(0, tooSmall.position());
    assertTrue(streams[1].pendingDecryptBytes() > 0);

    // retry with enough capacity succeeds without re-sending any bytes
    ByteBuffer bigEnough = ByteBuffer.allocate(message.length);
    streams[1].decrypt(ByteBuffer.allocate(0), bigEnough);
    bigEnough.flip();
    byte[] decrypted = new byte[bigEnough.remaining()];
    bigEnough.get(decrypted);
    assertArrayEquals(message, decrypted);
    assertEquals(0, streams[1].pendingDecryptBytes());
  }

  @Test
  void invalidFrameLengthIsRejected() {
    GcmFramedStreams streams =
        new GcmFramedStreams(Protocol23Suites.link().aead(), randomKey(), randomKey());

    ByteBuffer bogus = ByteBuffer.allocate(8);
    bogus.putInt(Integer.MAX_VALUE);
    bogus.putInt(0);
    bogus.flip();

    assertThrows(
        PeerProtocolException.class, () -> streams.decrypt(bogus, ByteBuffer.allocate(64)));
  }

  @Test
  void encryptStopsWhenOutputBufferIsFull() {
    GcmFramedStreams streams =
        new GcmFramedStreams(Protocol23Suites.link().aead(), randomKey(), randomKey());

    byte[] message = new byte[1000];
    ByteBuffer input = ByteBuffer.wrap(message);
    ByteBuffer smallOutput = ByteBuffer.allocate(100);

    streams.encrypt(input, smallOutput);

    // some plaintext must remain for the next round, output respects its capacity
    assertTrue(input.hasRemaining());
    assertTrue(smallOutput.position() <= smallOutput.capacity());
  }

  @Test
  void nonceIsBigEndianCounter() {
    assertArrayEquals(
        new byte[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}, GcmFramedStreams.nonceFromCounter(12, 0));
    assertArrayEquals(
        new byte[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2},
        GcmFramedStreams.nonceFromCounter(12, 258));
  }

  /**
   * MS-CA review (Sentry flooding): a frame that does not authenticate is an everyday event on a
   * public port and must take the quiet "authentication failed" path. The port signals it with
   * {@link AeadAuthenticationException}, which is not an {@code AEADBadTagException} — a stale
   * catch would compile and send every tampered frame down the generic "decryption failed" path.
   */
  @Test
  void tamperedFrameTakesTheAuthenticationFailedPathNotTheGenericOne() {
    int nonceLen = Protocol23Suites.link().aead().nonceLength();
    int tagLen = Protocol23Suites.link().aead().tagLength();
    byte[] message = "attack at dawn".getBytes();
    int[] offsets = {
      4 + nonceLen, 4 + nonceLen + message.length, 4 + nonceLen + message.length + tagLen - 1
    };

    for (int offset : offsets) {
      GcmFramedStreams[] streams = pair();
      ByteBuffer wire = ByteBuffer.allocate(1024);
      streams[0].encrypt(ByteBuffer.wrap(message), wire);
      wire.put(offset, (byte) (wire.get(offset) ^ 0x80));
      wire.flip();

      ByteBuffer plain = ByteBuffer.allocate(1024);
      PeerProtocolException e =
          assertThrows(PeerProtocolException.class, () -> streams[1].decrypt(wire, plain));
      assertEquals("GCM frame authentication failed", e.getMessage(), "offset " + offset);
      assertEquals(0, plain.position(), "no plaintext may be produced");
    }
  }

  /** A frame under the wrong key is an authentication failure too, not a generic one. */
  @Test
  void frameUnderAnotherKeyTakesTheAuthenticationFailedPath() {
    GcmFramedStreams sender =
        new GcmFramedStreams(Protocol23Suites.link().aead(), randomKey(), randomKey());
    GcmFramedStreams receiver =
        new GcmFramedStreams(Protocol23Suites.link().aead(), randomKey(), randomKey());
    ByteBuffer wire = ByteBuffer.allocate(1024);
    sender.encrypt(ByteBuffer.wrap("attack at dawn".getBytes()), wire);
    wire.flip();

    PeerProtocolException e =
        assertThrows(
            PeerProtocolException.class, () -> receiver.decrypt(wire, ByteBuffer.allocate(1024)));
    assertEquals("GCM frame authentication failed", e.getMessage());
  }

  /**
   * The other half of the mapping: any failure of the AEAD that is not an authentication failure
   * keeps the generic message with the cause in it.
   */
  @Test
  void otherAeadFailureKeepsTheGenericDecryptionFailedMessage() {
    Aead real = Protocol23Suites.link().aead();
    Aead failingOpen =
        new Aead() {
          @Override
          public AlgId algId() {
            return real.algId();
          }

          @Override
          public int keyLength() {
            return real.keyLength();
          }

          @Override
          public int nonceLength() {
            return real.nonceLength();
          }

          @Override
          public int tagLength() {
            return real.tagLength();
          }

          @Override
          public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad)
              throws GeneralSecurityException {
            return real.seal(key, nonce, plaintext, aad);
          }

          @Override
          public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
              throws GeneralSecurityException {
            throw new GeneralSecurityException("cipher unavailable");
          }
        };
    byte[] key = randomKey();
    GcmFramedStreams streams = new GcmFramedStreams(failingOpen, key, key);
    ByteBuffer wire = ByteBuffer.allocate(1024);
    streams.encrypt(ByteBuffer.wrap("attack at dawn".getBytes()), wire);
    wire.flip();

    PeerProtocolException e =
        assertThrows(
            PeerProtocolException.class, () -> streams.decrypt(wire, ByteBuffer.allocate(1024)));
    assertEquals(
        "GCM frame decryption failed: java.security.GeneralSecurityException: cipher unavailable",
        e.getMessage());
  }

  @Test
  void keysOfTheWrongLengthAreRejectedWithTheAeadsKeyLength() {
    Aead aead = Protocol23Suites.link().aead();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new GcmFramedStreams(aead, new byte[16], randomKey()));
    assertEquals("GCM stream keys must be 32 bytes", e.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> new GcmFramedStreams(aead, randomKey(), new byte[33]));
  }

  /**
   * The frame counter is a {@code long}: an AEAD whose nonce cannot hold it is refused when the
   * stream is built, before a frame is written. Eight bytes are the smallest nonce that fits.
   */
  @Test
  void aeadWithANonceShorterThanTheFrameCounterIsRejected() {
    byte[] key = randomKey();

    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> new GcmFramedStreams(new NonceLengthStubAead(7), key, key));
    assertEquals("AEAD nonce of 7 bytes cannot hold the 8-byte frame counter", e.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> new GcmFramedStreams(new NonceLengthStubAead(0), key, key));

    GcmFramedStreams smallest = new GcmFramedStreams(new NonceLengthStubAead(8), key, key);
    ByteBuffer wire = ByteBuffer.allocate(64);
    smallest.encrypt(ByteBuffer.wrap(new byte[] {1, 2, 3}), wire);
    assertEquals(4 + 8 + 3, wire.position());
  }

  /** An "AEAD" that only declares lengths: 32-byte key, the given nonce length, no tag. */
  private static final class NonceLengthStubAead implements Aead {

    private final int nonceLength;

    NonceLengthStubAead(int nonceLength) {
      this.nonceLength = nonceLength;
    }

    @Override
    public AlgId algId() {
      return AlgId.of(0xFFFD);
    }

    @Override
    public int keyLength() {
      return 32;
    }

    @Override
    public int nonceLength() {
      return nonceLength;
    }

    @Override
    public int tagLength() {
      return 0;
    }

    @Override
    public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad) {
      return plaintext.clone();
    }

    @Override
    public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad) {
      return ciphertextAndTag.clone();
    }
  }
}
