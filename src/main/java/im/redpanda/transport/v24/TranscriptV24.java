package im.redpanda.transport.v24;

import im.redpanda.crypto.Kdf;
import java.io.ByteArrayOutputStream;

/**
 * The handshake transcript of SPEC-crypto-agility §4.1: the plaintext frames {@code u8(type) ‖
 * u32(length of the plaintext body) ‖ body}, one after the other, with the body bytes as they were
 * sent or as they were opened. Which frames belong to it is the handshake's decision. Not
 * thread-safe.
 */
final class TranscriptV24 {

  private final ByteArrayOutputStream frames = new ByteArrayOutputStream();

  /** Appends one frame from its plaintext body. */
  void append(byte type, byte[] body) {
    frames.writeBytes(HandshakeCodecV24.frame(type, body));
  }

  /** After a retry the first {@code ClientHello}, all there is so far, stands as its hash. */
  void retry(Kdf kdf) {
    byte[] hash = hash(kdf);
    frames.reset();
    frames.writeBytes(hash);
  }

  /** {@code TH}: the hash of the suite over everything appended so far. */
  byte[] hash(Kdf kdf) {
    return kdf.hash(bytes());
  }

  /** A copy of {@code T}. */
  byte[] bytes() {
    return frames.toByteArray();
  }
}
