package im.redpanda.crypto.suite;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/** What a root signature is for: the fixed prefix of the signed bytes. */
public enum RootPurpose {
  /** A crypto policy (spec section 6.1). */
  POLICY("rp-policy-v1"),

  /** A software update (spec section 7). */
  UPDATE("rp-update-v2");

  private final String prefix;

  RootPurpose(String prefix) {
    this.prefix = prefix;
  }

  /** ASCII prefix followed by the message; built here and nowhere else. */
  byte[] signedBytes(byte[] message) {
    byte[] ascii = prefix.getBytes(StandardCharsets.US_ASCII);
    return ByteBuffer.allocate(ascii.length + message.length).put(ascii).put(message).array();
  }
}
