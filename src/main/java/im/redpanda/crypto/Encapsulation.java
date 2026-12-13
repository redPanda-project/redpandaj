package im.redpanda.crypto;

import java.util.Objects;

/**
 * Result of {@link Kem#encapsulate}: the ciphertext to send and the shared secret to keep.
 * Immutable; bytes are copied on the way in and out, and {@link #toString()} never shows the
 * secret.
 */
public final class Encapsulation {

  private final byte[] ciphertext;
  private final byte[] sharedSecret;

  public Encapsulation(byte[] ciphertext, byte[] sharedSecret) {
    this.ciphertext = Objects.requireNonNull(ciphertext, "ciphertext").clone();
    this.sharedSecret = Objects.requireNonNull(sharedSecret, "sharedSecret").clone();
  }

  /** A copy of the ciphertext (the KEM's public output). */
  public byte[] ciphertext() {
    return ciphertext.clone();
  }

  /** A copy of the shared secret. */
  public byte[] sharedSecret() {
    return sharedSecret.clone();
  }

  @Override
  public String toString() {
    return "Encapsulation[ciphertext " + ciphertext.length + " bytes]";
  }
}
