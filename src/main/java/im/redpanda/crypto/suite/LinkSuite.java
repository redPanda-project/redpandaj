package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Objects;

/**
 * One registry row for the transport link between two nodes.
 *
 * <p>A LINK row carries exactly one key agreement (SPEC-crypto-agility §8): either a raw {@link
 * DiffieHellman} (only L-P23, protocol 23 runs raw X25519 and feeds the shared secret to the KDF;
 * deleted at the flag day) or a {@link Kem} (every protocol-24 row). {@link #usesKem()} tells
 * which; the accessor of the other one throws.
 *
 * @param id registry id
 * @param name short registry name
 * @param keyAgreement the Diffie-Hellman of a DH row, {@code null} for a KEM row
 * @param kem the KEM of a KEM row, {@code null} for a DH row
 * @param aead the AEAD of this row; key, nonce and tag lengths are read from it
 * @param kdf the KDF (and hash) of this row
 * @param purpose what the row is for
 */
public record LinkSuite(
    SuiteId id,
    String name,
    DiffieHellman keyAgreement,
    Kem kem,
    Aead aead,
    Kdf kdf,
    String purpose)
    implements Suite {

  public LinkSuite {
    SuiteChecks.idAndName(id, name, purpose, Layer.LINK);
    if ((keyAgreement == null) == (kem == null)) {
      throw new IllegalArgumentException(
          "LINK suite " + name + " needs exactly one of a DiffieHellman or a Kem");
    }
    Objects.requireNonNull(aead, "aead");
    Objects.requireNonNull(kdf, "kdf");
  }

  /** A row over a raw Diffie-Hellman (protocol 23). */
  public LinkSuite(
      SuiteId id, String name, DiffieHellman keyAgreement, Aead aead, Kdf kdf, String purpose) {
    this(id, name, Objects.requireNonNull(keyAgreement, "keyAgreement"), null, aead, kdf, purpose);
  }

  /** A row over a KEM (protocol 24). */
  public static LinkSuite overKem(
      SuiteId id, String name, Kem kem, Aead aead, Kdf kdf, String purpose) {
    return new LinkSuite(id, name, null, Objects.requireNonNull(kem, "kem"), aead, kdf, purpose);
  }

  /** Whether the key agreement of this row is a {@link Kem} rather than a raw Diffie-Hellman. */
  public boolean usesKem() {
    return kem != null;
  }

  /**
   * The raw Diffie-Hellman of this row.
   *
   * @throws IllegalStateException if this is a KEM row
   */
  @Override
  public DiffieHellman keyAgreement() {
    if (keyAgreement == null) {
      throw new IllegalStateException("LINK suite " + name + " uses a KEM, not a DiffieHellman");
    }
    return keyAgreement;
  }

  /**
   * The KEM of this row.
   *
   * @throws IllegalStateException if this is a raw Diffie-Hellman row
   */
  @Override
  public Kem kem() {
    if (kem == null) {
      throw new IllegalStateException("LINK suite " + name + " uses a DiffieHellman, not a KEM");
    }
    return kem;
  }

  @Override
  public Layer layer() {
    return Layer.LINK;
  }
}
