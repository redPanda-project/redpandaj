package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * One registry row for the garlic layers.
 *
 * <p>Phase 1 of MS-CA: the key agreement is a raw {@link DiffieHellman}, used ephemeral-static (a
 * fresh key pair per layer against the hop's static key). The spec's class diagram shows a {@code
 * Kem} here; that is the result of spike S2 and not part of phase 1.
 *
 * @param id registry id
 * @param name short registry name
 * @param keyAgreement the key agreement of this row
 * @param aead the AEAD of this row; key, nonce and tag lengths are read from it
 * @param kdf the KDF (and hash) of this row
 * @param cellSize size in bytes of one onion packet on the wire; every packet of this suite has
 *     exactly this size
 * @param purpose what the row is for
 */
public record OnionSuite(
    SuiteId id,
    String name,
    DiffieHellman keyAgreement,
    Aead aead,
    Kdf kdf,
    int cellSize,
    String purpose)
    implements Suite {

  public OnionSuite {
    SuiteChecks.idAndName(id, name, purpose, Layer.ONION);
    Objects.requireNonNull(keyAgreement, "keyAgreement");
    Objects.requireNonNull(aead, "aead");
    Objects.requireNonNull(kdf, "kdf");
    if (cellSize <= 0) {
      throw new IllegalArgumentException("suite " + id + ": cell size must be positive");
    }
  }

  /**
   * Writes this row's id as it stands on the wire ({@link SuiteId#ENCODED_LENGTH} bytes,
   * big-endian), for the codec of a suite-tagged onion format: into the packet header, the
   * associated data and the KDF label. The codec never holds the id itself; {@link
   * SuiteRegistry#readOnion} is the way back.
   */
  public void writeId(ByteBuffer buffer) {
    id.writeTo(buffer);
  }

  @Override
  public Layer layer() {
    return Layer.ONION;
  }
}
