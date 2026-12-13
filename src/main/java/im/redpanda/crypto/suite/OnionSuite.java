package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Map;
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

  @Override
  public Layer layer() {
    return Layer.ONION;
  }

  @Override
  public Map<String, Integer> sizes() {
    return Map.of("cellSize", cellSize);
  }
}
