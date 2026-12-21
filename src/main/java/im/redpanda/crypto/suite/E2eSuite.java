package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Objects;

/**
 * One registry row for end-to-end crypto (1:1 ratchet, groups).
 *
 * <p>The node does not run end-to-end crypto itself. The row exists because the registry is shared
 * with the light client, which mirrors it from the generated {@code crypto-registry.json}.
 *
 * @param id registry id
 * @param name short registry name
 * @param keyAgreement the key agreement of this row
 * @param aead the AEAD of this row; key, nonce and tag lengths are read from it
 * @param kdf the KDF (and hash) of this row
 * @param purpose what the row is for
 */
public record E2eSuite(
    SuiteId id, String name, DiffieHellman keyAgreement, Aead aead, Kdf kdf, String purpose)
    implements Suite {

  public E2eSuite {
    SuiteChecks.idAndName(id, name, purpose, Layer.E2E);
    Objects.requireNonNull(keyAgreement, "keyAgreement");
    Objects.requireNonNull(aead, "aead");
    Objects.requireNonNull(kdf, "kdf");
  }

  @Override
  public Layer layer() {
    return Layer.E2E;
  }
}
