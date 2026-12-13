package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Objects;

/**
 * One registry row for the transport link between two nodes.
 *
 * <p>Phase 1 of MS-CA: the key agreement is a raw {@link DiffieHellman} (protocol 23 runs raw
 * X25519 and feeds the shared secret to the KDF). The spec's class diagram shows a {@code Kem}
 * here; that arrives with protocol 24 in phase 2.
 *
 * @param id registry id
 * @param name short registry name
 * @param keyAgreement the key agreement of this row
 * @param aead the AEAD of this row; key, nonce and tag lengths are read from it
 * @param kdf the KDF (and hash) of this row
 * @param purpose what the row is for
 */
public record LinkSuite(
    SuiteId id, String name, DiffieHellman keyAgreement, Aead aead, Kdf kdf, String purpose)
    implements Suite {

  public LinkSuite {
    SuiteChecks.idAndName(id, name, purpose, Layer.LINK);
    Objects.requireNonNull(keyAgreement, "keyAgreement");
    Objects.requireNonNull(aead, "aead");
    Objects.requireNonNull(kdf, "kdf");
  }

  @Override
  public Layer layer() {
    return Layer.LINK;
  }
}
