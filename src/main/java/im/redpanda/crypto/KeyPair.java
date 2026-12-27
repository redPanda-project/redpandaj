package im.redpanda.crypto;

import java.util.Objects;

/**
 * A private key with its public counterpart, both of the same algorithm.
 *
 * @param privateKey the private half
 * @param publicKey the public half
 */
public record KeyPair(PrivateKey privateKey, PublicKey publicKey) {

  public KeyPair {
    Objects.requireNonNull(privateKey, "privateKey");
    Objects.requireNonNull(publicKey, "publicKey");
    if (!privateKey.algId().equals(publicKey.algId())) {
      throw new IllegalArgumentException(
          "key pair halves belong to different algorithms: "
              + privateKey.algId()
              + " / "
              + publicKey.algId());
    }
  }

  /** The algorithm both halves belong to. */
  public AlgId algId() {
    return publicKey.algId();
  }
}
