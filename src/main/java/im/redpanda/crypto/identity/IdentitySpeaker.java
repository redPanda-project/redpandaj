package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.suite.SignatureSet;
import java.security.InvalidKeyException;
import java.util.Map;

/**
 * What the node speaks with at one moment: its own verified key bundle and the operational private
 * keys that belong to exactly that bundle. {@link OwnIdentity#speaker()} hands it out; a later
 * renewal does not change an instance. The private keys never leave it. Immutable.
 */
public final class IdentitySpeaker {

  private final VerifiedBundle bundle;
  private final SignatureSet operationalSet;
  private final Map<AlgId, PrivateKey> operationalKeys;

  IdentitySpeaker(
      VerifiedBundle bundle, SignatureSet operationalSet, Map<AlgId, PrivateKey> operationalKeys) {
    this.bundle = bundle;
    this.operationalSet = operationalSet;
    this.operationalKeys = Map.copyOf(operationalKeys);
  }

  public VerifiedBundle bundle() {
    return bundle;
  }

  /** The fingerprint of the ref to {@link #bundle()}. */
  public Fingerprint fingerprint() {
    return bundle.fingerprint();
  }

  /** The {@code seq} of the ref to {@link #bundle()}. */
  public long seq() {
    return bundle.content().seq();
  }

  /**
   * Signs with every operational key of the bundle. Blocks for as long as that takes: never call it
   * on the selector thread.
   */
  public SignatureBlock sign(byte[] context, byte[] message) throws InvalidKeyException {
    return operationalSet.sign(operationalKeys, context, message);
  }
}
