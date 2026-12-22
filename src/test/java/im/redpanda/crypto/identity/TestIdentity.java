package im.redpanda.crypto.identity;

import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.Arrays;
import java.util.List;

/** Public keys from fixed seeds. SLH-DSA derivation is slow, so they are derived once. */
final class TestIdentity {

  static final SuiteRegistry REGISTRY = Protocol24Suites.registry();

  /** Anchor keys, ascending: Ed25519, ML-DSA-87, SLH-DSA-SHA2-256s. */
  static final List<PublicKey> ANCHOR_KEYS = derive(Protocol24Suites.nodeAnchorSet(), 1);

  /** Operational keys, ascending: Ed25519, ML-DSA-87. */
  static final List<PublicKey> SIG_KEYS = derive(Protocol24Suites.nodeOperationalSet(), 2);

  static final PublicKey HOP_KEY =
      Protocol23Suites.onion()
          .keyAgreement()
          .deriveKeyPair(seed(Protocol23Suites.onion().keyAgreement().seedLength(), 3), new byte[0])
          .publicKey();

  static final List<SuiteId> SUITES = List.of(Protocol23Suites.onion().id());

  static final IdentityAnchor ANCHOR = IdentityAnchor.of(REGISTRY, ANCHOR_KEYS);

  private TestIdentity() {}

  private static List<PublicKey> derive(SignatureSet set, int fill) {
    return set.members().stream()
        .map(SignatureSet.Member::signer)
        .map(
            signer ->
                signer.deriveKeyPair(seed(signer.seedLength(), fill), new byte[0]).publicKey())
        .toList();
  }

  private static byte[] seed(int length, int fill) {
    byte[] seed = new byte[length];
    Arrays.fill(seed, (byte) fill);
    return seed;
  }
}
