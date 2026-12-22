package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.RootSignatureSet;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** A root profile bound to the public keys a build trusts. Immutable. */
public final class RootProfile {

  private final RootSignatureSet algorithms;
  private final Map<AlgId, PublicKey> keys;

  private RootProfile(RootSignatureSet algorithms, Map<AlgId, PublicKey> keys) {
    this.algorithms = algorithms;
    this.keys = keys;
  }

  /**
   * @param registry where the profile is registered
   * @param id the profile id
   * @param publicKeysAscending one encoded key per algorithm of the profile, ascending by algorithm
   * @throws IllegalArgumentException if the registry has no such profile or the number of keys is
   *     wrong
   * @throws InvalidKeyException if a key is not a valid key of its algorithm
   */
  public static RootProfile of(SuiteRegistry registry, int id, List<byte[]> publicKeysAscending)
      throws InvalidKeyException {
    RootSignatureSet algorithms =
        registry
            .rootProfile(id)
            .orElseThrow(() -> new IllegalArgumentException("unknown root profile: " + id));
    List<SignatureSet.Member> members = algorithms.members();
    Objects.requireNonNull(publicKeysAscending, "publicKeysAscending");
    if (publicKeysAscending.size() != members.size()) {
      throw new IllegalArgumentException(
          "root profile " + id + " needs " + members.size() + " public keys");
    }
    Map<AlgId, PublicKey> keys = new LinkedHashMap<>();
    for (int i = 0; i < members.size(); i++) {
      SignatureSet.Member member = members.get(i);
      keys.put(member.algId(), member.verifier().publicKey(publicKeysAscending.get(i)));
    }
    return new RootProfile(algorithms, keys);
  }

  public int id() {
    return algorithms.profileId();
  }

  public boolean testnet() {
    return algorithms.testnet();
  }

  /** See {@link RootSignatureSet#verify}. */
  public boolean verify(RootPurpose purpose, byte[] message, SignatureBlock block) {
    return algorithms.verify(keys, purpose, message, block);
  }

  /** See {@link RootSignatureSet#hasShape}. */
  public boolean hasShape(SignatureBlock block) {
    return algorithms.hasShape(block);
  }

  /** See {@link RootSignatureSet#verifyCheapest}. */
  public boolean verifyCheapest(RootPurpose purpose, byte[] message, SignatureBlock block) {
    return algorithms.verifyCheapest(keys, purpose, message, block);
  }

  @Override
  public String toString() {
    return "RootProfile[" + algorithms.name() + " " + algorithms.profileId() + "]";
  }
}
