package im.redpanda.crypto.policy;

import java.util.Objects;

/** Everything a build knows about its root. */
public final class TrustedRoot {

  private final RootProfile profile;
  private final long minPolicyEpoch;
  private final byte[] signedBaseline;

  /**
   * @param profile the root keys
   * @param minPolicyEpoch the lowest epoch this build accepts, at least 1
   * @param signedBaseline the embedded {@code SignedPolicy}; not verified here
   * @throws IllegalArgumentException if the epoch is below 1 or the baseline is empty
   */
  public TrustedRoot(RootProfile profile, long minPolicyEpoch, byte[] signedBaseline) {
    this.profile = Objects.requireNonNull(profile, "profile");
    Objects.requireNonNull(signedBaseline, "signedBaseline");
    if (minPolicyEpoch < 1) {
      throw new IllegalArgumentException("minPolicyEpoch must be at least 1: " + minPolicyEpoch);
    }
    if (signedBaseline.length == 0) {
      throw new IllegalArgumentException("signedBaseline is empty");
    }
    this.minPolicyEpoch = minPolicyEpoch;
    this.signedBaseline = signedBaseline.clone();
  }

  public RootProfile profile() {
    return profile;
  }

  public long minPolicyEpoch() {
    return minPolicyEpoch;
  }

  /** A copy. */
  public byte[] signedBaseline() {
    return signedBaseline.clone();
  }

  @Override
  public String toString() {
    return "TrustedRoot[" + profile + ", minPolicyEpoch=" + minPolicyEpoch + "]";
  }
}
