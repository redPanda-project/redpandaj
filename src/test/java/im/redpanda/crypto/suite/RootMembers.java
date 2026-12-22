package im.redpanda.crypto.suite;

import java.util.List;

/** Test access to the members of a root profile, which production code does not get. */
public final class RootMembers {

  private RootMembers() {}

  public static List<SignatureSet.Member> of(RootSignatureSet profile) {
    return profile.members();
  }
}
