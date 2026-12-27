package im.redpanda.crypto.policy;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.SigSet;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Policies signed by a test root ({@link TestRoots}, no secrets). SLH-DSA is faked and every
 * executed verification is recorded in {@link #counting}.
 */
public final class TestPolicies {

  public static final SuiteRegistry SUITES = Protocol24Suites.registry();

  public static final AlgId ED25519 = AlgId.of(0x0201);
  public static final AlgId ML_DSA = AlgId.of(0x0203);
  public static final AlgId SLH_DSA = AlgId.of(0x0210);

  public static final SuiteId L_P23 = SuiteId.of(0x0100);
  public static final SuiteId L_H1 = SuiteId.of(0x0111);
  public static final SuiteId L_H2 = SuiteId.of(0x0112);
  public static final SuiteId O_C1 = SuiteId.of(0x0201);
  public static final SuiteId O_C2 = SuiteId.of(0x0202);
  public static final SuiteId E_C1 = SuiteId.of(0x0301);

  public static final List<List<AlgId>> SIG_SETS = List.of(List.of(ED25519, ML_DSA));

  public final CountingRootRegistry counting = new CountingRootRegistry(true);
  public final TestRoots.TestRoot root;

  public TestPolicies(TestRoots.TestRoot root) {
    this.root = root;
  }

  public static SuiteRule rule(SuiteId suite, SuiteState state) {
    return new SuiteRule(suite, state, 0);
  }

  public static List<SuiteRule> baselineRules() {
    return List.of(
        rule(L_H1, SuiteState.PREFERRED),
        rule(L_H2, SuiteState.ACTIVE),
        rule(O_C1, SuiteState.PREFERRED),
        rule(O_C2, SuiteState.ACTIVE),
        rule(E_C1, SuiteState.PREFERRED));
  }

  public byte[] bytes(long epoch, long issuedAt, List<SuiteRule> rules, List<List<AlgId>> sets) {
    return PolicyContent.encode(SUITES, root.profileId(), epoch, issuedAt, rules, sets).bytes();
  }

  public SignatureBlock sign(byte[] policy) {
    try {
      return counting
          .profile(root.profileId())
          .sign(root.privateKeys(), RootPurpose.POLICY, policy);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException(e);
    }
  }

  public byte[] wrap(byte[] policy, SignatureBlock block) {
    return PolicyEnvelope.encode(SUITES, policy, block);
  }

  public byte[] signed(byte[] policy) {
    return wrap(policy, sign(policy));
  }

  /** The baseline rules at an epoch; {@code variant} makes other bytes of the same epoch. */
  public byte[] signed(long epoch, int variant) {
    return signed(bytes(epoch, variant, baselineRules(), SIG_SETS));
  }

  public byte[] signed(long epoch) {
    return signed(epoch, 0);
  }

  public byte[] signed(long epoch, List<SuiteRule> rules) {
    return signed(bytes(epoch, 0, rules, SIG_SETS));
  }

  /** The signature of the given algorithm is broken, the other one stays good. */
  public byte[] withBadSignature(byte[] policy, AlgId broken) {
    List<SignatureBlock.Entry> entries = new ArrayList<>();
    for (SignatureBlock.Entry entry : sign(policy).entries()) {
      byte[] signature = entry.signature();
      if (entry.algId().equals(broken)) {
        signature[0] ^= 1;
      }
      entries.add(new SignatureBlock.Entry(entry.algId(), signature));
    }
    return wrap(policy, new SignatureBlock(entries));
  }

  /** A policy of this root that is beyond the limits of this build, signed for real. */
  public byte[] beyondTheLimits(long epoch, int rules, int padding) {
    CryptoPolicy.Builder message =
        CryptoPolicy.newBuilder()
            .setRootProfile(root.profileId())
            .setEpoch(epoch)
            .addNodeSigSets(SigSet.newBuilder().addAlgIds(0x0201));
    for (int i = 0; i < rules; i++) {
      message.addRules(im.redpanda.crypto.proto.SuiteRule.newBuilder().setSuiteId(0x7000 + i));
    }
    message.setUnknownFields(
        UnknownFieldSet.newBuilder()
            .addField(
                99,
                UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFrom(new byte[padding]))
                    .build())
            .build());
    byte[] bytes = message.build().toByteArray();
    return SignedPolicy.newBuilder()
        .setPolicy(ByteString.copyFrom(bytes))
        .addAllRootSigs(CryptoProtoCodec.signatures(sign(bytes)))
        .build()
        .toByteArray();
  }

  /** The root choice of a build with the switch in the given position. */
  public static Optional<TrustedRoot> chooseRoot(
      boolean active,
      Supplier<Optional<TrustedRoot>> embedded,
      Supplier<Optional<TrustedRoot>> injected) {
    return EmbeddedRoot.choose(active, embedded, injected);
  }

  public TrustedRoot trusted(long minPolicyEpoch, byte[] signedBaseline) {
    try {
      return new TrustedRoot(
          RootProfile.of(counting.registry, root.profileId(), root.encodedPublicKeys()),
          minPolicyEpoch,
          signedBaseline);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A service with a baseline of the given epoch and no floor above 1. */
  public PolicyService service(long baselineEpoch, PolicyStore store) {
    TrustedRoot trusted = trusted(1, signed(baselineEpoch));
    return new PolicyService(SUITES, trusted, store);
  }
}
