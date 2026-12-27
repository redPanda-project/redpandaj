package im.redpanda.crypto.policy;

import static im.redpanda.crypto.policy.TestPolicies.ED25519;
import static im.redpanda.crypto.policy.TestPolicies.SLH_DSA;
import static im.redpanda.crypto.policy.TestPolicies.SUITES;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.proto.CryptoPolicy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Random sequences of policies, store failures and restarts with fixed seeds. SLH-DSA is faked, see
 * {@link TestPolicies}.
 */
class PolicyServiceModelTest {

  private static final int SEEDS = 150;
  private static final int STEPS = 40;
  private static final int HIGHEST = 8;
  private static final int BASELINE = 2;

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final List<byte[]> genuine = new ArrayList<>();
  private final List<Long> epochs = new ArrayList<>();
  private final List<byte[]> inputs = new ArrayList<>();
  // signed by the root, in a form this build cannot use
  private final List<byte[]> unsupported = new ArrayList<>();
  private final List<Long> unsupportedEpochs = new ArrayList<>();
  private final TrustedRoot trusted;
  private final byte[] highest;

  PolicyServiceModelTest() {
    for (long epoch = 1; epoch <= HIGHEST; epoch++) {
      for (int variant = 0; variant < 2; variant++) {
        genuine.add(policies.signed(epoch, variant));
        epochs.add(epoch);
      }
    }
    inputs.addAll(genuine);
    for (long epoch : new long[] {1, 4, HIGHEST, HIGHEST + 1}) {
      byte[] bytes = policies.bytes(epoch, 2, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
      inputs.add(policies.withBadSignature(bytes, ED25519));
      inputs.add(policies.withBadSignature(bytes, SLH_DSA));
    }
    for (long epoch : new long[] {4, HIGHEST - 1}) {
      unsupported.add(
          policies.signed(
              CryptoPolicy.newBuilder()
                  .setRootProfile(policies.root.profileId())
                  .setEpoch(epoch)
                  .build()
                  .toByteArray()));
      unsupportedEpochs.add(epoch);
    }
    inputs.addAll(unsupported);
    inputs.add(new byte[0]);
    inputs.add(new byte[] {-1, -1});
    trusted = policies.trusted(1, genuine.get(2 * (BASELINE - 1)));
    highest = genuine.get(2 * (HIGHEST - 1));
  }

  /** The epoch of a genuine policy, 0 for anything else. */
  private long epochOf(byte[] wire) {
    for (int i = 0; i < genuine.size(); i++) {
      if (Arrays.equals(wire, genuine.get(i))) {
        return epochs.get(i);
      }
    }
    return 0;
  }

  /** The epoch of what the root signed, usable by this build or not. */
  private long storedEpochOf(byte[] wire) {
    for (int i = 0; i < unsupported.size(); i++) {
      if (Arrays.equals(wire, unsupported.get(i))) {
        return unsupportedEpochs.get(i);
      }
    }
    return epochOf(wire);
  }

  @Test
  void epochsNeverFallAndOnlyWhatTheRootSignedTakesEffect() {
    for (int seed = 0; seed < SEEDS; seed++) {
      run(seed);
    }
  }

  private void run(int seed) {
    Random random = new Random(seed);
    MemoryPolicyStore store = new MemoryPolicyStore();
    if (random.nextInt(4) == 0) {
      store.content = inputs.get(random.nextInt(inputs.size())).clone();
    }
    PolicyService service = new PolicyService(SUITES, trusted, store);
    long effective = service.epoch();
    long stored = storedEpochOf(store.content);
    for (int step = 0; step < STEPS; step++) {
      String at = "seed " + seed + " step " + step;
      store.failLoad = random.nextInt(4) == 0;
      store.failSave = random.nextInt(4) == 0;
      store.writeBeforeFailing = random.nextBoolean();
      byte[] before = service.signedPolicy();
      boolean restart = random.nextInt(10) == 0;
      if (restart) {
        // another build may have left a newer policy behind that this one cannot use
        int other = random.nextInt(unsupported.size());
        if (random.nextBoolean() && unsupportedEpochs.get(other) >= stored) {
          store.content = unsupported.get(other).clone();
          stored = unsupportedEpochs.get(other);
        }
        service = new PolicyService(SUITES, trusted, store);
        effective = service.epoch();
      } else {
        byte[] input = inputs.get(random.nextInt(inputs.size()));
        long offered = epochOf(input);
        service.accept(input);
        if (offered > 0 && offered < service.epoch()) {
          // once the store has been read, a replay costs nothing, however it fails afterwards
          store.failLoad = false;
          service.accept(input);
          store.failLoad = random.nextBoolean();
          policies.counting.verified.clear();
          service.accept(input);
          assertThat(policies.counting.verified).as(at).isEmpty();
        }
      }
      assertThat(service.epoch()).as(at).isGreaterThanOrEqualTo(effective);
      effective = service.epoch();
      assertThat(epochOf(service.signedPolicy())).as(at).isEqualTo(effective);
      assertThat(storedEpochOf(store.content)).as(at).isGreaterThanOrEqualTo(stored);
      stored = storedEpochOf(store.content);
      byte[] after = service.signedPolicy();
      if (!restart && !Arrays.equals(before, after)) {
        // a newer policy takes effect only once a save of it has succeeded; of the same epoch the
        // stored one is taken as it is found
        assertThat(after)
            .as(at)
            .isEqualTo(epochOf(after) > epochOf(before) ? store.confirmed : store.content);
      }
    }
    store.failLoad = false;
    store.failSave = false;
    service.accept(highest);
    assertThat(service.epoch()).as("seed " + seed + " healed").isEqualTo(HIGHEST);
    assertThat(epochOf(store.content)).as("seed " + seed + " healed").isEqualTo(HIGHEST);
  }
}
