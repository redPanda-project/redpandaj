package im.redpanda.core;

import static im.redpanda.crypto.policy.TestPolicies.L_H1;
import static im.redpanda.crypto.policy.TestPolicies.L_H2;
import static im.redpanda.crypto.policy.TestPolicies.rule;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.PolicyTestSupport.LogCapture;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;

/** The log lines of the node about its policy. SLH-DSA is faked. */
class NodePolicyTest {

  private final TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
  private final MemoryPolicyStore store = new MemoryPolicyStore();

  private PolicyService service() {
    return policies.service(1, store);
  }

  private static LogCapture capture() {
    return new LogCapture(NodePolicy.class);
  }

  private static String all(LogCapture log) {
    return String.join("\n", log.lines.stream().map(LogCapture.Line::message).toList());
  }

  @Test
  void theStartNamesEpochOriginAndTheStoredPolicy() {
    PolicyService baseline = service();
    try (LogCapture log = capture()) {
      new NodePolicy(baseline);
      assertThat(all(log))
          .contains("epoch 1 in effect, from the baseline of the root", "no crypto policy stored");
      assertThat(log.at(Level.ERROR)).isEmpty();
    }

    store.content = policies.signed(5);
    PolicyService stored = service();
    try (LogCapture log = capture()) {
      new NodePolicy(stored);
      assertThat(all(log))
          .contains("epoch 5 in effect, from the stored policy", "stored crypto policy is in use");
    }

    store.content = new TestPolicies(TestRoots.PRODUCTION).signed(5);
    PolicyService foreign = service();
    try (LogCapture log = capture()) {
      new NodePolicy(foreign);
      assertThat(log.at(Level.WARN)).singleElement().asString().contains("WRONG_ROOT", "kept");
    }

    store.failLoad = true;
    PolicyService unreadable = service();
    try (LogCapture log = capture()) {
      new NodePolicy(unreadable);
      assertThat(log.at(Level.WARN)).singleElement().asString().contains("cannot be read");
    }
  }

  @Test
  void anAppliedPolicyIsLoggedAndRejectedOnesOnlyAtDebug() {
    NodePolicy policy = new NodePolicy(service());
    try (LogCapture log = capture()) {
      assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.APPLIED);
      assertThat(log.at(Level.INFO)).containsExactly("crypto policy epoch 2 applied");
      log.lines.clear();

      assertThat(policy.accept(new byte[] {1, 2, 3}).decision())
          .isEqualTo(PolicyDecision.MALFORMED);
      assertThat(policy.accept(policies.signed(1)).decision())
          .isEqualTo(PolicyDecision.LOWER_EPOCH);
      assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.SAME);
      assertThat(log.lines).extracting(LogCapture.Line::level).containsOnly(Level.DEBUG);
    }
    assertThat(policy.view().epoch()).isEqualTo(2);
    assertThat(policy.signedPolicy()).isEqualTo(store.content);
  }

  @Test
  void anEquivocationIsAnErrorOncePerEpoch() {
    NodePolicy policy = new NodePolicy(service());
    policy.accept(policies.signed(2));
    try (LogCapture log = capture()) {
      policy.accept(policies.signed(2, 1));
      policy.accept(policies.signed(2, 2));
      policy.accept(policies.signed(2, 1));
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("epoch 2");
      log.lines.clear();

      policy.accept(policies.signed(3));
      assertThat(log.at(Level.ERROR)).isEmpty();
      policy.accept(policies.signed(3, 1));
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("epoch 3");
    }
  }

  @Test
  void aSuspicionAndItsProofAreOneLineEach() {
    NodePolicy policy = new NodePolicy(service());
    policy.accept(policies.signed(2));
    byte[] other = policies.bytes(2, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    byte[] mangled = policies.withBadSignature(other, TestPolicies.SLH_DSA);
    try (LogCapture log = capture()) {
      policy.accept(mangled);
      policy.accept(mangled);
      assertThat(log.at(Level.ERROR))
          .singleElement()
          .asString()
          .contains("epoch 2", "not all of its signatures");
      log.lines.clear();

      policy.accept(policies.signed(other));
      policy.accept(policies.signed(other));
      policy.accept(mangled);
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("epoch 2");
      assertThat(log.at(Level.WARN)).isEmpty();
    }
  }

  @Test
  void aPolicyThatTakesEffectWithoutBeingAppliedByTheCallIsLogged() {
    var rules = List.of(rule(L_H1, SuiteState.FORBIDDEN), rule(L_H2, SuiteState.SUNSET));
    NodePolicy policy = new NodePolicy(service());
    store.failSave = true;
    policy.accept(policies.signed(2, rules));
    store.failSave = false;
    try (LogCapture log = capture()) {
      assertThat(policy.accept(policies.signed(1)).decision())
          .isEqualTo(PolicyDecision.LOWER_EPOCH);
      assertThat(log.at(Level.INFO)).containsExactly("crypto policy epoch 2 applied");
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("update required");
    }
  }

  @Test
  void anUnsupportedStoredPolicyIsNamedAtTheStart() {
    // more bytes than this build takes, signed for real
    store.content = policies.beyondTheLimits(9, 0, 1 << 17);
    PolicyService service = service();
    try (LogCapture log = capture()) {
      new NodePolicy(service);
      assertThat(log.at(Level.WARN))
          .singleElement()
          .asString()
          .contains("not supported", "TOO_LARGE", "kept");
    }
  }

  @Test
  void anEquivocationWithTheBaselineIsReportedAtTheStart() {
    store.content = policies.signed(1, 1);
    PolicyService service = service();
    try (LogCapture log = capture()) {
      new NodePolicy(service);
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("epoch 1");
    }
  }

  @Test
  void aPolicyWithoutAUsableSuiteAsksForAnUpdate() {
    var rules = List.of(rule(L_H1, SuiteState.FORBIDDEN), rule(L_H2, SuiteState.SUNSET));
    NodePolicy policy = new NodePolicy(service());
    assertThat(policy.updateRequired()).isFalse();
    try (LogCapture log = capture()) {
      policy.accept(policies.signed(2, rules));
      assertThat(log.at(Level.ERROR))
          .singleElement()
          .asString()
          .contains("FATAL", "LINK", "update required");
    }
    assertThat(policy.updateRequired()).isTrue();

    // and again at the next start
    PolicyService restarted = service();
    try (LogCapture log = capture()) {
      new NodePolicy(restarted);
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("FATAL");
    }
  }

  @Test
  void aStoreFailureIsWarnedAboutOnce() {
    NodePolicy policy = new NodePolicy(service());
    store.failSave = true;
    try (LogCapture log = capture()) {
      assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
      assertThat(policy.accept(policies.signed(2)).decision()).isEqualTo(PolicyDecision.NOT_STORED);
      assertThat(log.at(Level.WARN)).hasSize(1);
    }
  }

  @Test
  void aProofIsStillReportedWhenALaterEpochIsOnlySuspected() {
    NodePolicy policy = new NodePolicy(service());
    policy.accept(policies.signed(2));
    policy.accept(policies.signed(2, 1));
    policy.accept(policies.signed(3));
    byte[] other = policies.bytes(3, 1, TestPolicies.baselineRules(), TestPolicies.SIG_SETS);
    try (LogCapture log = capture()) {
      policy.accept(policies.withBadSignature(other, TestPolicies.SLH_DSA));
      assertThat(log.at(Level.ERROR)).singleElement().asString().contains("epoch 3");
    }
  }

  @Test
  void aStoreFailureIsWarnedAboutAgainOnceTheStoreWasSeenWorking() {
    store.content = policies.signed(5);
    store.failLoad = true;
    NodePolicy policy = new NodePolicy(service());
    try (LogCapture log = capture()) {
      policy.accept(policies.signed(2));
      store.failLoad = false;
      policy.accept(policies.signed(5));
      store.failSave = true;
      policy.accept(policies.signed(6));
      // says nothing about the store
      policy.accept(new byte[] {-1});
      policy.accept(policies.signed(6));
      assertThat(log.at(Level.WARN)).filteredOn(line -> line.contains("store failed")).hasSize(2);
    }
  }

  @Test
  void aStoreThatBecomesUnreadableAgainAfterAnAppliedPolicyIsNamedAgain() {
    store.failLoad = true;
    PolicyService service = service();
    try (LogCapture log = capture()) {
      NodePolicy policy = new NodePolicy(service);
      store.failLoad = false;
      policy.accept(policies.signed(2));
      store.failSave = true;
      policy.accept(policies.signed(3));
      store.failLoad = true;
      policy.accept(policies.signed(3));
      assertThat(log.at(Level.WARN)).filteredOn(line -> line.contains("cannot be read")).hasSize(2);
    }
  }

  @Test
  void aStoredPolicyFoundUnsupportedAfterTheStartIsNamedOnce() {
    store.content = policies.beyondTheLimits(9, 0, 1 << 17);
    store.failLoad = true;
    NodePolicy policy = new NodePolicy(service());
    store.failLoad = false;
    try (LogCapture log = capture()) {
      policy.accept(policies.signed(4));
      policy.accept(policies.signed(4));
      assertThat(log.at(Level.WARN))
          .singleElement()
          .asString()
          .contains("not supported", "TOO_LARGE");
    }
  }

  @Test
  void aListenerHearsEveryChangeOnceInOrderAndOutsideTheLock() {
    NodePolicy policy = new NodePolicy(service());
    List<Long> first = new ArrayList<>();
    List<Long> second = new ArrayList<>();
    AtomicBoolean locked = new AtomicBoolean();
    assertThat(
            policy
                .addListener(
                    applied -> {
                      locked.set(locked.get() || Thread.holdsLock(policy));
                      first.add(applied.epoch());
                      throw new IllegalStateException("a broken listener");
                    })
                .epoch())
        .isEqualTo(1);
    policy.addListener(applied -> second.add(applied.epoch()));

    policy.accept(policies.signed(2));
    // neither of these changes anything
    policy.accept(policies.signed(2));
    policy.accept(policies.signed(1));
    policy.accept(policies.signed(5));

    assertThat(first).containsExactly(2L, 5L);
    assertThat(second).containsExactly(2L, 5L);
    assertThat(locked).isFalse();
  }

  @Test
  void aPendingPolicyIsToldWhenItTakesEffect() {
    NodePolicy policy = new NodePolicy(service());
    List<AppliedPolicy> told = new ArrayList<>();
    policy.addListener(told::add);
    store.failSave = true;
    policy.accept(policies.signed(2));
    assertThat(told).isEmpty();

    store.failSave = false;
    policy.retryPending();

    assertThat(told).containsExactly(policy.current());
  }

  /** A change made by a listener, or while one runs, comes after the one being told. */
  @Test
  void aChangeWhileListenersRunKeepsTheOrder() {
    NodePolicy policy = new NodePolicy(service());
    List<String> told = new ArrayList<>();
    List<AppliedPolicy> late = new ArrayList<>();
    policy.addListener(
        applied -> {
          told.add("first " + applied.epoch());
          if (applied.epoch() == 2) {
            policy.accept(policies.signed(3));
            // registered while epoch 3 waits to be told: it starts from it
            assertThat(policy.addListener(late::add).epoch()).isEqualTo(3);
          }
        });
    policy.addListener(applied -> told.add("second " + applied.epoch()));

    policy.accept(policies.signed(2));

    assertThat(told).containsExactly("first 2", "second 2", "first 3", "second 3");
    assertThat(late).isEmpty();
    policy.accept(policies.signed(4));
    assertThat(late).extracting(AppliedPolicy::epoch).containsExactly(4L);
  }
}
