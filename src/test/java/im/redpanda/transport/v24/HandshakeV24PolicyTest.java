package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.IDENTITY;
import static im.redpanda.transport.v24.FrameTypeV24.NEED_BUNDLE;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.VERIFY;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.SuiteRule;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.transport.v24.Handshakes.Delivery;
import im.redpanda.transport.v24.Handshakes.End;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.util.Arrays;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/** Retry, {@code PolicyOffer} and {@code Alert} of the handshake. */
class HandshakeV24PolicyTest {

  private static final SuiteId L_H1 = SuiteId.of(0x0111);
  private static final SuiteId L_H2 = SuiteId.of(0x0112);

  private static final TestSpeakers SPEAKERS = new TestSpeakers();
  private static final TestSpeakers.Node ALICE = SPEAKERS.node();
  private static final TestSpeakers.Node BOB = SPEAKERS.node();
  private static final TestPolicies POLICIES = new TestPolicies(TestRoots.TESTNET);

  /** Link states of a policy: which of the two suites is preferred, and whether one is gone. */
  private static final List<SuiteRule> H1_FIRST = rules(SuiteState.PREFERRED, SuiteState.ACTIVE);

  private static final List<SuiteRule> H2_FIRST = rules(SuiteState.ACTIVE, SuiteState.PREFERRED);
  private static final List<SuiteRule> H1_ONLY = rules(SuiteState.PREFERRED, SuiteState.FORBIDDEN);
  private static final List<SuiteRule> H2_ONLY = rules(SuiteState.FORBIDDEN, SuiteState.PREFERRED);

  private static List<SuiteRule> rules(SuiteState h1, SuiteState h2) {
    return List.of(
        TestPolicies.rule(TestPolicies.L_H1, h1),
        TestPolicies.rule(TestPolicies.L_H2, h2),
        TestPolicies.rule(TestPolicies.O_C1, SuiteState.PREFERRED),
        TestPolicies.rule(TestPolicies.E_C1, SuiteState.PREFERRED));
  }

  private static PolicyService service(long epoch, List<SuiteRule> rules) {
    return new PolicyService(
        TestPolicies.SUITES,
        POLICIES.trusted(1, POLICIES.signed(epoch, rules)),
        new MemoryPolicyStore());
  }

  private static Party alice(long epoch, List<SuiteRule> rules) {
    Party party = new Party(SPEAKERS, ALICE.speaker());
    party.service = service(epoch, rules);
    return party;
  }

  private static Party bob(long epoch, List<SuiteRule> rules) {
    Party party = new Party(SPEAKERS, BOB.speaker());
    party.service = service(epoch, rules);
    return party;
  }

  private static Party client(long epoch, List<SuiteRule> rules) {
    Party party = new Party(SPEAKERS, null);
    party.service = service(epoch, rules);
    return party;
  }

  // --- retry ---

  @Test
  void differentPreferencesConnectByARetry() {
    for (Delivery delivery : Delivery.values()) {
      for (boolean light : new boolean[] {false, true}) {
        for (List<SuiteRule> node : List.of(H2_FIRST, H2_ONLY)) {
          Party dialer = light ? client(7, H1_FIRST) : alice(7, H1_FIRST);
          Party acceptor = bob(7, node);
          Wire wire = light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor);
          wire.delivery = delivery;

          wire.run();

          assertConnected(wire);
          assertThat(count(wire.dialer, SERVER_HELLO)).isEqualTo(2);
          assertThat(count(wire.acceptor, CLIENT_HELLO)).isEqualTo(2);
          assertThat(serverHello(wire.dialer.received.get(0)).getRetry()).isTrue();
          assertThat(serverHello(wire.dialer.received.get(1)).getSelectedSuite()).isEqualTo(0x0112);
          assertThat(dialer.kem.generated).isEqualTo(2);
          assertThat(dialer.kem.decapsulated).isOne();
          assertThat(acceptor.kem.encapsulated).isOne();
        }
      }
    }
  }

  @Test
  void aRetryCostsTheAcceptorNoKeyOperationAndNoSignature() {
    Party acceptor = bob(7, H2_FIRST);
    Wire wire = Wire.of(alice(7, H1_FIRST), acceptor);
    wire.dialer.start();
    SPEAKERS.counting.signedOperational.clear();
    SPEAKERS.counting.verified.clear();

    wire.acceptor.feed(wire.dialer.outbox.get(0));

    assertThat(wire.acceptor.outbox).hasSize(1);
    assertThat(serverHello(wire.acceptor.outbox.get(0)).getRetry()).isTrue();
    assertThat(serverHello(wire.acceptor.outbox.get(0)).getKemCiphertext().isEmpty()).isTrue();
    assertThat(acceptor.kem.encapsulated).isZero();
    assertThat(SPEAKERS.counting.signedOperational).isEmpty();
    assertThat(SPEAKERS.counting.verified).isEmpty();
  }

  @Test
  void aSecondClientHelloMustRepeatTheFirstButForTheKeyShare() {
    record Change(UnaryOperator<ClientHello.Builder> change, HandshakeFailureV24 failure) {}
    List<Change> changes =
        List.of(
            new Change(
                h -> h.setNonce(ByteString.copyFrom(new byte[32])), HandshakeFailureV24.BAD_RETRY),
            new Change(h -> h.addSuites(0x7000), HandshakeFailureV24.BAD_RETRY),
            new Change(h -> h.setPolicyEpoch(8), HandshakeFailureV24.BAD_RETRY),
            new Change(h -> h.setListenPort(1), HandshakeFailureV24.BAD_RETRY),
            new Change(h -> h.setClientType(1), HandshakeFailureV24.BAD_RETRY),
            new Change(h -> h.setShareSuite(0x0111), HandshakeFailureV24.BAD_SHARE_SUITE),
            new Change(
                h -> h.setKemPublic(ByteString.copyFrom(new byte[7])),
                HandshakeFailureV24.KEM_WRONG_LENGTH));
    for (Change change : changes) {
      Party acceptor = bob(7, H2_FIRST);
      Wire wire = Wire.of(alice(7, H1_FIRST), acceptor);
      wire.tamper =
          changing(
              wire,
              false,
              1,
              body -> change.change().apply(clientHello(body)).build().toByteArray());

      wire.run();

      assertThat(wire.acceptor.failure).isEqualTo(change.failure());
      assertThat(acceptor.kem.encapsulated).isZero();
    }
  }

  @Test
  void aRetryThatBreaksARuleIsRefused() {
    record Change(
        int index, UnaryOperator<ServerHello.Builder> change, HandshakeFailureV24 failure) {}
    List<Change> changes =
        List.of(
            new Change(0, h -> h.setSelectedSuite(0x0111), HandshakeFailureV24.BAD_SELECTED_SUITE),
            new Change(0, h -> h.setSelectedSuite(0xFF01), HandshakeFailureV24.BAD_SELECTED_SUITE),
            new Change(
                0, h -> h.clearSuites().addSuites(0x0111), HandshakeFailureV24.BAD_SELECTED_SUITE),
            new Change(
                0,
                h -> h.setKemCiphertext(ByteString.copyFrom(new byte[1])),
                HandshakeFailureV24.KEM_WRONG_LENGTH),
            // a second retry
            new Change(
                1,
                h -> h.setRetry(true).setSelectedSuite(0x0111).clearKemCiphertext(),
                HandshakeFailureV24.BAD_RETRY),
            new Change(1, h -> h.addSuites(0x7000), HandshakeFailureV24.BAD_RETRY),
            new Change(1, h -> h.setPolicyEpoch(8), HandshakeFailureV24.BAD_RETRY),
            new Change(1, h -> h.setSelectedSuite(0x0111), HandshakeFailureV24.BAD_SELECTED_SUITE),
            // only the transcript notices
            new Change(
                1,
                h -> h.setNonce(ByteString.copyFrom(new byte[32])),
                HandshakeFailureV24.RECORD_FAILED));
    for (Change change : changes) {
      Wire wire = Wire.of(alice(7, H1_FIRST), bob(7, H2_FIRST));
      wire.tamper =
          changing(
              wire,
              true,
              change.index(),
              body -> change.change().apply(serverHelloBody(body)).build().toByteArray());

      wire.run();

      assertThat(wire.dialer.failure).isEqualTo(change.failure());
      assertThat(wire.dialer.link).isNull();
      assertThat(wire.acceptor.link).isNull();
    }
  }

  // --- PolicyOffer ---

  @Test
  void theSideWithTheNewerPolicySendsItOnceAndTheOtherAppliesIt() {
    for (Delivery delivery : Delivery.values()) {
      for (boolean light : new boolean[] {false, true}) {
        for (boolean dialerBehind : new boolean[] {true, false}) {
          // with and without a retry before it
          for (List<SuiteRule> node : List.of(H1_FIRST, H2_FIRST)) {
            long own = dialerBehind ? 1 : 3;
            Party dialer = light ? client(own, H1_FIRST) : alice(own, H1_FIRST);
            Party acceptor = bob(dialerBehind ? 3 : 1, node);
            Wire wire = light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor);
            wire.delivery = delivery;

            wire.run();

            assertConnected(wire);
            assertThat(count(wire.dialer, POLICY_OFFER)).isEqualTo(dialerBehind ? 1 : 0);
            assertThat(count(wire.acceptor, POLICY_OFFER)).isEqualTo(dialerBehind ? 0 : 1);
            assertThat(dialer.service.epoch()).isEqualTo(3);
            assertThat(acceptor.service.epoch()).isEqualTo(3);
          }
        }
      }
    }
  }

  @Test
  void equalEpochsExchangeNoPolicy() {
    Wire wire = Wire.of(alice(3, H1_FIRST), bob(3, H1_FIRST)).run();

    assertConnected(wire);
    assertThat(count(wire.dialer, POLICY_OFFER)).isZero();
    assertThat(count(wire.acceptor, POLICY_OFFER)).isZero();
  }

  @Test
  void thePolicySentIsTheOneOfTheStart() {
    Party dialer = alice(1, H1_FIRST);
    Party acceptor = bob(3, H1_FIRST);
    Wire wire = Wire.of(dialer, acceptor);
    acceptor.service.accept(POLICIES.signed(4, H1_FIRST));

    wire.run();

    assertConnected(wire);
    assertThat(dialer.service.epoch()).isEqualTo(3);
  }

  @Test
  void theNewerPolicyIsAwaitedUntilTheFinishedOfItsSide() {
    for (boolean dialerBehind : new boolean[] {true, false}) {
      Party dialer = alice(dialerBehind ? 1 : 3, H1_FIRST);
      Party acceptor = bob(dialerBehind ? 3 : 1, H1_FIRST);
      Wire wire = Wire.of(dialer, acceptor);
      int[] offers = {0};
      int[] checked = {0};
      wire.tamper =
          (to, index, frame) -> {
            if (to != (dialerBehind ? wire.dialer : wire.acceptor)) {
              return frame;
            }
            if (frame[0] == POLICY_OFFER) {
              offers[0]++;
              return new byte[0];
            }
            // until the Finished of the other side has been taken
            if (count(to, FINISHED) == 0
                && (frame[0] == NEED_BUNDLE
                    || frame[0] == IDENTITY
                    || frame[0] == VERIFY
                    || frame[0] == FINISHED)) {
              assertThat(to.handshake.accepts(POLICY_OFFER)).as("index %s", index).isTrue();
              checked[0]++;
            } else if (to.link == null) {
              assertThat(to.handshake.accepts(POLICY_OFFER)).as("index %s", index).isFalse();
            }
            return frame;
          };

      wire.run();

      // without the offer the handshake goes on under the own policy
      assertConnected(wire);
      assertThat(offers[0]).isOne();
      assertThat(checked[0]).isEqualTo(dialerBehind ? 3 : 4);
      assertThat((dialerBehind ? dialer : acceptor).service.epoch()).isOne();
    }
  }

  @Test
  void anOfferOutOfOrderClosesTheConnection() {
    // a second one, and one of a side that is not ahead
    for (boolean towardsDialer : new boolean[] {true, false}) {
      for (long ahead : new long[] {0, 2}) {
        long sender = 1 + ahead;
        Party dialer = alice(towardsDialer ? 1 : sender, H1_FIRST);
        Party acceptor = bob(towardsDialer ? sender : 1, H1_FIRST);
        byte[] offer = offer((towardsDialer ? acceptor : dialer).service.signedPolicy());
        Wire wire = Wire.of(dialer, acceptor);
        wire.tamper =
            (to, index, frame) ->
                to == (towardsDialer ? wire.dialer : wire.acceptor) && frame[0] == VERIFY
                    ? concat(offer, ahead == 0 ? new byte[0] : offer, frame)
                    : frame;

        wire.run();

        assertThat((towardsDialer ? wire.dialer : wire.acceptor).failure)
            .isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
      }
    }
  }

  @Test
  void anOfferAfterTheFinishedOfItsSideClosesTheConnection() {
    for (boolean towardsDialer : new boolean[] {true, false}) {
      Party dialer = alice(towardsDialer ? 1 : 3, H1_FIRST);
      Party acceptor = bob(towardsDialer ? 3 : 1, H1_FIRST);
      byte[] offer = offer((towardsDialer ? acceptor : dialer).service.signedPolicy());
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          (to, index, frame) -> {
            if (to != (towardsDialer ? wire.dialer : wire.acceptor)) {
              return frame;
            }
            if (frame[0] == POLICY_OFFER) {
              return new byte[0];
            }
            // the delivered bundle, after the Finished of the other side
            return frame[0] == IDENTITY && count(to, FINISHED) == 1 ? concat(offer, frame) : frame;
          };

      wire.run();

      assertThat((towardsDialer ? wire.dialer : wire.acceptor).failure)
          .isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
    }
  }

  @Test
  void aPolicyItsSenderIsToBlameForClosesTheConnection() {
    byte[] newer = POLICIES.bytes(4, 0, H1_FIRST, TestPolicies.SIG_SETS);
    List<byte[]> blamed =
        List.of(
            offer(POLICIES.withBadSignature(newer, TestPolicies.ED25519)),
            offer(new byte[] {1, 2, 3}),
            offer(new byte[0]),
            // older than the hello of the sender announced
            offer(POLICIES.signed(1, H2_FIRST)),
            HandshakeCodecV24.frame(POLICY_OFFER, new byte[] {-1}));
    for (boolean towardsDialer : new boolean[] {true, false}) {
      for (byte[] replacement : blamed) {
        Party dialer = alice(towardsDialer ? 2 : 3, H1_FIRST);
        Party acceptor = bob(towardsDialer ? 3 : 2, H1_FIRST);
        Wire wire = Wire.of(dialer, acceptor);
        wire.tamper = replacingOffer(wire, towardsDialer, replacement);

        wire.run();

        End end = towardsDialer ? wire.dialer : wire.acceptor;
        assertThat(end.failure)
            .isIn(HandshakeFailureV24.POLICY_REJECTED, HandshakeFailureV24.MALFORMED_MESSAGE);
        assertThat(end.link).isNull();
        assertThat((towardsDialer ? dialer : acceptor).service.epoch()).isEqualTo(2);
      }
    }
  }

  @Test
  void aPolicyThatChangesNothingIsNoFault() {
    Party dialer = alice(2, H1_FIRST);
    Wire wire = Wire.of(dialer, bob(3, H1_FIRST));
    wire.tamper = replacingOffer(wire, true, offer(dialer.service.signedPolicy()));

    wire.run();

    assertConnected(wire);
    assertThat(dialer.service.epoch()).isEqualTo(2);
  }

  @Test
  void theSuiteIsJudgedByTheAppliedPolicy() {
    for (boolean towardsDialer : new boolean[] {true, false}) {
      Party dialer = alice(towardsDialer ? 1 : 2, H1_FIRST);
      Party acceptor = bob(towardsDialer ? 2 : 1, H1_FIRST);
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper = replacingOffer(wire, towardsDialer, offer(POLICIES.signed(5, H2_ONLY)));

      wire.run();

      End end = towardsDialer ? wire.dialer : wire.acceptor;
      assertThat(end.failure).isEqualTo(HandshakeFailureV24.SUITE_NOT_ACCEPTED);
      assertThat((towardsDialer ? dialer : acceptor).service.epoch()).isEqualTo(5);
    }
  }

  @Test
  void theSignatureSetIsJudgedByTheAppliedPolicyWheneverTheBundleArrives() {
    byte[] otherSets =
        POLICIES.signed(
            POLICIES.bytes(
                5,
                0,
                H1_FIRST,
                List.of(List.<AlgId>of(TestPolicies.ED25519, TestPolicies.SLH_DSA))));
    for (boolean towardsDialer : new boolean[] {true, false}) {
      // the bundle is cached or delivered; the offer comes before the ref or after it
      for (boolean cached : new boolean[] {true, false}) {
        for (boolean late : new boolean[] {false, true}) {
          Party dialer = alice(towardsDialer ? 1 : 2, H1_FIRST);
          Party acceptor = bob(towardsDialer ? 2 : 1, H1_FIRST);
          Party receiver = towardsDialer ? dialer : acceptor;
          if (cached) {
            receiver.knows((towardsDialer ? acceptor : dialer).speaker);
          }
          Wire wire = Wire.of(dialer, acceptor);
          wire.tamper =
              (to, index, frame) -> {
                if (to != (towardsDialer ? wire.dialer : wire.acceptor)) {
                  return frame;
                }
                if (frame[0] == POLICY_OFFER) {
                  return late ? new byte[0] : offer(otherSets);
                }
                return late && frame[0] == FINISHED ? concat(offer(otherSets), frame) : frame;
              };

          wire.run();

          End end = towardsDialer ? wire.dialer : wire.acceptor;
          assertThat(end.failure)
              .as("towards dialer %s, cached %s, late %s", towardsDialer, cached, late)
              .isIn(HandshakeFailureV24.BUNDLE_UNACCEPTABLE, HandshakeFailureV24.SIGNATURE_INVALID);
          assertThat(end.link).isNull();
        }
      }
    }
  }

  // --- Alert ---

  @Test
  void aDialerBehindTakesThePolicyOfTheAlertAndConnectsNextTime() {
    for (boolean light : new boolean[] {false, true}) {
      Party dialer = light ? client(1, H1_ONLY) : alice(1, H1_ONLY);
      Party acceptor = bob(3, H2_ONLY);
      SPEAKERS.counting.signedOperational.clear();
      SPEAKERS.counting.verified.clear();

      Wire first = (light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor)).run();

      assertThat(first.dialer.failure).isEqualTo(HandshakeFailureV24.NO_COMMON_SUITE);
      assertThat(first.acceptor.failure).isNull();
      assertThat(first.acceptor.handshake.accepts(POLICY_OFFER)).isFalse();
      assertThat(first.acceptor.handshake.accepts(CLIENT_HELLO)).isFalse();
      assertThat(dialer.service.epoch()).isEqualTo(3);
      assertThat(acceptor.kem.encapsulated).isZero();
      assertThat(SPEAKERS.counting.signedOperational).isEmpty();
      assertThat(SPEAKERS.counting.verified).isEmpty();

      assertConnected((light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor)).run());
    }
  }

  @Test
  void anAcceptorBehindGetsThePolicyBackAndConnectsNextTime() {
    for (boolean light : new boolean[] {false, true}) {
      Party dialer = light ? client(3, H1_ONLY) : alice(3, H1_ONLY);
      Party acceptor = bob(1, H2_ONLY);

      Wire first = (light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor)).run();

      assertThat(count(first.acceptor, POLICY_OFFER)).isOne();
      assertThat(first.acceptor.failure).isEqualTo(HandshakeFailureV24.NO_COMMON_SUITE);
      assertThat(first.dialer.failure).isNull();
      assertThat(first.dialer.link).isNull();
      assertThat(first.dialer.handshake.accepts(ALERT)).isFalse();
      assertThat(first.dialer.handshake.accepts(SERVER_HELLO)).isFalse();
      assertThat(acceptor.service.epoch()).isEqualTo(3);
      assertThat(acceptor.kem.encapsulated).isZero();

      assertConnected((light ? Wire.light(dialer, acceptor) : Wire.of(dialer, acceptor)).run());
    }
  }

  @Test
  void anAlertWithoutANewerPolicyOnlyCloses() {
    byte[] newer = POLICIES.bytes(4, 0, H2_ONLY, TestPolicies.SIG_SETS);
    List<byte[]> alerts =
        List.of(
            alert(1, new byte[0]),
            alert(1, new byte[] {1, 2, 3}),
            alert(1, POLICIES.withBadSignature(newer, TestPolicies.SLH_DSA)),
            alert(1, POLICIES.signed(2, H2_ONLY)),
            alert(2, POLICIES.signed(newer)),
            alert(0, POLICIES.signed(newer)));
    for (byte[] alert : alerts) {
      Party dialer = alice(2, H1_ONLY);
      Wire wire = Wire.of(dialer, bob(2, H1_ONLY));
      wire.dialer.start();

      wire.dialer.feed(alert);

      assertThat(wire.dialer.failure)
          .isIn(HandshakeFailureV24.NO_COMMON_SUITE, HandshakeFailureV24.BAD_ALERT);
      assertThat(wire.dialer.unsent).hasSize(1);
      assertThat(dialer.service.epoch()).isEqualTo(2);
    }
  }

  @Test
  void anAlertOutOfOrderClosesTheConnection() {
    byte[] alert = alert(1, POLICIES.signed(9, H1_FIRST));
    // after the retry, after the ServerHello, and towards an acceptor
    record Case(List<SuiteRule> node, boolean towardsDialer, byte before) {}
    for (Case one :
        List.of(
            new Case(H2_FIRST, true, SERVER_HELLO),
            new Case(H1_FIRST, true, IDENTITY),
            new Case(H1_FIRST, false, CLIENT_HELLO),
            new Case(H1_FIRST, false, IDENTITY))) {
      Party dialer = alice(7, H1_FIRST);
      Wire wire = Wire.of(dialer, bob(7, one.node()));
      boolean[] sent = {false};
      wire.tamper =
          (to, index, frame) -> {
            End target = one.towardsDialer() ? wire.dialer : wire.acceptor;
            boolean due =
                to == target
                    && frame[0] == one.before()
                    // the second ServerHello, the one after the retry
                    && (one.node() != H2_FIRST || index == 1);
            if (due && !sent[0]) {
              sent[0] = true;
              return concat(alert, frame);
            }
            return frame;
          };

      wire.run();

      assertThat((one.towardsDialer() ? wire.dialer : wire.acceptor).failure)
          .isEqualTo(HandshakeFailureV24.UNEXPECTED_TYPE);
      assertThat(dialer.service.epoch()).isEqualTo(7);
    }
  }

  @Test
  void theOfferAfterAnAlertIsJudgedLikeAnyOther() {
    Party dialer = alice(3, H1_ONLY);
    Party acceptor = bob(1, H2_ONLY);
    Wire wire = Wire.of(dialer, acceptor);
    byte[] newer = POLICIES.bytes(3, 0, H1_ONLY, TestPolicies.SIG_SETS);
    wire.tamper =
        replacingOffer(wire, false, offer(POLICIES.withBadSignature(newer, TestPolicies.ED25519)));

    wire.run();

    assertThat(wire.acceptor.failure).isEqualTo(HandshakeFailureV24.POLICY_REJECTED);
    assertThat(acceptor.service.epoch()).isOne();
  }

  // --- a policy that changes during the handshake ---

  /** Another connection applies {@code newer} right before the offer of epoch 3 arrives. */
  private void anOfferOvertakenBy(long newer) {
    for (boolean towardsDialer : new boolean[] {true, false}) {
      Party dialer = alice(towardsDialer ? 1 : 3, H1_FIRST);
      Party acceptor = bob(towardsDialer ? 3 : 1, H1_FIRST);
      Party receiver = towardsDialer ? dialer : acceptor;
      Wire wire = Wire.of(dialer, acceptor);
      wire.tamper =
          before(
              wire,
              towardsDialer,
              POLICY_OFFER,
              () -> receiver.service.accept(POLICIES.signed(newer, H1_FIRST)));

      wire.run();

      assertConnected(wire);
      assertThat(count(towardsDialer ? wire.dialer : wire.acceptor, POLICY_OFFER)).isOne();
      assertThat(receiver.service.epoch()).isEqualTo(newer);
    }
  }

  @Test
  void anOfferIsDueByTheEpochOfTheOwnHelloNotByTheOneInForce() {
    anOfferOvertakenBy(3);
  }

  @Test
  void aSenderThatWasOvertakenIsNotBlamed() {
    anOfferOvertakenBy(5);
  }

  @Test
  void anAlertIsAnsweredByTheEpochOfTheOwnHelloNotByTheOneInForce() {
    Party dialer = alice(1, H1_ONLY);
    Wire wire = Wire.of(dialer, bob(3, H2_ONLY));
    wire.tamper =
        before(wire, true, ALERT, () -> dialer.service.accept(POLICIES.signed(5, H1_ONLY)));

    wire.run();

    assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.NO_COMMON_SUITE);
    assertThat(count(wire.acceptor, POLICY_OFFER)).isZero();
    // a newer policy than the held one is in force, though not from this answer
    assertThat(wire.dialer.handshake.appliedPolicy()).isTrue();
  }

  @Test
  void aNodeBelowTheFloorGetsThePolicy() {
    Party dialer = alice(3, H1_ONLY);
    dialer.service =
        new PolicyService(
            TestPolicies.SUITES,
            POLICIES.trusted(3, POLICIES.signed(3, H1_ONLY)),
            new MemoryPolicyStore());
    Party acceptor = bob(1, H2_ONLY);

    Wire wire = Wire.of(dialer, acceptor).run();

    assertThat(count(wire.acceptor, POLICY_OFFER)).isOne();
    assertThat(acceptor.service.epoch()).isEqualTo(3);
  }

  @Test
  void theAlertCarriesThePolicyOfTheStart() {
    Party dialer = alice(1, H1_ONLY);
    Party acceptor = bob(3, H2_ONLY);
    Wire wire = Wire.of(dialer, acceptor);
    wire.tamper =
        before(
            wire, false, CLIENT_HELLO, () -> acceptor.service.accept(POLICIES.signed(5, H2_ONLY)));

    wire.run();

    assertThat(count(wire.dialer, ALERT)).isOne();
    assertThat(acceptor.service.epoch()).isEqualTo(5);
    assertThat(dialer.service.epoch()).isEqualTo(3);
  }

  // --- what the dialer keeps and learns ---

  @Test
  void aPolicyThatTookEffectIsReported() {
    for (boolean byAlert : new boolean[] {true, false}) {
      Wire behind =
          Wire.of(alice(1, byAlert ? H1_ONLY : H1_FIRST), bob(3, byAlert ? H2_ONLY : H1_FIRST))
              .run();
      assertThat(behind.dialer.handshake.appliedPolicy()).isTrue();
      assertThat(behind.acceptor.handshake.appliedPolicy()).isFalse();

      Wire ahead =
          Wire.of(alice(3, byAlert ? H1_ONLY : H1_FIRST), bob(1, byAlert ? H2_ONLY : H1_FIRST))
              .run();
      assertThat(ahead.dialer.handshake.appliedPolicy()).isFalse();
      assertThat(ahead.acceptor.handshake.appliedPolicy()).isTrue();
    }
  }

  @Test
  void aDialerHoldsNoKemKeyAfterAnAlertNorAfterAbort() {
    Wire alerted = Wire.of(alice(3, H1_ONLY), bob(1, H2_ONLY));
    alerted.run();
    assertThat(alerted.dialer.failure).isNull();
    assertThat(alerted.dialer.handshake.holdsEphemeralKey()).isFalse();

    Wire aborted = Wire.of(alice(3, H1_ONLY), bob(3, H1_ONLY));
    aborted.dialer.start();
    assertThat(aborted.dialer.handshake.holdsEphemeralKey()).isTrue();
    aborted.dialer.handshake.abort();
    assertThat(aborted.dialer.handshake.holdsEphemeralKey()).isFalse();
  }

  // --- a policy store that fails ---

  /** A dialer at epoch 3 with a verified policy of epoch 4 that cannot be stored. */
  private static Party aliceWithAFailingStore() {
    MemoryPolicyStore store = new MemoryPolicyStore();
    Party dialer = alice(3, H1_ONLY);
    dialer.service =
        new PolicyService(
            TestPolicies.SUITES, POLICIES.trusted(1, POLICIES.signed(3, H1_ONLY)), store);
    store.failSave = true;
    dialer.service.accept(POLICIES.signed(4, H1_ONLY));
    return dialer;
  }

  @Test
  void aDialerWithAFailingStoreStillBringsAnOlderNodeUpToDate() {
    Party acceptor = bob(1, H2_ONLY);

    Wire wire = Wire.of(aliceWithAFailingStore(), acceptor).run();

    assertThat(wire.dialer.failure).isNull();
    assertThat(count(wire.acceptor, POLICY_OFFER)).isOne();
    assertThat(acceptor.service.epoch()).isEqualTo(3);
  }

  @Test
  void aDialerWithAFailingStoreSendsNoOfferToANewerNode() {
    for (long node : new long[] {3, 5}) {
      Wire wire = Wire.of(aliceWithAFailingStore(), bob(node, H2_ONLY)).run();

      assertThat(wire.dialer.failure).isEqualTo(HandshakeFailureV24.NO_COMMON_SUITE);
      assertThat(count(wire.acceptor, POLICY_OFFER)).isZero();
    }
  }

  // --- helpers ---

  /** Runs {@code change} right before the first frame of {@code type} reaches that side. */
  private static Handshakes.Tamper before(
      Wire wire, boolean towardsDialer, byte type, Runnable change) {
    boolean[] done = {false};
    return (to, index, frame) -> {
      if (to == (towardsDialer ? wire.dialer : wire.acceptor) && frame[0] == type && !done[0]) {
        done[0] = true;
        change.run();
      }
      return frame;
    };
  }

  private static void assertConnected(Wire wire) {
    assertThat(wire.dialer.failure).isNull();
    assertThat(wire.acceptor.failure).isNull();
    assertThat(wire.dialer.link).isNotNull();
    assertThat(wire.acceptor.link).isNotNull();
    wire.acceptor.send(PING);
    wire.pump();
    assertThat(wire.dialer.traffic).last().isEqualTo(EstablishedV24.Kind.PING);
  }

  private static long count(End end, byte type) {
    return end.received.stream().filter(frame -> frame[0] == type).count();
  }

  private static Handshakes.Tamper changing(
      Wire wire, boolean towardsDialer, int index, UnaryOperator<byte[]> body) {
    return (to, at, frame) ->
        to == (towardsDialer ? wire.dialer : wire.acceptor) && at == index
            ? HandshakeCodecV24.frame(frame[0], body.apply(body(frame)))
            : frame;
  }

  private static Handshakes.Tamper replacingOffer(
      Wire wire, boolean towardsDialer, byte[] replacement) {
    return (to, index, frame) ->
        to == (towardsDialer ? wire.dialer : wire.acceptor) && frame[0] == POLICY_OFFER
            ? replacement
            : frame;
  }

  private static byte[] offer(byte[] signedPolicy) {
    return HandshakeCodecV24.frame(POLICY_OFFER, HandshakeCodecV24.encodePolicyOffer(signedPolicy));
  }

  private static byte[] alert(int code, byte[] signedPolicy) {
    return HandshakeCodecV24.frame(ALERT, HandshakeCodecV24.encodeAlert(code, signedPolicy));
  }

  private static byte[] concat(byte[]... frames) {
    int length = Arrays.stream(frames).mapToInt(frame -> frame.length).sum();
    byte[] all = new byte[length];
    int at = 0;
    for (byte[] frame : frames) {
      System.arraycopy(frame, 0, all, at, frame.length);
      at += frame.length;
    }
    return all;
  }

  private static byte[] body(byte[] frame) {
    return Arrays.copyOfRange(frame, FrameReaderV24.HEADER_LENGTH, frame.length);
  }

  private static ClientHello.Builder clientHello(byte[] body) {
    return parsed(() -> ClientHello.parseFrom(body).toBuilder());
  }

  private static ServerHello.Builder serverHelloBody(byte[] body) {
    return parsed(() -> ServerHello.parseFrom(body).toBuilder());
  }

  private static ServerHello serverHello(byte[] frame) {
    return serverHelloBody(body(frame)).build();
  }

  private interface Parsing<T> {
    T parse() throws InvalidProtocolBufferException;
  }

  private static <T> T parsed(Parsing<T> parsing) {
    try {
      return parsing.parse();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }
}
