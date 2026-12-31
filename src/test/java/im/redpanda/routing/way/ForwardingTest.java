package im.redpanda.routing.way;

import static im.redpanda.routing.way.TestIds.id;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import im.redpanda.routing.way.Forwarding.Action;
import im.redpanda.routing.way.Forwarding.Answer;
import im.redpanda.routing.way.Forwarding.Key;
import im.redpanda.routing.way.Forwarding.Outcome;
import im.redpanda.routing.way.Forwarding.Send;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.junit.jupiter.api.Test;

class ForwardingTest {

  private final KademliaId own = id(64);
  private final KademliaId target = id(0);
  private final KademliaId from = id(200);
  private final KademliaId best = id(1);
  private final KademliaId second = id(2);
  private final List<KademliaId> links = List.of(from, best, second, id(3));
  private final Forwarding forwarding = new Forwarding(own, new TransitWeights(), n -> false);
  private final Key key = new Key(1, 1);

  /** As the origin, which starts with 17. */
  private List<Action> own() {
    return forwarding.arrives(key, target, null, 0, 100, links, 0);
  }

  private List<Action> arrives(int budget) {
    return forwarding.arrives(key, target, from, budget, 100, links, 0);
  }

  private static Send send(List<Action> actions) {
    assertThat(actions).hasSize(1);
    return (Send) actions.get(0);
  }

  @Test
  void aQuarterIsHeldBackForTheSecondTry() {
    Send first = send(arrives(11));
    assertThat(first.to()).isEqualTo(best);
    assertThat(first.budget()).isEqualTo(8);
    Send next = send(forwarding.timeout(key, first.number(), links, 1));
    assertThat(next.to()).isEqualTo(second);
    assertThat(next.budget()).isEqualTo(1);
    assertThat(forwarding.timeout(key, next.number(), links, 2))
        .containsExactly(new Answer(key, from, Outcome.NO_WAY, 0));
  }

  @Test
  void noWayBringsTheRestBackButNotMoreThanGiven() {
    send(arrives(11));
    Send next = send(forwarding.result(key, best, Outcome.NO_WAY, 99, links, 1));
    assertThat(next.budget()).isEqualTo(9);
    assertThat(forwarding.result(key, second, Outcome.NO_WAY, 5, links, 2))
        .containsExactly(new Answer(key, from, Outcome.NO_WAY, 5));
  }

  @Test
  void aLateArrivalOfTheFirstTryCounts() {
    send(arrives(16));
    send(forwarding.linkLost(best, links, 1));
    assertThat(forwarding.result(key, best, Outcome.ARRIVED, 0, links, 2))
        .containsExactly(new Answer(key, from, Outcome.ARRIVED, 0));
    assertThat(arrives(9)).containsExactly(new Answer(key, from, Outcome.ARRIVED, 9));
  }

  @Test
  void aSecondCopyWhileRunningIsBusyAndAFailedOneMayComeAgain() {
    send(arrives(16));
    assertThat(arrives(9)).containsExactly(new Answer(key, from, Outcome.BUSY, 9));
    forwarding.result(key, best, Outcome.NO_WAY, 0, links, 1);
    forwarding.result(key, second, Outcome.NO_WAY, 0, links, 2);
    send(arrives(9));
  }

  @Test
  void onlyThoseAskedAreHeard() {
    send(arrives(16));
    assertThat(forwarding.result(key, id(3), Outcome.ARRIVED, 0, links, 1)).isEmpty();
  }

  @Test
  void whoNeverAnsweredIsNamedWhenThePacketIsForgotten() {
    Send first = send(arrives(16));
    send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.result(key, second, Outcome.ARRIVED, 0, links, 2);
    assertThat(forwarding.expire(2 + Forwarding.KEPT_MS))
        .containsExactly(new Forwarding.Unanswered(best));
  }

  @Test
  void aLateAnswerOrALostLinkOwesNothing() {
    Send first = send(arrives(16));
    send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.result(key, second, Outcome.ARRIVED, 0, links, 2);
    forwarding.result(key, best, Outcome.NO_WAY, 0, links, 3);
    assertThat(forwarding.expire(2 + Forwarding.KEPT_MS)).isEmpty();
    send(forwarding.arrives(new Key(3, 3), target, from, 16, 1, links, 0));
    forwarding.linkLost(best, links, 1);
    forwarding.result(new Key(3, 3), second, Outcome.ARRIVED, 0, links, 2);
    assertThat(forwarding.expire(2 + Forwarding.KEPT_MS)).isEmpty();
  }

  @Test
  void theOriginStartsWithSeventeenWhateverIsSaid() {
    Send sent = send(forwarding.arrives(key, target, null, 0, 1, links, 0));
    assertThat(sent.budget()).isEqualTo(Forwarding.MAX_LINK_BUDGET);
  }

  @Test
  void aForwarderStartsWithWhatCameInAtMostTwelve() {
    assertThat(send(arrives(99)).budget()).isEqualTo(8);
  }

  @Test
  void sendsStayWithinTheLimitWhenNobodyHasAWay() {
    assertThat(new Net(true).sends()).isBetween(3, Forwarding.MAX_SENDS);
  }

  @Test
  void sendsStayWithinTheLimitWhenNoAnswerComesBack() {
    assertThat(new Net(false).sends()).isBetween(3, Forwarding.MAX_SENDS);
  }

  /**
   * One packet for a target that is not there, played through forty servers that are all linked to
   * each other. Without answers every try ends by its timer.
   */
  private static final class Net {
    private final Map<KademliaId, Forwarding> servers = new LinkedHashMap<>();
    private final Deque<Runnable> messages = new ArrayDeque<>();
    private final Deque<Runnable> timers = new ArrayDeque<>();
    private final Key packet = new Key(9, 9);
    private final KademliaId gone = id(0);
    private final boolean answers;
    private final Random unqueued;
    private int sends;
    private int answered;

    Net(boolean answers) {
      this(answers, null);
    }

    /** With a random source, one send in three is not queued. */
    Net(boolean answers, Random unqueued) {
      this.answers = answers;
      this.unqueued = unqueued;
      for (int i = 1; i <= 40; i++) {
        servers.put(id(i), new Forwarding(id(i), new TransitWeights(), n -> false));
      }
    }

    int sends() {
      arrive(id(40), null, 0);
      while (!messages.isEmpty() || !timers.isEmpty()) {
        (messages.isEmpty() ? timers : messages).pop().run();
        assertThat(sends).isLessThan(1000);
      }
      return sends;
    }

    private List<KademliaId> links(KademliaId server) {
      return servers.keySet().stream().filter(n -> !n.equals(server)).toList();
    }

    private void arrive(KademliaId at, KademliaId from, int budget) {
      play(at, servers.get(at).arrives(packet, gone, from, budget, 1, links(at), 0));
    }

    private void play(KademliaId at, List<Action> actions) {
      for (Action action : actions) {
        if (action instanceof Send s && unqueued != null && unqueued.nextInt(3) == 0) {
          play(at, servers.get(at).notSent(packet, s.number(), links(at), 0));
        } else if (action instanceof Send s) {
          sends++;
          messages.add(() -> arrive(s.to(), at, s.budget()));
          // the latest try is the deepest one, with the shortest timer
          timers.push(() -> play(at, servers.get(at).timeout(packet, s.number(), links(at), 0)));
        } else if (action instanceof Answer a && a.to() == null) {
          answered++;
        } else if (action instanceof Answer a && answers) {
          messages.add(
              () ->
                  play(
                      a.to(),
                      servers
                          .get(a.to())
                          .result(packet, at, a.outcome(), a.rest(), links(a.to()), 0)));
        }
      }
    }
  }

  @Test
  void theOriginIsAnsweredWithinTheLimitWhenSendsAreNotQueued() {
    for (int seed = 0; seed < 200; seed++) {
      Net net = new Net(true, new Random(seed));
      assertThat(net.sends()).isLessThanOrEqualTo(Forwarding.MAX_SENDS);
      assertThat(net.answered).isPositive();
    }
  }

  @Test
  void theFartherNeighbourIsAskedWhenTheNearerCannotBeQueued() {
    List<KademliaId> two = List.of(best, id(200, 1));
    Send first = send(forwarding.arrives(key, target, from, 11, 1, two, 0));
    assertThat(send(forwarding.notSent(key, first.number(), two, 1)).to()).isEqualTo(id(200, 1));
  }

  @Test
  void busyIfNothingCanBeQueued() {
    List<KademliaId> one = List.of(best);
    Send first = send(forwarding.arrives(key, target, from, 11, 1, one, 0));
    assertThat(forwarding.notSent(key, first.number(), one, 1))
        .containsExactly(new Answer(key, from, Outcome.BUSY, 11));
  }

  /** Enough finished packets to fill that memory several times over. */
  private void manyOtherPacketsFinish() {
    for (int i = 0; i < 2 * Forwarding.MAX_FINISHED; i++) {
      forwarding.arrives(new Key(2, i), target, id(100 + i % 16), 1, 1, links, 1);
    }
  }

  @Test
  void whatIsOwedIsChargedAfterManyOtherPackets() {
    Send first = send(arrives(16));
    Send next = send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.timeout(key, next.number(), links, 2);
    manyOtherPacketsFinish();
    assertThat(forwarding.expire(Forwarding.KEPT_MS)).contains(new Forwarding.Unanswered(best));
  }

  @Test
  void aLateAnswerClearsWhatIsOwedAlsoForAForgottenPacket() {
    Send first = send(arrives(16));
    send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.result(key, second, Outcome.ARRIVED, 0, links, 2);
    manyOtherPacketsFinish();
    forwarding.result(key, best, Outcome.NO_WAY, 0, links, 3);
    assertThat(forwarding.expire(Forwarding.KEPT_MS))
        .noneMatch(a -> a instanceof Forwarding.Unanswered);
  }

  @Test
  void onlySoManyAnswersAreWaitedForFromOneNeighbour() {
    for (int i = 0; i <= Forwarding.MAX_OWED; i++) {
      forwarding.arrives(new Key(4, i), target, from, 16, 1, List.of(best), 0);
    }
    assertThat(forwarding.expire(Forwarding.KEPT_MS))
        .filteredOn(a -> a instanceof Forwarding.Unanswered)
        .hasSize(Forwarding.MAX_OWED);
  }

  @Test
  void aRunningPacketWhoseTimerNeverCameIsAnswered() {
    send(arrives(16));
    assertThat(forwarding.expire(Forwarding.KEPT_MS))
        .contains(new Answer(key, from, Outcome.NO_WAY, 3));
    assertThat(forwarding.running()).isZero();
  }

  @Test
  void aLostLinkTakesTheWeightWithIt() {
    TransitWeights weights = new TransitWeights();
    weights.failed(best);
    new Forwarding(own, weights, n -> false).linkLost(best, links, 0);
    assertThat(weights.get(best)).isEqualTo(TransitWeights.START);
  }

  @Test
  void theTargetAnswersAndOpensOnce() {
    Forwarding atTarget = new Forwarding(target, new TransitWeights(), n -> false);
    assertThat(atTarget.arrives(key, target, from, 3, 100, links, 0)).hasSize(2);
    assertThat(atTarget.arrives(key, target, from, 3, 100, links, 1))
        .containsExactly(new Answer(key, from, Outcome.ARRIVED, 3));
  }

  @Test
  void manyFinishedPacketsOfOneNeighbourAreStillAllAnswered() {
    for (int i = 0; i < 600; i++) {
      Key k = new Key(2, i);
      Send sent = send(forwarding.arrives(k, target, from, 12, 100, links, i * 100L));
      assertThat(forwarding.result(k, sent.to(), Outcome.ARRIVED, 0, links, i * 100L + 1))
          .containsExactly(new Answer(k, from, Outcome.ARRIVED, 0));
    }
  }

  @Test
  void beyondTheShareOfRunningPacketsTheAnswerIsBusyWithTheBudgetAndNothingIsSent() {
    int share = Forwarding.MAX_PACKETS / Forwarding.NEIGHBOUR_SHARE;
    for (int i = 0; i < share; i++) {
      send(forwarding.arrives(new Key(2, i), target, from, 11, 10, links, 0));
    }
    Key more = new Key(2, share);
    assertThat(forwarding.arrives(more, target, from, 11, 10, links, 0))
        .containsExactly(new Answer(more, from, Outcome.BUSY, 11));
    assertThat(forwarding.running()).isEqualTo(share);
    assertThat(forwarding.linkLost(best, links, 1)).hasSize(share);
  }

  @Test
  void aSenderBeyondItsShareOfTheFinishedOnesLosesItsOwnOldest() {
    Forwarding atTarget = new Forwarding(target, new TransitWeights(), n -> false);
    atTarget.arrives(key, target, best, 3, 1, links, 0);
    int share = Forwarding.MAX_FINISHED / Forwarding.NEIGHBOUR_SHARE;
    for (int i = 0; i <= share; i++) {
      atTarget.arrives(new Key(2, i), target, from, 3, 1, links, 0);
    }
    assertThat(atTarget.finished()).isEqualTo(share + 1);
    // still known, so not opened again
    assertThat(atTarget.arrives(key, target, best, 3, 1, links, 1)).hasSize(1);
    assertThat(atTarget.arrives(new Key(2, 0), target, from, 3, 1, links, 1)).hasSize(2);
  }

  @Test
  void aFullMemoryOfFinishedPacketsDropsTheOldest() {
    Forwarding atTarget = new Forwarding(target, new TransitWeights(), n -> false);
    for (int i = 0; i <= Forwarding.MAX_FINISHED; i++) {
      atTarget.arrives(new Key(2, i), target, id(100 + i % 16), 3, 1, links, 0);
    }
    assertThat(atTarget.finished()).isEqualTo(Forwarding.MAX_FINISHED);
    assertThat(atTarget.arrives(new Key(2, 0), target, from, 3, 1, links, 1)).hasSize(2);
  }

  @Test
  void aSendThatWasNotQueuedIsNeitherATryNorPaidFor() {
    Send first = send(arrives(11));
    Send instead = send(forwarding.notSent(key, first.number(), links, 1));
    assertThat(instead.to()).isEqualTo(second);
    assertThat(instead.budget()).isEqualTo(first.budget());
    assertThat(instead.attempt()).isEqualTo(1);
    forwarding.result(key, second, Outcome.ARRIVED, 0, links, 2);
    assertThat(forwarding.expire(2 + Forwarding.KEPT_MS)).isEmpty();
  }

  @Test
  void theTimerOfAnEarlierRoundDoesNothing() {
    Send old = send(arrives(16));
    Send next = send(forwarding.result(key, best, Outcome.NO_WAY, 0, links, 1));
    forwarding.result(key, next.to(), Outcome.NO_WAY, 0, links, 2);
    send(arrives(9));
    assertThat(forwarding.timeout(key, old.number(), links, 3)).isEmpty();
    assertThat(forwarding.timeout(key, next.number(), links, 3)).isEmpty();
  }

  @Test
  void aFailedPacketThatComesAgainKeepsWhatIsOwingForItsTime() {
    Send first = send(arrives(16));
    send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.result(key, second, Outcome.NO_WAY, 0, links, 2);
    List<KademliaId> others = List.of(from, id(3));
    assertThat(forwarding.arrives(key, target, from, 9, 100, others, 3))
        .singleElement()
        .isInstanceOf(Send.class);
    forwarding.result(key, id(3), Outcome.NO_WAY, 0, others, 4);
    assertThat(forwarding.expire(2 + Forwarding.KEPT_MS))
        .containsExactly(new Forwarding.Unanswered(best));
  }

  @Test
  void aLateArrivalOfAnEarlierRoundCounts() {
    Send first = send(arrives(16));
    send(forwarding.timeout(key, first.number(), links, 1));
    forwarding.result(key, second, Outcome.NO_WAY, 0, links, 2);
    send(forwarding.arrives(key, target, from, 9, 100, List.of(from, id(3)), 3));
    assertThat(forwarding.result(key, best, Outcome.ARRIVED, 0, links, 4))
        .containsExactly(new Answer(key, from, Outcome.ARRIVED, 0));
    // only the one asked in the new round never answered
    assertThat(forwarding.expire(4 + Forwarding.KEPT_MS))
        .containsExactly(new Forwarding.Unanswered(id(3)));
  }
}
