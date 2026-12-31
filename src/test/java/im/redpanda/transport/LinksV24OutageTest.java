package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.transport.LinkTestNodes.Node;
import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The network between two nodes is gone for a while: dials fail and bytes get lost. */
class LinksV24OutageTest {

  /** The mean pause of the outbound thread. */
  private static final Duration PAUSE = Duration.ofMillis(2500);

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final Node a = nodes.node();
  private final Node b = nodes.node();
  private final TestRelay toA;
  private final TestRelay toB;

  /** The seed of each node: the other one. */
  private final Peer seedOfA;

  private final Peer seedOfB;

  LinksV24OutageTest() throws IOException {
    // the nodes know each other through the relays only, whose outage is the one of the network
    a.links.peerLists().learnsInboundAddresses = false;
    b.links.peerLists().learnsInboundAddresses = false;
    toA = new TestRelay(a.port);
    toB = new TestRelay(b.port);
    seedOfA = seed(a, toB);
    seedOfB = seed(b, toA);
  }

  @AfterEach
  void tearDown() throws IOException {
    nodes.close();
    toA.close();
    toB.close();
  }

  @ParameterizedTest
  @ValueSource(ints = {10, 20, 60})
  void bothNodesKeepEachOtherAndAreLinkedAgainAfterAnOutage(int seconds) throws Exception {
    linkThenOutage(Duration.ofSeconds(seconds));
    assertThat(a.context.getPeerList().snapshot()).contains(seedOfA);
    assertThat(b.context.getPeerList().snapshot()).contains(seedOfB);

    toA.up();
    toB.up();
    // an address whose retries are used up is dialled once a minute at most
    nodes.advance(Duration.ofMinutes(1));
    pass(a, seedOfA);
    pass(b, seedOfB);

    await(
        () ->
            a.links.isAliveTo(b.speaker.fingerprint())
                && b.links.isAliveTo(a.speaker.fingerprint()));
    assertThat(a.context.getPeerList().snapshot()).contains(seedOfA);
    assertThat(b.context.getPeerList().snapshot()).contains(seedOfB);
  }

  @Test
  void aPeerIsRemovedAfterAnHourOfFailedDials() throws Exception {
    linkThenOutage(Duration.ofSeconds(60));

    nodes.advance(Duration.ofMinutes(58));
    pass(a, seedOfA);
    pass(b, seedOfB);
    assertThat(a.context.getPeerList().snapshot()).contains(seedOfA);
    assertThat(b.context.getPeerList().snapshot()).contains(seedOfB);

    nodes.advance(Duration.ofMinutes(2));
    pass(a, seedOfA);
    pass(b, seedOfB);
    assertThat(a.context.getPeerList().snapshot()).doesNotContain(seedOfA);
    assertThat(b.context.getPeerList().snapshot()).doesNotContain(seedOfB);
  }

  @Test
  void theHourStartsWhenTheLinkEndsNotWhenTheNodeWasAuthenticated() throws Exception {
    pass(a, seedOfA);
    LinkV24 link = a.awaitLink();
    // no pass of the outbound thread has seen the link
    nodes.advance(Duration.ofHours(2));
    link.close("test");
    toB.down();

    for (int i = 0; i < 8; i++) {
      pass(a, seedOfA);
    }

    assertThat(seedOfA.retries).isGreaterThanOrEqualTo(5);
    assertThat(a.context.getPeerList().snapshot()).contains(seedOfA);
  }

  private static Peer seed(Node node, TestRelay relay) {
    Peer peer = new Peer("127.0.0.1", relay.port());
    node.context.getPeerList().add(peer);
    return peer;
  }

  /** Links both nodes, then lets the network be gone for the given time. */
  private void linkThenOutage(Duration outage) throws IOException {
    pass(a, seedOfA);
    await(() -> a.established().size() == 1 && b.established().size() == 1);
    // b authenticates a at its seed address and keeps the link a has dialled
    pass(b, seedOfB);
    assertThat(seedOfB.linkV24).isNull();
    pass(a, seedOfA);
    pass(b, seedOfB);

    toA.down();
    toB.down();
    for (Duration gone = Duration.ZERO; gone.compareTo(outage) < 0; gone = gone.plus(PAUSE)) {
      nodes.advance(PAUSE);
      a.links.tick();
      b.links.tick();
      pass(a, seedOfA);
      pass(b, seedOfB);
    }
  }

  /** One pass of the outbound thread, until its dial has succeeded or failed. */
  private static void pass(Node node, Peer seed) {
    new OutboundHandler(node.context).runOnce();
    await(
        () -> {
          LinkV24 link = seed.linkV24;
          return !seed.isConnecting && (link == null || link.isEstablished());
        });
  }
}
