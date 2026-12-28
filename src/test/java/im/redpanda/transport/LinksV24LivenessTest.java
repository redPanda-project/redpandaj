package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import java.io.ByteArrayOutputStream;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What keeps a protocol-24 link alive, and how often a link is pinged and answers. */
class LinksV24LivenessTest {

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  @Test
  void everyOpenedFrameKeepsALinkAlive() throws Exception {
    Node a = nodes.node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();

      // never a PONG, but another frame every 40 s
      for (int i = 1; i <= 3; i++) {
        nodes.advance(Duration.ofSeconds(40));
        client.send(session.seal(FrameTypeV24.PING, new byte[0]));
        long pings = i;
        await(() -> link.pingsReceived() == pings);
        a.links.tick();
        assertThat(link.isEstablished()).isTrue();
      }

      nodes.advance(Duration.ofSeconds(66));
      a.links.tick();
      assertThat(link.state()).isEqualTo(LinkV24.State.CLOSED);
    }
  }

  @Test
  void aNodeThatSendsFramesAndNoPongStaysAlive() {
    Node a = nodes.node();
    Node b = nodes.node();
    b.dial(a);
    LinkV24 atA = a.awaitLink();
    LinkV24 atB = b.awaitLink();
    await(() -> atA.pongsReceived() > 0 && atB.pongsReceived() > 0);

    nodes.advance(Duration.ofSeconds(6));
    assertThat(a.links.isAliveTo(b.speaker.fingerprint())).isFalse();

    // a PING of the other side is a frame like any other
    long before = atA.pingsReceived();
    b.links.tick();
    await(() -> atA.pingsReceived() > before);
    assertThat(a.links.isAliveTo(b.speaker.fingerprint())).isTrue();
  }

  @Test
  void aNodeIsPingedAlsoWhileItSendsFramesItself() {
    Node a = nodes.node();
    Node b = nodes.node();
    b.dial(a);
    LinkV24 atA = a.awaitLink();
    LinkV24 atB = b.awaitLink();
    await(() -> atA.pongsReceived() > 0 && atB.pongsReceived() > 0);
    nodes.advance(Duration.ofSeconds(2));
    long pings = atA.pingsReceived();
    b.links.tick();
    await(() -> atA.pingsReceived() > pings);

    // a has just heard from b, but no PONG for a while
    long before = atB.pingsReceived();
    a.links.tick();

    await(() -> atB.pingsReceived() > before);
  }

  @Test
  void bytesOfAFrameThatIsStillArrivingAreASignOfLife() throws Exception {
    Node a = nodes.node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      nodes.advance(Duration.ofSeconds(6));
      assertThat(a.links.nanoTime() - link.lastHeardNanos())
          .isGreaterThanOrEqualTo(NodeLinksV24.DEAD_AFTER_NANOS);

      byte[] frame = session.seal(FrameTypeV24.PING, new byte[0]);
      client.send(Arrays.copyOf(frame, frame.length - 1));

      await(() -> a.links.nanoTime() - link.lastHeardNanos() < NodeLinksV24.DEAD_AFTER_NANOS);
      assertThat(link.pingsReceived()).isZero();
    }
  }

  @Test
  void bytesReadWhileTheWorkersAreBusyAreASignOfLife() throws Exception {
    Settings24 settings = new Settings24();
    settings.clientWorkers = 1;
    Node a = nodes.node(settings);
    CountDownLatch release = new CountDownLatch(1);
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      await(() -> LinkTestNodes.idle(link));
      a.links.executeLightClient(
          () -> {
            try {
              release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          });
      nodes.advance(Duration.ofSeconds(6));

      client.send(session.seal(FrameTypeV24.PING, new byte[0]));

      await(() -> a.links.nanoTime() - link.lastHeardNanos() < NodeLinksV24.DEAD_AFTER_NANOS);
      // the only worker is still taken, so the frame has not been opened
      assertThat(link.pingsReceived()).isZero();
    } finally {
      release.countDown();
    }
  }

  @Test
  void aLightClientIsPingedOnlyAfterTwentyFiveSecondsOfSilence() throws Exception {
    nodes.freezeClock();
    Node a = nodes.node();
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      // the PING at the establishment
      assertThat(next(client, session)).isEqualTo(EstablishedV24.Kind.PING);

      nodes.advance(Duration.ofSeconds(24));
      a.links.tick();
      // were a PING queued, it would come before the answer to this one
      client.send(session.seal(FrameTypeV24.PING, new byte[0]));
      assertThat(next(client, session)).isEqualTo(EstablishedV24.Kind.PONG);

      nodes.advance(Duration.ofSeconds(26));
      a.links.tick();
      assertThat(next(client, session)).isEqualTo(EstablishedV24.Kind.PING);
      assertThat(link.isEstablished()).isTrue();
    }
  }

  @Test
  void pingsAreAnsweredTenAtOnceThenOneASecond() throws Exception {
    nodes.freezeClock();
    Settings24 limited = new Settings24();
    limited.pingBurst = LinksV24.Config.standard().pingBurst();
    Node a = nodes.node(limited);
    try (RawClient client = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(client, List.of());
      LinkV24 link = a.awaitLink();
      assertThat(next(client, session)).isEqualTo(EstablishedV24.Kind.PING);

      client.send(pings(session, 25));
      await(() -> link.pingsReceived() == 25);
      assertThat(link.pingsSkipped()).isEqualTo(15);
      for (long i = link.pingsSkipped(); i < 25; i++) {
        assertThat(next(client, session)).isEqualTo(EstablishedV24.Kind.PONG);
      }

      long skipped = link.pingsSkipped();
      nodes.advance(Duration.ofSeconds(3));
      client.send(pings(session, 5));
      await(() -> link.pingsReceived() == 30);
      assertThat(link.pingsSkipped() - skipped).isEqualTo(2);
      assertThat(link.isEstablished()).isTrue();
    }
  }

  private static byte[] pings(EstablishedV24 session, int count) throws GeneralSecurityException {
    ByteArrayOutputStream frames = new ByteArrayOutputStream();
    for (int i = 0; i < count; i++) {
      frames.writeBytes(session.seal(FrameTypeV24.PING, new byte[0]));
    }
    return frames.toByteArray();
  }

  private static EstablishedV24.Kind next(RawClient client, EstablishedV24 session)
      throws Exception {
    return session.receive(client.next(session::accepts, session.minimumLength())).kind();
  }
}
