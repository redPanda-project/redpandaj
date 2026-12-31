package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.SuiteId;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** What a node spends on connections it does not know yet. */
class LinksV24LimitsTest {

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final int maxInbound = Settings.MAX_INBOUND_CONNECTIONS_V24;

  @AfterEach
  void tearDown() {
    Settings.MAX_INBOUND_CONNECTIONS_V24 = maxInbound;
    nodes.close();
  }

  /** Room for {@code burst} connections of one source; none comes back during a test. */
  private static SourceRateLimiter burstOf(int burst) {
    return new SourceRateLimiter(burst, 0.001, 16, System::nanoTime);
  }

  /** The first message of a light client with one of these suites. */
  private List<byte[]> hello(SuiteId suite) throws GeneralSecurityException {
    try {
      return HandshakeV24.lightClient(
              TestEnvironments.environment(
                  nodes.speakers.verifier(), () -> new byte[32], () -> {}, suite))
          .start();
    } catch (HandshakeRejectedV24 e) {
      throw new IllegalStateException(e);
    }
  }

  private static boolean isClosed(RawClient client) throws IOException {
    client.socket.setSoTimeout(5_000);
    return client.closedByNode();
  }

  @Test
  void aSourceOverItsRateCostsNoKeyAgreementAndPushesNobodyOut() throws Exception {
    AtomicInteger operations = new AtomicInteger();
    Settings24 settings = new Settings24();
    settings.limiter = burstOf(1);
    settings.onKem = operations::incrementAndGet;
    Node a = nodes.node(settings);

    try (RawClient first = new RawClient(a.port, 0, "127.0.0.2")) {
      nodes.lightClient(first, List.of());
      LinkV24 link = a.awaitLink();
      int before = operations.get();
      // full for whoever comes now
      Settings.MAX_INBOUND_CONNECTIONS_V24 = 1;

      for (int i = 0; i < 3; i++) {
        try (RawClient refused = new RawClient(a.port, 0, "127.0.0.2")) {
          assertThat(isClosed(refused)).isTrue();
        }
      }

      assertThat(operations).hasValue(before);
      assertThat(link.isEstablished()).isTrue();
    }
  }

  @Test
  void aHandshakeThatGaveWayCostsNoKeyAgreement() throws Exception {
    AtomicInteger operations = new AtomicInteger();
    Settings24 settings = new Settings24();
    settings.onKem = operations::incrementAndGet;
    Node a = nodes.node(settings);
    List<byte[]> hello = hello(LinkTestNodes.L_H1);

    try (RawClient oldest = new RawClient(a.port)) {
      await(() -> a.halfOpen() == 1);
      RawClient[] others = new RawClient[ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4];
      for (int i = 0; i < others.length; i++) {
        others[i] = new RawClient(a.port);
      }
      assertThat(isClosed(oldest)).isTrue();
      try {
        for (byte[] frame : hello) {
          oldest.send(frame);
        }
      } catch (IOException e) {
        // closed already
      }
      for (RawClient other : others) {
        other.close();
      }
    }

    await(() -> a.links.links().isEmpty());
    assertThat(operations).hasValue(0);
  }

  @Test
  void aHandshakeThatFailsOnAMessageCostsTheSourceASecondToken() throws Exception {
    Settings24 settings = new Settings24();
    settings.limiter = burstOf(3);
    Node a = nodes.node(settings);

    try (RawClient wrong = new RawClient(a.port)) {
      wrong.send(new byte[] {0x7f, 0, 0, 0, 0});
      assertThat(isClosed(wrong)).isTrue();
    }
    try (RawClient second = new RawClient(a.port)) {
      await(() -> a.halfOpen() == 1);
      try (RawClient third = new RawClient(a.port)) {
        assertThat(isClosed(third)).isTrue();
      }
    }
  }

  @Test
  void aHandshakeWithoutACommonSuiteCostsOneTokenOnly() throws Exception {
    Settings24 settings = new Settings24();
    settings.limiter = burstOf(2);
    Node a = nodes.node(settings);

    try (RawClient other = new RawClient(a.port)) {
      for (byte[] frame : hello(LinkTestNodes.L_H2)) {
        other.send(frame);
      }
      // the node answers with its Alert and leaves closing to the other side
      other.next(type -> type == FrameTypeV24.ALERT, 0);
    }

    try (RawClient second = new RawClient(a.port)) {
      nodes.lightClient(second, List.of());
      assertThat(a.awaitLink().isEstablished()).isTrue();
    }
  }

  @Test
  void anEstablishedLinkIsServedWhileStrangersKeepTheirWorkersBusy() throws Exception {
    AtomicBoolean busy = new AtomicBoolean();
    CountDownLatch reached = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Settings24 settings = new Settings24();
    settings.workers = 1;
    settings.onKem =
        () -> {
          if (busy.compareAndSet(true, false)) {
            reached.countDown();
            try {
              release.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              throw new IllegalStateException(e);
            }
          }
        };
    Node a = nodes.node(settings);

    try (RawClient established = new RawClient(a.port);
        RawClient stranger = new RawClient(a.port)) {
      EstablishedV24 session = nodes.lightClient(established, List.of());
      // the node sends its first PING once it has established the link
      session.receive(established.next(session::accepts, session.minimumLength()));
      busy.set(true);
      for (byte[] frame : hello(LinkTestNodes.L_H1)) {
        stranger.send(frame);
      }
      assertThat(reached.await(20, TimeUnit.SECONDS)).isTrue();

      established.send(session.seal(FrameTypeV24.PING, new byte[0]));
      // well before the gate gives up by itself
      established.socket.setSoTimeout(5_000);

      assertThat(
              session.receive(established.next(session::accepts, session.minimumLength())).kind())
          .isEqualTo(EstablishedV24.Kind.PONG);
    } finally {
      release.countDown();
    }
  }

  @Test
  void aFailureOnAnEstablishedLinkIsNotCharged() throws Exception {
    Settings24 settings = new Settings24();
    settings.limiter = burstOf(2);
    Node a = nodes.node(settings);

    try (RawClient established = new RawClient(a.port)) {
      nodes.lightClient(established, List.of());
      a.awaitLink();
      established.send(new byte[] {0x7f, 0, 0, 0, 0});
      assertThat(isClosed(established)).isTrue();
    }

    try (RawClient second = new RawClient(a.port)) {
      nodes.lightClient(second, List.of());
      assertThat(a.awaitLink().isEstablished()).isTrue();
    }
  }

  @Test
  void aDialledLinkThatFailsOnAMessageIsChargedToNobody() throws Exception {
    Node a = nodes.node();
    try (Logged log = new Logged(Level.DEBUG, LinkV24.class);
        ServerSocket listening = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      Peer peer = new Peer("127.0.0.1", listening.getLocalPort());
      a.context.getPeerList().add(peer);
      a.redial(peer);
      try (RawClient acceptor = new RawClient(listening.accept())) {
        acceptor.send(new byte[] {0x7f, 0, 0, 0, 0});
        assertThat(isClosed(acceptor)).isTrue();
      }

      // closed for what was wrong with the message, not for an error while dealing with it
      await(() -> log.messages.stream().anyMatch(message -> message.contains(" closed: ")));
      assertThat(log.messages).filteredOn(message -> message.contains(" closed: ")).hasSize(1);
      assertThat(log.messages).anyMatch(message -> message.endsWith("closed: UNEXPECTED_TYPE"));
    }
  }
}
