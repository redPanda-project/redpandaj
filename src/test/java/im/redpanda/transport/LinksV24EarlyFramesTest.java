package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Traffic a dialer sends right behind its Finished, while the node still asks for its bundle. A
 * node knows no bundle at the first contact, so every handshake here passes NeedBundle.
 */
class LinksV24EarlyFramesTest {

  private static final byte UNKNOWN = (byte) 0xFE;
  private static final int LIMIT = 65536;

  /** Header and tag of a frame. */
  private static final int OVERHEAD = 5 + 16;

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  @Test
  void twoNodesConnectWithThePingOfTheDialerHeld() {
    Node a = nodes.node();
    Node b = nodes.node();

    Peer peer = a.dial(b);
    LinkV24 dialed = a.awaitDialed(peer);
    LinkV24 accepted = b.awaitLink();

    // the PING of the dialer and the one of the node, both answered
    await(() -> accepted.pingsReceived() == 1 && dialed.pongsReceived() == 1);
    await(() -> dialed.pingsReceived() == 1 && accepted.pongsReceived() == 1);
  }

  @Test
  void heldFramesGoBeforeThoseThatArriveBehindTheBundle() throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker())) {
      dialer.sendFlightWith(
          dialer.seal(FrameTypeV24.PING, 0),
          dialer.seal(UNKNOWN, 100),
          dialer.seal(FrameTypeV24.PONG, 0),
          dialer.seal(UNKNOWN, 30_000),
          dialer.seal(FrameTypeV24.PING, 0));
      byte[] bundle = dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);
      assertThat(link.state()).isEqualTo(LinkV24.State.HANDSHAKING);
      assertThat(link.pingsReceived()).isZero();

      // one write: the last three wait in the reader of the node while the held ones are opened
      dialer.send(
          bundle,
          dialer.seal(FrameTypeV24.PING, 0),
          dialer.seal(UNKNOWN, 20_000),
          dialer.seal(FrameTypeV24.PONG, 0));

      await(() -> link.pingsReceived() == 3 && link.pongsReceived() == 2);
      assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PING);
      // one PONG for the two held PINGs, one for the third
      for (int i = 0; i < 2; i++) {
        assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PONG);
      }
      // every frame before has used its counter, so this one opens
      dialer.send(dialer.seal(FrameTypeV24.PING, 0));
      assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PONG);
      assertThat(link.state()).isEqualTo(LinkV24.State.ESTABLISHED);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void exactlyTheRegistryValueIsHeld(boolean oneFrame) throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker())) {
      List<byte[]> early = new ArrayList<>();
      if (!oneFrame) {
        early.add(dialer.seal(FrameTypeV24.PING, 0));
      }
      int used = early.stream().mapToInt(frame -> frame.length).sum();
      early.add(dialer.seal(UNKNOWN, LIMIT - used - OVERHEAD));
      assertThat(early.stream().mapToInt(frame -> frame.length).sum()).isEqualTo(LIMIT);
      dialer.sendFlightWith(early.toArray(byte[][]::new));

      dialer.send(dialer.takeNeedBundle(), dialer.seal(FrameTypeV24.PING, 0));

      assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PING);
      for (int i = 0; i < (oneFrame ? 1 : 2); i++) {
        assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PONG);
      }
    }
  }

  /** Only the header of the frame that does not fit is ever sent. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void oneByteMoreClosesAtTheHeader(boolean oneFrame) throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker());
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      byte[] ping = oneFrame ? new byte[0] : dialer.seal(FrameTypeV24.PING, 0);
      byte[] header =
          ByteBuffer.allocate(5).put(UNKNOWN).putInt(LIMIT - ping.length - 5 + 1).array();
      dialer.sendFlightWith(ping, header);
      dialer.takeNeedBundle();

      assertThat(dialer.client.closedByNode()).isTrue();
      await(() -> node.links.links().isEmpty());
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: EARLY_FRAMES_TOO_LONG"));
    }
  }

  @Test
  void nothingIsProcessedIfTheVerifyOfTheDialerIsWrong() throws Exception {
    Node node = nodes.node();
    TestSpeakers.Node identity = nodes.speakers.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.signingAnotherMessage(identity));
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      dialer.sendFlightWith(dialer.seal(FrameTypeV24.PING, 0), dialer.seal(UNKNOWN, 500));
      byte[] bundle = dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);

      dialer.send(bundle);

      // not one frame comes back: no PING of an established link and no PONG
      assertThat(dialer.client.socket.getInputStream().read()).isEqualTo(-1);
      await(() -> node.links.links().isEmpty());
      assertThat(link.pingsReceived()).isZero();
      assertThat(link.peerFingerprint()).isEmpty();
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: SIGNATURE_INVALID"));
    }
  }

  @Test
  void aChangedHeldFrameClosesAfterTheDialerIsAuthenticated() throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker());
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      byte[] first = dialer.seal(FrameTypeV24.PING, 0);
      byte[] changed = dialer.seal(UNKNOWN, 500);
      changed[changed.length - 1] ^= 1;
      dialer.sendFlightWith(first, changed, dialer.seal(FrameTypeV24.PING, 0));
      byte[] bundle = dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);

      dialer.send(bundle);

      assertThat(dialer.client.closedByNode()).isTrue();
      await(() -> node.links.links().isEmpty());
      assertThat(link.peerFingerprint()).isPresent();
      assertThat(link.pingsReceived()).isOne();
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: RECORD_FAILED"));
    }
  }

  @Test
  void allHeldPingsGetOnePong() throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker())) {
      byte[][] pings = new byte[3000][];
      for (int i = 0; i < pings.length; i++) {
        pings[i] = dialer.seal(FrameTypeV24.PING, 0);
      }
      dialer.sendFlightWith(pings);
      byte[] bundle = dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);

      dialer.send(bundle);

      assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PING);
      assertThat(dialer.next().kind()).isEqualTo(EstablishedV24.Kind.PONG);
      assertThat(link.pingsReceived()).isEqualTo(pings.length);
      dialer.client.socket.setSoTimeout(500);
      assertThatThrownBy(() -> dialer.client.socket.getInputStream().read())
          .isInstanceOf(SocketTimeoutException.class);
    }
  }

  /**
   * Held PONGs, of 21 bytes each: 391 of them are the first 8 KiB. The node reads its clock for
   * each, on the thread that takes it.
   */
  @Test
  void heldFramesAreTakenInPortionsAndTheRestOnTheOwnWorkers() throws Exception {
    HeldPongs held = new HeldPongs();
    try (HandDialer dialer = held.dialer) {
      // a task of another link, queued while the second portion is taken
      held.at(
          400,
          () ->
              held.node.links.execute(
                  true, () -> held.seenByAnotherTask.add(held.link.pongsReceived())));

      held.dialer.send(held.bundle);

      await(() -> held.link.pongsReceived() == HeldPongs.COUNT);
      assertThat(held.seenByAnotherTask).containsExactly(2 * 391L);
      assertThat(held.threads.get(390L)).startsWith("link24-worker-");
      assertThat(held.threads.get(391L)).startsWith("link24-own-");
      assertThat(held.threads.get(HeldPongs.COUNT - 1L)).startsWith("link24-own-");
    }
  }

  /** The brake on the sender: what it sends meanwhile stays in the socket. */
  @Test
  void theSocketIsNotReadWhileFramesAreHeld() throws Exception {
    HeldPongs held = new HeldPongs();
    try (HandDialer dialer = held.dialer) {
      SelectionKey key = LinkTestNodes.keyOf(held.link);
      AtomicInteger duringTheSecondPortion = new AtomicInteger(-1);
      held.at(400, () -> duringTheSecondPortion.set(key.interestOps() & SelectionKey.OP_READ));

      held.dialer.send(held.bundle);

      await(() -> held.link.pongsReceived() == HeldPongs.COUNT);
      assertThat(duringTheSecondPortion).hasValue(0);
      await(() -> (key.interestOps() & SelectionKey.OP_READ) != 0);
    }
  }

  /** Within a portion, and between two while the task for the rest is queued. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void closingDropsTheHeldFramesThatAreLeft(boolean withinAPortion) throws Exception {
    HeldPongs held = new HeldPongs();
    try (HandDialer dialer = held.dialer) {
      Runnable close = () -> held.link.close("test");
      held.at(400, withinAPortion ? close : () -> held.node.links.execute(true, close));

      held.dialer.send(held.bundle);

      await(() -> held.node.links.links().isEmpty());
      Object session = field(held.link, "established");
      await(() -> TestEnvironments.heldCapacity(session) == 0);
      assertThat(held.link.pongsReceived()).isEqualTo(withinAPortion ? 401 : 2 * 391);
    }
  }

  @Test
  void aNodeLinkThatClosesWithCommandsHeldBackComesToRest() throws Exception {
    Node node = nodes.node();
    AtomicInteger run = new AtomicInteger();
    node.links
        .commands()
        .register(
            CommandV24.KADEMLIA_GET,
            null,
            request -> {
              run.incrementAndGet();
              node.links.links().get(0).close("test");
            });
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker())) {
      byte type = CommandV24.KADEMLIA_GET.type();
      dialer.sendFlightWith(dialer.seal(type, 20), dialer.seal(type, 20), dialer.seal(type, 20));
      byte[] bundle = dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);

      dialer.send(bundle);

      await(() -> link.state() == LinkV24.State.CLOSED);
      await(() -> LinkTestNodes.idle(link));
      assertThat(run).hasValue(1);
      assertThat(LinkTestNodes.heldCommands(link)).isEmpty();
    }
  }

  /** A link that has been sent held frames and waits for the bundle. */
  private final class HeldPongs {
    static final int COUNT = 3000;

    final Node node;
    final HandDialer dialer;
    final byte[] bundle;
    final LinkV24 link;
    final Map<Long, String> threads = new ConcurrentHashMap<>();
    final List<Long> seenByAnotherTask = new CopyOnWriteArrayList<>();
    private final Map<Long, Runnable> actions = new ConcurrentHashMap<>();
    private volatile LinkV24 watched;

    HeldPongs() throws Exception {
      Settings24 settings = new Settings24();
      settings.ownWorkers = 1;
      settings.onClock = this::onClock;
      node = nodes.node(settings);
      dialer = new HandDialer(node, nodes.speakers.node().speaker());
      byte[][] pongs = new byte[COUNT][];
      for (int i = 0; i < COUNT; i++) {
        pongs[i] = dialer.seal(FrameTypeV24.PONG, 0);
      }
      dialer.sendFlightWith(pongs);
      bundle = dialer.takeNeedBundle();
      link = node.links.links().get(0);
      watched = link;
    }

    /** Runs once, while the frame behind this many PONGs is taken. */
    void at(long pongs, Runnable action) {
      actions.put(pongs, action);
    }

    private void onClock() {
      String thread = Thread.currentThread().getName();
      if (watched == null || !thread.startsWith("link24-")) {
        return;
      }
      long pongs = watched.pongsReceived();
      threads.put(pongs, thread);
      Runnable action = actions.remove(pongs);
      if (action != null) {
        action.run();
      }
    }
  }

  private static Object field(Object owner, String name) throws ReflectiveOperationException {
    var field = owner.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(owner);
  }

  @Test
  void theDeadlineEndsTheWaitForTheBundle() throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker());
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      dialer.sendFlightWith(dialer.seal(FrameTypeV24.PING, 0), dialer.seal(UNKNOWN, 30_000));
      dialer.takeNeedBundle();
      LinkV24 link = node.links.links().get(0);
      Object handshake = field(link, "handshake");
      await(() -> TestEnvironments.heldCapacity(handshake) >= 30_000);
      assertThat(node.halfOpen()).isOne();

      nodes.advance(Duration.ofSeconds(11));
      node.links.tick();

      assertThat(dialer.client.closedByNode()).isTrue();
      await(() -> node.links.links().isEmpty());
      assertThat(node.halfOpen()).isZero();
      await(() -> TestEnvironments.heldCapacity(handshake) == 0);
      assertThat(log.messages).anyMatch(line -> line.contains("not finished in time"));
    }
  }

  /** The limits of a held frame are judged at its header, like those of any other. */
  @ParameterizedTest
  @CsvSource({"5, FRAME_TOO_SHORT", "61440, FRAME_TOO_LONG"})
  void aHeldFrameKeepsToTheLimitsOfItsType(int length, String reason) throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker());
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      dialer.sendFlightWith(ByteBuffer.allocate(5).put(FrameTypeV24.PING).putInt(length).array());
      dialer.takeNeedBundle();

      assertThat(dialer.client.closedByNode()).isTrue();
      await(() -> node.links.links().isEmpty());
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: " + reason));
    }
  }

  /** Before the node asks for the bundle there is nothing to hold traffic for. */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  void trafficBeforeTheFinishedOfTheDialerCloses(int framesOfTheFlight) throws Exception {
    Node node = nodes.node();
    try (HandDialer dialer = new HandDialer(node, nodes.speakers.node().speaker());
        Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      for (byte[] frame : dialer.flight.subList(0, framesOfTheFlight)) {
        dialer.send(frame);
      }

      dialer.send(dialer.seal(FrameTypeV24.PING, 0));

      assertThat(dialer.client.closedByNode()).isTrue();
      await(() -> node.links.links().isEmpty());
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: UNEXPECTED_TYPE"));
    }
  }

  @Test
  void aNeedBundleDoesNotEstablishADialedLink() throws Exception {
    Node a = nodes.node();
    IdentitySpeaker speaker = nodes.speakers.node().speaker();
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        Logged log = new Logged(Level.INFO, LinkV24.class)) {
      Peer peer = new Peer("127.0.0.1", server.getLocalPort());
      a.context.getPeerList().add(peer);
      a.redial(peer);
      try (RawClient client = new RawClient(server.accept())) {
        HandshakeV24 handshake = HandshakeV24.acceptor(environment(), speaker);
        while (handshake.established().isEmpty()) {
          for (byte[] frame :
              handshake.receive(client.next(handshake::accepts, handshake::minimumLength))) {
            client.send(frame);
          }
        }
        // the dialer has answered the NeedBundle, and its PING came before the answer
        EstablishedV24 session = handshake.established().orElseThrow();
        LinkV24 link = peer.linkV24;
        assertThat(session.receive(session.nextEarly().orElseThrow()).kind())
            .isEqualTo(EstablishedV24.Kind.PING);

        nodes.advance(Duration.ofSeconds(2));
        a.links.tick();
        client.socket.setSoTimeout(500);
        assertThatThrownBy(() -> client.socket.getInputStream().read())
            .isInstanceOf(SocketTimeoutException.class);
        client.socket.setSoTimeout(20_000);
        assertThat(link.state()).isEqualTo(LinkV24.State.HANDSHAKING);
        assertThat(peer.isConnecting).isTrue();
        assertThat(peer.retries).isOne();
        assertThat(log.messages).isEmpty();

        client.send(session.seal(FrameTypeV24.PONG, new byte[0]));

        await(link::isEstablished);
        await(() -> !peer.isConnecting);
        assertThat(peer.retries).isZero();
      }
    }
  }

  /** The node knows a newer bundle of the dialled one than the ref it is shown. */
  @Test
  void aRefWithALowerSeqEndsTheDial() throws Exception {
    Renewal renewal = renewal();
    Settings24 behind = new Settings24();
    behind.identity = renewal.old();
    Settings24 knowing = new Settings24();
    knowing.bundles = nodes.speakers.verifier();
    knowing.bundles.verify(renewal.renewed().bundle().signedBundle());
    Node b = nodes.node(behind);
    Node a = nodes.node(knowing);

    try (Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = a.dial(b);
      await(() -> !peer.isConnecting && a.links.links().isEmpty() && b.links.links().isEmpty());
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: REF_OUTDATED"));
      assertThat(peer.retries).isOne();
    }
  }

  /** The dialer names its newer bundle and delivers the older one; its PING is held. */
  @Test
  void aDeliveredBundleWithALowerSeqIsRefused() {
    Renewal renewal = renewal();
    Settings24 delivering = new Settings24();
    delivering.identity = nodes.speakers.deliveringAnotherBundle(renewal.renewed(), renewal.old());
    Node a = nodes.node(delivering);
    Node b = nodes.node();

    try (Logged log = new Logged(Level.DEBUG, LinkV24.class)) {
      Peer peer = a.dial(b);
      await(() -> !peer.isConnecting && a.links.links().isEmpty() && b.links.links().isEmpty());
      assertThat(log.messages).anyMatch(line -> line.endsWith("closed: BUNDLE_MISMATCH"));
      assertThat(log.messages).noneMatch(line -> line.contains("established"));
    }
  }

  private record Renewal(IdentitySpeaker old, IdentitySpeaker renewed) {}

  private Renewal renewal() {
    TestSpeakers.Node node = nodes.speakers.node();
    IdentitySpeaker old = node.speaker();
    nodes.speakers.now += 20 * 24 * 60 * 60;
    node.renew();
    assertThat(node.speaker().seq()).isGreaterThan(old.seq());
    return new Renewal(old, node.speaker());
  }

  private HandshakeV24.Environment environment() {
    BundleVerifier bundles = nodes.speakers.verifier();
    return TestEnvironments.environment(bundles, () -> new byte[32], () -> {}, LinkTestNodes.L_H1);
  }

  /** A node that dials by hand: its handshake is done, its flight is not sent yet. */
  private final class HandDialer implements AutoCloseable {
    final RawClient client;
    final List<byte[]> flight;
    private final EstablishedV24 session;

    HandDialer(Node node, IdentitySpeaker speaker) throws IOException, GeneralSecurityException {
      client = new RawClient(node.port);
      HandshakeV24 handshake = HandshakeV24.dialer(environment(), speaker, 59558);
      for (byte[] frame : handshake.start()) {
        client.send(frame);
      }
      List<byte[]> send = List.of();
      while (handshake.established().isEmpty()) {
        send = handshake.receive(client.next(handshake::accepts, handshake::minimumLength));
        if (handshake.established().isEmpty()) {
          for (byte[] frame : send) {
            client.send(frame);
          }
        }
      }
      flight = send;
      assertThat(flight).hasSize(3);
      session = handshake.established().orElseThrow();
    }

    /** A traffic frame with a body of this many bytes. */
    byte[] seal(byte type, int length) throws GeneralSecurityException {
      return session.seal(type, new byte[length]);
    }

    void send(byte[]... frames) throws IOException {
      ByteArrayOutputStream all = new ByteArrayOutputStream();
      for (byte[] frame : frames) {
        all.writeBytes(frame);
      }
      client.send(all.toByteArray());
    }

    /** The flight and what follows it, in one write. */
    void sendFlightWith(byte[]... early) throws IOException {
      List<byte[]> all = new ArrayList<>(flight);
      all.addAll(List.of(early));
      send(all.toArray(byte[][]::new));
    }

    /** Reads the NeedBundle of the node and returns the answer to it, unsent. */
    byte[] takeNeedBundle() throws IOException, GeneralSecurityException {
      EstablishedV24.Received received = next();
      assertThat(received.kind()).isEqualTo(EstablishedV24.Kind.NEED_BUNDLE);
      return received.reply().get(0);
    }

    EstablishedV24.Received next() throws IOException, GeneralSecurityException {
      return session.receive(client.next(session::accepts, session.minimumLength()));
    }

    @Override
    public void close() throws IOException {
      client.close();
    }
  }
}
