package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.RawClient;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.SelectionKey;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** How the rest of the node sees its protocol-24 links. */
class LinksV24NodeTest {

  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<AutoCloseable> open = new ArrayList<>();
  private final int maxConnections = Settings.MAX_CONNECTIONS;

  @AfterEach
  void tearDown() throws Exception {
    Settings.MAX_CONNECTIONS = maxConnections;
    for (AutoCloseable one : open) {
      one.close();
    }
    nodes.close();
  }

  /** A light client of the node, established on both sides. */
  private RawClient lightClient(Node node) throws IOException, GeneralSecurityException {
    RawClient client = new RawClient(node.port);
    open.add(client);
    EstablishedV24 session = nodes.lightClient(client, List.of());
    // the node sends its first PING once it has established the link
    session.receive(client.next(session::accepts, session.minimumLength()));
    return client;
  }

  /**
   * A connection from {@code address}, handed to the links of the node.
   *
   * @param budgetFull whether the node has no socket left for it
   */
  private RawClient connectFrom(Node node, String address, boolean budgetFull) throws IOException {
    return connectFrom(node, InetAddress.getByName(address), budgetFull);
  }

  private RawClient connectFrom(Node node, InetAddress address, boolean budgetFull)
      throws IOException {
    try (ServerSocketChannel listening = ServerSocketChannel.open()) {
      listening.bind(new InetSocketAddress("127.0.0.1", 0));
      RawClient client = new RawClient(listening.socket().getLocalPort());
      open.add(client);
      SocketChannel channel = listening.accept();
      open.add(channel);
      assertThat(node.links.accept(channel, address, budgetFull)).isTrue();
      return client;
    }
  }

  /** A light client from {@code address}, established on both sides. */
  private RawClient lightClientFrom(Node node, String address, boolean budgetFull)
      throws IOException, GeneralSecurityException {
    RawClient client = connectFrom(node, address, budgetFull);
    EstablishedV24 session = nodes.lightClient(client, List.of());
    session.receive(client.next(session::accepts, session.minimumLength()));
    return client;
  }

  /** A node with {@code speaker} from {@code address}, established on both sides. */
  private RawClient nodeFrom(Node node, String address, IdentitySpeaker speaker, boolean budgetFull)
      throws IOException, GeneralSecurityException {
    RawClient client = connectFrom(node, address, budgetFull);
    HandshakeV24 handshake =
        HandshakeV24.dialer(
            TestEnvironments.environment(
                nodes.speakers.verifier(), () -> new byte[32], () -> {}, LinkTestNodes.L_H1),
            speaker,
            0);
    for (byte[] frame : handshake.start()) {
      client.send(frame);
    }
    while (handshake.established().isEmpty()) {
      for (byte[] frame :
          handshake.receive(client.next(handshake::accepts, handshake::minimumLength))) {
        client.send(frame);
      }
    }
    EstablishedV24 session = handshake.established().orElseThrow();
    EstablishedV24.Received received;
    do {
      received = session.receive(client.next(session::accepts, session.minimumLength()));
      for (byte[] frame : received.reply()) {
        client.send(frame);
      }
    } while (received.kind() != EstablishedV24.Kind.PING);
    return client;
  }

  /** An identity of its own: a second link with the same one would replace the first. */
  private IdentitySpeaker identity() {
    return nodes.speakers.node().speaker();
  }

  /** Whether the node has not closed the connection; drops what it has sent. */
  private static boolean isOpen(RawClient client) throws IOException {
    client.socket.setSoTimeout(100);
    boolean closed = client.closedByNode();
    client.socket.setSoTimeout(20_000);
    return !closed;
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void oneAddressCannotPushOutTheSingleLinksOfOtherAddresses(boolean asNode) throws Exception {
    assertThatOnlyTheManyGiveWay(asNode, i -> "198.51.100.1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void oneIpv6Slash48CannotPushOutTheSingleLinksOfOtherAddresses(boolean asNode) throws Exception {
    // every link from a /64 of its own
    assertThatOnlyTheManyGiveWay(asNode, i -> "2001:db8:7:" + (i + 1) + "::1");
  }

  /**
   * Four single links, then six from the addresses {@code manyFrom} gives, the last four of them
   * with no socket left: only those six give way to each other.
   */
  private void assertThatOnlyTheManyGiveWay(boolean asNode, IntFunction<String> manyFrom)
      throws Exception {
    Node a = nodes.node();
    List<RawClient> others =
        List.of(
            lightClientFrom(a, "192.0.2.1", false),
            nodeFrom(a, "192.0.2.2", identity(), false),
            lightClientFrom(a, "192.0.2.3", false),
            nodeFrom(a, "2001:db8:0:9::1", identity(), false));

    List<RawClient> many = new ArrayList<>();
    for (int i = 0; i < 6; i++) {
      boolean budgetFull = i >= 2;
      many.add(
          asNode
              ? nodeFrom(a, manyFrom.apply(i), identity(), budgetFull)
              : lightClientFrom(a, manyFrom.apply(i), budgetFull));
    }

    for (RawClient client : others) {
      assertThat(isOpen(client)).isTrue();
    }
    for (int i = 0; i < 4; i++) {
      assertThat(many.get(i).closedByNode()).isTrue();
    }
    assertThat(isOpen(many.get(4))).isTrue();
    assertThat(isOpen(many.get(5))).isTrue();
    assertThat(a.established()).hasSize(6);
  }

  @Test
  void theAddressesOfOneIpv6PrefixCountAsOne() throws Exception {
    Node a = nodes.node();
    RawClient single = lightClientFrom(a, "2001:db8:0:2::1", false);
    RawClient first = lightClientFrom(a, "2001:db8:0:1::1", false);
    RawClient second = lightClientFrom(a, "2001:db8:0:1::2", false);

    lightClientFrom(a, "192.0.2.1", true);

    assertThat(first.closedByNode()).isTrue();
    assertThat(isOpen(single)).isTrue();
    assertThat(isOpen(second)).isTrue();
  }

  @Test
  void theSlash48CountsBeforeTheSource() throws Exception {
    Node a = nodes.node();
    RawClient first = lightClientFrom(a, "192.0.2.1", false);
    RawClient second = lightClientFrom(a, "192.0.2.1", false);
    List<RawClient> many = new ArrayList<>();
    for (int i = 1; i <= 4; i++) {
      many.add(lightClientFrom(a, "2001:db8:7:" + i + "::1", false));
    }

    lightClientFrom(a, "198.51.100.9", true);

    assertThat(many.get(0).closedByNode()).isTrue();
    assertThat(isOpen(first)).isTrue();
    assertThat(isOpen(second)).isTrue();
  }

  @Test
  void theSourceCountsBeforeTheLightClient() throws Exception {
    Node a = nodes.node();
    RawClient light = lightClientFrom(a, "2001:db8:7:1::1", false);
    RawClient node1 = nodeFrom(a, "2001:db8:7:2::1", identity(), false);
    RawClient node2 = nodeFrom(a, "2001:db8:7:2::2", identity(), false);

    lightClientFrom(a, "198.51.100.9", true);

    assertThat(node1.closedByNode()).isTrue();
    assertThat(isOpen(light)).isTrue();
    assertThat(isOpen(node2)).isTrue();
  }

  @Test
  void aDialledLinkIsNotClosedForANewConnection() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    a.dial(b);
    LinkV24 dialed = a.awaitLink();

    lightClientFrom(a, "192.0.2.1", true);

    assertThat(dialed.isEstablished()).isTrue();
    assertThat(a.established()).hasSize(2);
  }

  private static InetAddress source(int n) throws IOException {
    return InetAddress.getByAddress(new byte[] {10, 0, (byte) (n >> 8), (byte) n});
  }

  private List<RawClient> silentFrom(Node node, int first, int count) throws IOException {
    List<RawClient> clients = new ArrayList<>();
    for (int i = first; i < first + count; i++) {
      clients.add(connectFrom(node, source(i), false));
    }
    return clients;
  }

  @Test
  void anEstablishedLinkGivesWayWhileFewHandshakesAreHalfOpen() throws Exception {
    Node a = nodes.node();
    RawClient established = lightClientFrom(a, "192.0.2.1", false);
    List<RawClient> halfOpen =
        silentFrom(a, 1, ConnectionHandler.INBOUND_HALF_OPEN_BEFORE_ESTABLISHED - 1);

    connectFrom(a, "192.0.2.3", true);

    assertThat(established.closedByNode()).isTrue();
    assertThat(isOpen(halfOpen.get(0))).isTrue();
    assertThat(a.halfOpen()).isEqualTo(ConnectionHandler.INBOUND_HALF_OPEN_BEFORE_ESTABLISHED);
  }

  @Test
  void aHalfOpenHandshakeGivesWayOnceThereAreManyOfThem() throws Exception {
    Node a = nodes.node();
    RawClient established = lightClientFrom(a, "192.0.2.1", false);
    List<RawClient> halfOpen =
        silentFrom(a, 1, ConnectionHandler.INBOUND_HALF_OPEN_BEFORE_ESTABLISHED);

    connectFrom(a, "192.0.2.3", true);

    assertThat(halfOpen.get(0).closedByNode()).isTrue();
    assertThat(isOpen(established)).isTrue();
  }

  /** A light client over an accepted connection completes its handshake. */
  private void finishHandshake(RawClient client) throws IOException, GeneralSecurityException {
    EstablishedV24 session = nodes.lightClient(client, List.of());
    session.receive(client.next(session::accepts, session.minimumLength()));
  }

  /** {@code count} established light clients, each from an address of its own. */
  private List<RawClient> singles(Node node, int count)
      throws IOException, GeneralSecurityException {
    List<RawClient> clients = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      clients.add(lightClientFrom(node, "192.0.2." + (i + 1), false));
    }
    return clients;
  }

  @Test
  void twoHandshakesOfOneAddressBothFinishWithAFullBudget() throws Exception {
    Node a = nodes.node();
    singles(a, 2);

    RawClient first = connectFrom(a, "192.0.2.9", true);
    RawClient second = connectFrom(a, "192.0.2.9", true);
    finishHandshake(first);
    finishHandshake(second);

    assertThat(isOpen(first)).isTrue();
    assertThat(isOpen(second)).isTrue();
    assertThat(a.established()).hasSize(2);
  }

  @Test
  void theFifthConnectionOfAnAddressTakesThePlaceOfItsFirst() throws Exception {
    Node a = nodes.node();
    List<RawClient> others = singles(a, 6);
    List<RawClient> own = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      own.add(connectFrom(a, "192.0.2.9", true));
    }
    // the first four close established links
    assertThat(a.established()).hasSize(2);

    own.add(connectFrom(a, "192.0.2.9", true));

    assertThat(own.get(0).closedByNode()).isTrue();
    assertThat(isOpen(own.get(1))).isTrue();
    assertThat(isOpen(own.get(4))).isTrue();
    assertThat(isOpen(others.get(4))).isTrue();
    assertThat(isOpen(others.get(5))).isTrue();
    assertThat(a.halfOpen()).isEqualTo(4);
  }

  @Test
  void theNinthConnectionOfOneSlash48ClosesOneOfItsSubnetWithTheMost() throws Exception {
    Node a = nodes.node();
    singles(a, 10);
    RawClient single = connectFrom(a, "2001:db8:7:1::1", true);
    List<RawClient> largest = new ArrayList<>();
    for (int i = 1; i <= 3; i++) {
      largest.add(connectFrom(a, "2001:db8:7:2::" + i, true));
    }
    for (int i = 3; i <= 6; i++) {
      connectFrom(a, "2001:db8:7:" + i + "::1", true);
    }
    // the first eight close established links
    assertThat(a.established()).hasSize(2);

    RawClient ninth = connectFrom(a, "2001:db8:7:9::1", true);

    assertThat(largest.get(0).closedByNode()).isTrue();
    assertThat(isOpen(largest.get(1))).isTrue();
    assertThat(isOpen(single)).isTrue();
    assertThat(isOpen(ninth)).isTrue();
    assertThat(a.established()).hasSize(2);
    assertThat(a.halfOpen()).isEqualTo(8);
  }

  @Test
  void anEstablishedLinkGivesWayIfTheChosenHandshakeHasJustFinished() throws Exception {
    Settings24 settings = new Settings24();
    // established links keep their slot, as at the moment their handshake finishes
    AtomicBoolean keepSlots = new AtomicBoolean(true);
    settings.keepSlot =
        handle -> keepSlots.get() && handle instanceof LinkV24 link && link.isEstablished();
    Node a = nodes.node(settings);
    for (int i = 0; i < 4; i++) {
      lightClientFrom(a, "192.0.2.1", false);
    }
    assertThat(a.halfOpen()).isEqualTo(4);

    connectFrom(a, "192.0.2.1", true);

    await(() -> a.established().size() == 3);
    keepSlots.set(false);
  }

  @Test
  void withoutAnEstablishedLinkAHalfOpenHandshakeGivesWay() throws Exception {
    Node a = nodes.node();
    List<RawClient> halfOpen = silentFrom(a, 1, 3);

    connectFrom(a, "192.0.2.3", true);

    assertThat(halfOpen.get(0).closedByNode()).isTrue();
    assertThat(a.halfOpen()).isEqualTo(3);
  }

  @Test
  void forAFullBudgetTheLargestGroupGivesWayNotTheOldest() throws Exception {
    Node a = nodes.node();
    List<RawClient> single =
        silentFrom(a, 1, ConnectionHandler.INBOUND_HALF_OPEN_BEFORE_ESTABLISHED);
    RawClient first = connectFrom(a, "192.0.2.2", false);
    RawClient second = connectFrom(a, "192.0.2.2", false);

    connectFrom(a, "192.0.2.3", true);

    assertThat(first.closedByNode()).isTrue();
    assertThat(isOpen(second)).isTrue();
    assertThat(isOpen(single.get(0))).isTrue();
  }

  @Test
  void aConnectionThatHasDisplacedAHandshakeDisplacesNoEstablishedLink() throws Exception {
    Node a = nodes.node();
    RawClient established = lightClientFrom(a, "192.0.2.1", false);
    List<RawClient> halfOpen = new ArrayList<>();
    for (int i = 0; i < ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV4; i++) {
      halfOpen.add(connectFrom(a, "192.0.2.2", false));
    }

    connectFrom(a, "192.0.2.2", true);

    assertThat(halfOpen.get(0).closedByNode()).isTrue();
    assertThat(isOpen(established)).isTrue();
  }

  @Test
  void theHandshakeThatIsOneTooManyInTotalTakesThePlaceOfTheOldest() throws Exception {
    Node a = nodes.node();
    List<RawClient> halfOpen = silentFrom(a, 1, ConnectionHandler.INBOUND_HALF_OPEN_V24_TOTAL + 1);

    assertThat(halfOpen.get(0).closedByNode()).isTrue();
    assertThat(a.halfOpen()).isEqualTo(ConnectionHandler.INBOUND_HALF_OPEN_V24_TOTAL);
  }

  @Test
  void silentConnectionsFromManyAddressesDoNotPushOutTheLinksOfOneAddress() throws Exception {
    Node a = nodes.node();
    for (int i = 0; i < 40; i++) {
      lightClientFrom(a, "192.0.2.1", false);
    }
    List<LinkV24> established = a.established();

    // 160 places for inbound connections; a new one finds them full from then on
    for (int i = 0; i < 400; i++) {
      connectFrom(a, source(i), a.links.links().size() >= 160);
    }

    assertThat(a.established()).containsExactlyInAnyOrderElementsOf(established);
    assertThat(a.halfOpen()).isLessThanOrEqualTo(ConnectionHandler.INBOUND_HALF_OPEN_V24_TOTAL);
    assertThat(a.links.links()).hasSizeLessThanOrEqualTo(160);
  }

  @Test
  void aNewConnectionGetsInAgainst150EstablishedLinks() throws Exception {
    Node a = nodes.node();
    for (int i = 0; i < ConnectionHandler.INBOUND_LIGHT_CLIENTS_TOTAL; i++) {
      lightClient(a, source(i), false);
    }
    for (int i = 0; i < 22; i++) {
      nodeFrom(a, "198.51.100." + i, nodes.speakers.node().speaker(), false);
    }
    assertThat(a.established()).hasSize(150);

    lightClient(a, source(1000), true);

    await(() -> a.established().size() == 150 && a.halfOpen() == 0);
  }

  @Test
  void anAddressKeeps64LightClientsAndTheNewestStays() throws Exception {
    Node a = nodes.node();
    RawClient oldest = lightClientFrom(a, "192.0.2.1", false);
    for (int i = 1; i < ConnectionHandler.INBOUND_LIGHT_CLIENTS_PER_IPV4; i++) {
      lightClientFrom(a, "192.0.2.1", false);
    }

    RawClient newest = lightClientFrom(a, "192.0.2.1", false);

    assertThat(oldest.closedByNode()).isTrue();
    assertThat(isOpen(newest)).isTrue();
    await(() -> a.links.links().size() == 64);
    assertThat(a.links.lightClientCount()).isEqualTo(64);
  }

  @Test
  void aLinkClosedAfterItWasCountedAsLightClientGivesItsPlaceBack() throws Exception {
    Node a = nodes.node();
    lightClientFrom(a, "192.0.2.1", false);
    assertThat(a.links.lightClientCount()).isOne();

    a.awaitLink().close("test");

    assertThat(a.links.lightClientCount()).isZero();
  }

  @Test
  void aLinkClosedBeforeItIsCountedAsLightClientTakesNoPlace() throws Exception {
    Settings24 settings = new Settings24();
    // the slot of the handshake is given back before the link is counted
    settings.onRelease =
        handle -> {
          if (handle instanceof LinkV24 link && link.isEstablished()) {
            link.close("test");
          }
        };
    Node a = nodes.node(settings);

    try (RawClient client = new RawClient(a.port)) {
      nodes.lightClient(client, List.of());
      assertThat(client.closedByNode()).isTrue();
    }

    await(() -> a.links.links().isEmpty() && a.links.waitingLinks() == 0);
    await(() -> a.links.lightClientCount() == 0);
  }

  /** Like {@link #lightClientFrom(Node, String, boolean)}. */
  private RawClient lightClient(Node node, InetAddress address, boolean budgetFull)
      throws IOException, GeneralSecurityException {
    RawClient client = connectFrom(node, address, budgetFull);
    EstablishedV24 session = nodes.lightClient(client, List.of());
    session.receive(client.next(session::accepts, session.minimumLength()));
    return client;
  }

  @Test
  void linksClosedForNewConnectionsAreSummedUpOnceAMinute() throws Exception {
    Node a = nodes.node();
    try (Logged log = new Logged(Level.WARN, LinksV24.class)) {
      lightClientFrom(a, "192.0.2.1", false);
      for (int i = 0; i < 3; i++) {
        lightClientFrom(a, "192.0.2.1", true);
      }
      assertThat(log.messages).singleElement().asString().contains("closed 1 ");

      nodes.advance(Duration.ofSeconds(61));
      lightClientFrom(a, "192.0.2.1", true);

      assertThat(log.messages).hasSize(2).last().asString().contains("closed 3 ");
    }
  }

  @Test
  void aFullBudgetWithoutAnyInboundLinkRefuses() throws Exception {
    int budget = Settings.MAX_INBOUND_CONNECTIONS;
    Settings.MAX_INBOUND_CONNECTIONS = 0;
    try {
      Node a = nodes.node();
      try (RawClient client = new RawClient(a.port)) {
        client.socket.setSoTimeout(5_000);
        assertThat(client.closedByNode()).isTrue();
      }
      assertThat(a.links.links()).isEmpty();
    } finally {
      Settings.MAX_INBOUND_CONNECTIONS = budget;
    }
  }

  /**
   * Takes selector keys until none of the inbound budget is left. Cancelled keys, which the next
   * select drops, are not counted.
   */
  private void fillTheBudget() throws IOException {
    while (ConnectionHandler.selector.keys().stream().filter(SelectionKey::isValid).count()
        < Settings.MAX_INBOUND_CONNECTIONS) {
      SocketChannel idle = SocketChannel.open();
      open.add(idle);
      idle.configureBlocking(false);
      idle.register(ConnectionHandler.selector, 0);
    }
  }

  @Test
  void aFullBudgetClosesTheOldestInboundLinkLightClientsFirst() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    b.dial(a);
    LinkV24 nodeLink = a.awaitLink();
    RawClient first = lightClient(a);
    RawClient second = lightClient(a);
    fillTheBudget();

    RawClient third = lightClient(a);
    assertThat(first.closedByNode()).isTrue();
    fillTheBudget();
    RawClient fourth = lightClient(a);
    assertThat(second.closedByNode()).isTrue();
    assertThat(nodeLink.isEstablished()).isTrue();

    // without light clients the link of the node is the oldest one left
    third.close();
    fourth.close();
    await(() -> a.established().size() == 1);
    fillTheBudget();
    lightClient(a);
    await(() -> nodeLink.state() == LinkV24.State.CLOSED);
  }

  @Test
  void theConnectionLimitCountsAndClosesLinks() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer linked = a.dial(b);
    a.awaitDialed(linked);
    for (int port = 1; port <= 2; port++) {
      Peer dialling = new Peer("127.0.0.1", port);
      dialling.isConnecting = true;
      a.context.getPeerList().add(dialling);
    }
    Settings.MAX_CONNECTIONS = 3;

    new OutboundHandler(a.context).runOnce();

    assertThat(linked.linkV24).isNull();
    await(() -> a.links.links().isEmpty() && b.links.links().isEmpty());
  }

  @Test
  void peerJobsKeepAPeerWithALinkEvenIfItCannotBeDialled() {
    Node a = nodes.node();
    Node b = nodes.node();
    a.dial(b);
    Peer undialable = new Peer("127.0.0.1", 0);
    undialable.linkV24 = a.awaitLink();
    a.context.getPeerList().add(undialable);

    new PeerJobs(a.context).runOnce();

    assertThat(a.context.getPeerList().snapshot()).contains(undialable);
    undialable.linkV24 = null;
  }

  @Test
  void theAddressOfALinkedPeerIsNotTakenOver() {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer linked = new Peer("127.0.0.1", b.port);
    linked.setNodeId(new NodeId());
    a.context.getPeerList().add(linked);
    a.redial(linked);
    a.awaitDialed(linked);
    Peer claimant = new Peer("127.0.0.1", b.port);
    claimant.setNodeId(new NodeId());

    a.context.getPeerList().add(claimant);

    assertThat(linked.getIp()).isEqualTo("127.0.0.1");
    assertThat(linked.getPort()).isEqualTo(b.port);
    assertThat(claimant.getIp()).isNull();
  }

  @Test
  void aNodeWithTheSwitchOffHasNoLinks() {
    Node off = nodes.protocol23Node();

    assertThat(off.handler.linksV24()).isNull();
    assertThat(off.handler.startedLinksV24()).isNull();
  }
}
