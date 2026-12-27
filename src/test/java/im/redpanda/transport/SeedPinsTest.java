package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.ops.Settings;
import im.redpanda.testutil.IsolatedNodeClasses;
import im.redpanda.transport.LinkTestNodes.Logged;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Which addresses are pinned, and what a dial to one of them accepts. */
class SeedPinsTest {

  private static final String A_PIN = "ab".repeat(32);
  private static final String B_PIN = "cd".repeat(32);

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  private static Fingerprint fingerprint(String hex) {
    return new Fingerprint(java.util.HexFormat.of().parseHex(hex));
  }

  private static InetSocketAddress address(String literal, int port) throws UnknownHostException {
    return new InetSocketAddress(InetAddress.getByName(literal), port);
  }

  @Test
  void pinsAreFoundByAddressAndPortWhateverTheTextSays() throws Exception {
    SeedPins pins =
        SeedPins.parse(
            " 192.0.2.1:59558=" + A_PIN + " ,[2001:DB8::1]:4000=" + B_PIN.toUpperCase() + ",");

    assertThat(pins.at(address("192.0.2.1", 59558))).contains(fingerprint(A_PIN));
    assertThat(pins.at(address("::ffff:192.0.2.1", 59558))).contains(fingerprint(A_PIN));
    assertThat(pins.at(address("2001:db8:0:0:0:0:0:1", 4000))).contains(fingerprint(B_PIN));
    assertThat(pins.at(address("192.0.2.1", 59559))).isEmpty();
    assertThat(pins.at(address("192.0.2.2", 59558))).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "192.0.2.1:59558",
        "192.0.2.1=abab",
        "192.0.2.1:0=PIN",
        "192.0.2.1:65536=PIN",
        "192.0.2.1:59558=abab",
        "192.0.2.1:59558=PINab",
        "192.0.2.1:59558=zz",
        "192.0.2.256:59558=PIN",
        "seed.example.org:59558=PIN",
        "localhost:59558=PIN",
        "2001:db8::1:59558=PIN",
        "[seed.example.org]:59558=PIN",
        "[2001:db8::zz]:59558=PIN"
      })
  void anEntryThatCannotBeReadStopsTheStart(String entry) {
    String configured = "192.0.2.9:1=" + A_PIN + "," + entry.replace("PIN", A_PIN);

    assertThatThrownBy(() -> SeedPins.parse(configured))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("cannot read the seed pin");
  }

  @Test
  void anAddressTwiceStopsTheStart() {
    String configured = "[::1]:4000=" + A_PIN + ",[0:0:0:0:0:0:0:1]:4000=" + A_PIN;

    assertThatThrownBy(() -> SeedPins.parse(configured))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("twice");
  }

  @Test
  void everyConfiguredSeedNeedsAPin() {
    SeedPins pins =
        SeedPins.parse(
            "192.0.2.1:59558=" + A_PIN + ",[::1]:59558=" + B_PIN + ",[::2]:4000=" + B_PIN);

    assertThatCode(
            () -> pins.requirePinned(new String[] {"192.0.2.1:59558", "[0::1]", "[::2]:4000"}))
        .doesNotThrowAnyException();
    for (String seed :
        new String[] {"192.0.2.1:59559", "192.0.2.2:59558", "seed.example.org:59558", "[::2]"}) {
      assertThatThrownBy(() -> pins.requirePinned(new String[] {"192.0.2.1:59558", seed}))
          .as(seed)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining(seed);
    }
  }

  @Test
  void theStartReadsThePinsWithTheSwitchOnOnly() {
    String[] seeds = Settings.knownNodes;
    ServerContext off = new ServerContext();
    ServerContext on = new ServerContext();
    on.setProtocol24(true);
    try (Logged log = new Logged(Level.INFO, SeedPins.class)) {
      Settings.knownNodes = new String[] {"192.0.2.1:59558"};
      System.setProperty("redpanda.seedPins", "nonsense");

      SeedPins.start(off);

      assertThat(off.getSeedPins()).isSameAs(SeedPins.NONE);
      assertThat(log.messages).isEmpty();
      assertThatThrownBy(() -> SeedPins.start(on)).isInstanceOf(IllegalStateException.class);
      System.setProperty("redpanda.seedPins", "192.0.2.2:59558=" + A_PIN);
      assertThatThrownBy(() -> SeedPins.start(on)).isInstanceOf(IllegalStateException.class);
      System.setProperty("redpanda.seedPins", "");
      SeedPins.start(on);
      assertThat(on.getSeedPins()).isSameAs(SeedPins.NONE);
      assertThat(log.messages).isEmpty();
      System.setProperty("redpanda.seedPins", "192.0.2.1:59558=" + A_PIN);
      SeedPins.start(on);
      assertThat(on.getSeedPins().at(new InetSocketAddress("192.0.2.1", 59558)))
          .contains(fingerprint(A_PIN));
    } finally {
      System.clearProperty("redpanda.seedPins");
      Settings.knownNodes = seeds;
    }
  }

  @Test
  void theIpv6PortOfASeedIsReadWithTheSwitchOnOnly() {
    PeerList on = new PeerList();
    PeerList off = new PeerList();

    OutboundHandler.addKnownNodes(on, new String[] {"[::1]:4000", "[::2]"}, host -> host, true);
    OutboundHandler.addKnownNodes(off, new String[] {"[::1]:4000"}, host -> host);

    assertThat(on.snapshot()).extracting(peer -> peer.port).containsExactly(4000, 59558);
    assertThat(off.snapshot()).extracting(peer -> peer.port).containsExactly(59558);
  }

  /**
   * The two places that read the seeds hand on the switch of the node. In a copy of the node's
   * classes, which reads the switch of the settings anew.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theStartAndTheReseedHandOnTheSwitch(boolean protocol24, @TempDir Path temp)
      throws Throwable {
    String seed = "[::1]:4000";
    System.setProperty("redpanda.protocol24", Boolean.toString(protocol24));
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(Settings.class, BcAlgorithmProvider.class, temp)) {
      String[] configured =
          (String[])
              isolated.invokeStatic(
                  Settings.class, "parseKnownNodes", new Class<?>[] {String.class}, seed);
      assertThat(Arrays.asList(configured).contains(seed)).isEqualTo(protocol24);
    } finally {
      System.clearProperty("redpanda.protocol24");
    }

    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(protocol24);
    Method reseed = OutboundHandler.class.getDeclaredMethod("reseed");
    reseed.setAccessible(true);
    String[] seeds = Settings.knownNodes;
    try {
      Settings.knownNodes = new String[] {seed};
      reseed.invoke(new OutboundHandler(context));
    } finally {
      Settings.knownNodes = seeds;
    }
    assertThat(context.getPeerList().snapshot())
        .extracting(peer -> peer.port)
        .containsExactly(protocol24 ? 4000 : 59558);
  }

  private Node dialer(AtomicInteger signatures) {
    Settings24 settings = new Settings24();
    settings.onSign = signatures::incrementAndGet;
    return nodes.node(settings);
  }

  private static void pin(Node node, int port, IdentitySpeaker expected) {
    node.context.setSeedPins(
        SeedPins.parse(
            "127.0.0.1:"
                + port
                + "="
                + java.util.HexFormat.of().formatHex(expected.fingerprint().bytes())));
  }

  @Test
  void theNodeWithThePinnedIdentityIsLinked() {
    Node a = nodes.node();
    Node b = nodes.node();
    pin(a, b.port, b.speaker);

    Peer peer = a.dial(b);

    a.awaitLink();
    b.awaitLink();
    await(() -> !peer.isConnecting);
    assertThat(peer.retries).isZero();
  }

  /** The peer names the node by a host name; the pin goes with the address connected to. */
  @ParameterizedTest
  @ValueSource(strings = {"127.0.0.1", "localhost"})
  void anotherIdentityAtAPinnedAddressEndsTheDial(String host) {
    AtomicInteger signatures = new AtomicInteger();
    Node a = dialer(signatures);
    Node b = nodes.node();
    Node c = nodes.node();
    Fingerprint expected = nodes.speakers.node().speaker().fingerprint();
    String hex = java.util.HexFormat.of().formatHex(expected.bytes());
    a.context.setSeedPins(
        SeedPins.parse("127.0.0.1:" + b.port + "=" + hex + ",127.0.0.1:" + c.port + "=" + hex));
    Peer peer = new Peer(host, b.port);
    a.context.getPeerList().add(peer);

    nodes.speakers.counting.verified.clear();
    try (Logged log = new Logged(Level.INFO, LinkV24.class, LinksV24.class)) {
      a.redial(peer);
      await(() -> peer.linkV24 == null && !peer.isConnecting && b.links.links().isEmpty());

      assertThat(log.messages).containsExactly(mismatch(host, b, expected));

      // once a minute, however often it is dialled
      a.redial(peer);
      await(() -> peer.linkV24 == null && !peer.isConnecting && b.links.links().isEmpty());
      assertThat(log.messages).hasSize(1);
      // another pinned address has a line of its own
      Peer second = a.dial(c);
      await(() -> second.linkV24 == null && !second.isConnecting && c.links.links().isEmpty());
      assertThat(log.messages)
          .containsExactly(mismatch(host, b, expected), mismatch("127.0.0.1", c, expected));
      nodes.advance(Duration.ofSeconds(61));
      a.redial(peer);
      await(() -> peer.linkV24 == null && !peer.isConnecting && b.links.links().isEmpty());
      assertThat(log.messages).hasSize(3);
    }
    // nothing of this node was shown, no signature was checked, and each try counts
    assertThat(signatures).hasValue(0);
    assertThat(nodes.speakers.counting.verified).isEmpty();
    assertThat(peer.retries).isEqualTo(3);
    assertThat(peer.fingerprintV24).isNull();
    assertThat(a.links.bookedNodeLinks()).isZero();
  }

  private static String mismatch(String host, Node node, Fingerprint expected) {
    return "protocol 24: the node at "
        + host
        + ":"
        + node.port
        + " is not the pinned one (pinned "
        + expected
        + ", found "
        + node.speaker.fingerprint()
        + "); the connection is closed";
  }

  @Test
  void aReseedReadsTheIpv6PortOfASeed() {
    Settings24 settings = new Settings24();
    // not ready: the seed is added and not dialled
    settings.ready = false;
    Node node = nodes.node(settings);
    String[] seeds = Settings.knownNodes;
    try {
      Settings.knownNodes = new String[] {"[::1]:4000"};
      new OutboundHandler(node.context).round();
    } finally {
      Settings.knownNodes = seeds;
    }
    assertThat(node.context.getPeerList().snapshot())
        .extracting(peer -> peer.port)
        .containsExactly(4000);
  }
}
