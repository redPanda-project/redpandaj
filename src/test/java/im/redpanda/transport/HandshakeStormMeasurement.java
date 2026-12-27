package im.redpanda.transport;

import com.sun.management.OperatingSystemMXBean;
import im.redpanda.core.NodePolicy;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * What protocol-24 handshakes cost the accepting node: CPU per connection, behaviour under many
 * connections from many loopback addresses, pinging clients and memory per link. Not a test and not
 * run by the build:
 *
 * <pre>
 * mvn test -Dtest=HandshakeStormMeasurement -Dsurefire.failIfNoSpecifiedTests=false \
 *     -DforkCount=1 -Djacoco.skip=true -DargLine=-Xmx1g -Dredpanda.measure=true
 * </pre>
 *
 * Takes about a quarter of an hour, prints Markdown tables and needs an otherwise idle Linux
 * machine; one part alone is {@code -Dtest=HandshakeStormMeasurement#memoryPerLink}. All traffic
 * stays on the loopback; the node of all parts but the first is a JVM of its own.
 */
@EnabledIfSystemProperty(named = "redpanda.measure", matches = "true")
class HandshakeStormMeasurement {

  private static final int WARM_UP = 200;
  private static final int RUNS = 400;
  private static final int[] RATES = {100, 500, 1000};
  private static final int WINDOW_SECONDS = 20;
  private static final int LINKS = 128;

  private static final ThreadMXBean THREADS = ManagementFactory.getThreadMXBean();

  // ================================================================ 1. CPU per connection

  private record Scenario(
      String id,
      String what,
      String endsAt,
      String expected,
      String model,
      Supplier<HandshakeV24.Environment> environment,
      PeerSource peer) {}

  private interface PeerSource {
    StormPeers.Peer next() throws Exception;
  }

  private record Served(String end, long cpuNanos, long bytesReceived) {}

  @Test
  void cpuPerConnection() throws Exception {
    IdentitySpeaker node = StormPeers.identity();
    StormPeers peers = new StormPeers(node.bundle().signedBundle());
    System.out.printf("%n### CPU of the accepting side per connection%n%n%s%n%n", machine());
    System.out.println(
        "| id | what the dialing side does | the node ends at | bytes to the node | CPU median us |"
            + " p95 us | S3n model median / p95 us |");
    System.out.println("|---|---|---|---|---|---|---|");
    for (Scenario scenario : scenarios(peers)) {
      long[] cpu = new long[RUNS];
      long bytes = 0;
      for (int i = -WARM_UP; i < RUNS; i++) {
        Served served = serve(scenario.environment().get(), node, scenario.peer().next());
        if (!served.end().equals(scenario.expected())) {
          throw new AssertionError(scenario.id() + " ended with " + served.end());
        }
        if (i >= 0) {
          cpu[i] = served.cpuNanos();
          bytes = served.bytesReceived();
        }
      }
      Arrays.sort(cpu);
      System.out.printf(
          "| %s | %s | %s | %d | %.0f | %.0f | %s |%n",
          scenario.id(),
          scenario.what(),
          scenario.endsAt(),
          bytes,
          quantile(cpu, 0.5) / 1e3,
          quantile(cpu, 0.95) / 1e3,
          scenario.model());
    }
    System.out.printf("%n%d runs each after %d to warm up. %s%n", RUNS, WARM_UP, load());
  }

  private static List<Scenario> scenarios(StormPeers peers) throws Exception {
    NodePolicy policy = StormPeers.nodePolicy();
    HandshakeV24.Environment shared = StormPeers.nodeEnvironment(policy);
    Supplier<HandshakeV24.Environment> same = () -> shared;
    Supplier<HandshakeV24.Environment> empty = () -> StormPeers.nodeEnvironment(policy);
    // the node has the bundle of the genuine dialer from here on
    IdentitySpeaker node = StormPeers.identity();
    serve(shared, node, new StormPeers(node.bundle().signedBundle()).nodeDialer(peers.genuine, 1));

    List<Scenario> all = new ArrayList<>();
    all.add(
        new Scenario(
            "a",
            "light client",
            "established",
            "established",
            "766 / 1432",
            same,
            () -> peers.lightClient(1)));
    all.add(
        new Scenario(
            "a+",
            "light client that asks for the node's bundle",
            "established",
            "established",
            "-",
            same,
            peers::newLightClient));
    all.add(
        new Scenario(
            "b",
            "node, bundle cached",
            "established",
            "established",
            "1090 / 1829",
            same,
            () -> peers.nodeDialer(peers.genuine, 1)));
    all.add(
        new Scenario(
            "c",
            "node, bundle new",
            "established",
            "established",
            "3330 / 4440",
            empty,
            () -> peers.nodeDialer(peers.genuine, 1)));
    all.add(
        new Scenario(
            "d0",
            "hello with a degenerate X25519 share",
            "encapsulation",
            "KEM_DEGENERATE_KEY",
            "97 / 117",
            same,
            peers::degenerateShare));
    all.add(
        new Scenario(
            "d1",
            "hello, then silence",
            "waits for Finished (deadline)",
            "waiting",
            "774 / 1442",
            same,
            () -> StormPeers.silentAfterOpening(peers.lightClient(1))));
    all.add(
        new Scenario(
            "d1w",
            "hello, then an unsealed frame",
            "record open",
            "RECORD_FAILED",
            "774 / 1442",
            same,
            peers::wrongFrameAfterHello));
    all.add(
        new Scenario(
            "r1",
            "retry: short hello only",
            "waits for the second hello",
            "waiting",
            "-",
            same,
            peers::retryShortHello));
    all.add(
        new Scenario(
            "r2",
            "retry: both hellos, then silence",
            "waits for Finished",
            "waiting",
            "-",
            same,
            peers::retryBothHellos));
    all.add(
        new Scenario(
            "r3",
            "retry: light client, completed",
            "established",
            "established",
            "-",
            same,
            peers::retryingLightClient));
    all.add(
        new Scenario(
            "al",
            "no common suite (Alert)",
            "waits for the other side to close",
            "waiting",
            "-",
            same,
            peers::noCommonSuite));
    all.add(
        new Scenario(
            "al+same",
            "Alert, then the node's own policy under a higher epoch",
            "after the offer",
            "NO_COMMON_SUITE",
            "-",
            same,
            () -> peers.noCommonSuiteWithOffer(StormPeers.POLICY)));
    byte[] forged = StormPeers.newerPolicyWithWrongFirstSignature();
    byte[] halfForged = StormPeers.newerPolicyWithWrongLastSignature();
    all.add(
        new Scenario(
            "al+ed",
            "Alert, then a newer policy, Ed25519 root signature wrong",
            "policy signature",
            "POLICY_REJECTED",
            "-",
            same,
            () -> peers.noCommonSuiteWithOffer(forged)));
    all.add(
        new Scenario(
            "al+slh",
            "Alert, then a published newer policy, SLH-DSA root signature wrong",
            "policy signature",
            "POLICY_REJECTED",
            "-",
            same,
            () -> peers.noCommonSuiteWithOffer(halfForged)));
    all.add(
        new Scenario(
            "d2",
            "bundle with wrong SLH-DSA anchor signature, new bytes each time",
            "last anchor signature",
            "BUNDLE_REFUSED",
            "3146 / 4219",
            same,
            () -> peers.wrongAnchorSignature(1, false)));
    all.add(
        new Scenario(
            "d2r",
            "the same, identical bytes again",
            "negative cache",
            "BUNDLE_REFUSED",
            "-",
            same,
            () -> peers.wrongAnchorSignature(1, true)));
    all.add(
        new Scenario(
            "d2p",
            "d2 plus the node's own policy under a higher epoch",
            "last anchor signature",
            "BUNDLE_REFUSED",
            "4923 / 6185",
            same,
            () -> peers.wrongAnchorSignature(2, false)));
    all.add(
        new Scenario(
            "d3",
            "hello plus the node's own policy under a higher epoch, then silence",
            "waits for Finished",
            "waiting",
            "2617 / 3528",
            same,
            () -> peers.offeringAndSilent(StormPeers.POLICY)));
    all.add(
        new Scenario(
            "d3ed",
            "hello plus a newer policy, Ed25519 root signature wrong",
            "policy signature",
            "POLICY_REJECTED",
            "-",
            same,
            () -> peers.offeringAndSilent(forged)));
    all.add(
        new Scenario(
            "d3slh",
            "hello plus a published newer policy, SLH-DSA root signature wrong",
            "policy signature",
            "POLICY_REJECTED",
            "-",
            same,
            () -> peers.offeringAndSilent(halfForged)));
    all.add(
        new Scenario(
            "d4",
            "genuine bundle not yet cached, ML-DSA transcript signature wrong, plus policy",
            "transcript signature",
            "SIGNATURE_INVALID",
            "4956 / 5956",
            empty,
            () -> peers.wrongTranscriptSignature(2)));
    all.add(
        new Scenario(
            "d4c",
            "the same with the bundle cached",
            "transcript signature",
            "SIGNATURE_INVALID",
            "-",
            same,
            () -> peers.wrongTranscriptSignature(2)));
    all.add(
        new Scenario(
            "d5",
            "bundle that also lists an SLH-DSA operational key, plus policy",
            "signature set rule, before the anchor signatures",
            "BUNDLE_UNACCEPTABLE",
            "6554 / 7553",
            same,
            () -> peers.extraOperationalKey(2)));
    all.add(
        new Scenario(
            "h1",
            "unknown node: flight, then 64 KiB of PINGs instead of the bundle",
            "holds them, waits for the bundle",
            "waiting",
            "-",
            empty,
            () -> peers.heldPings(false)));
    all.add(
        new Scenario(
            "h2",
            "new node: 64 KiB of PINGs, then the bundle",
            "established, held frames opened",
            "established",
            "-",
            empty,
            () -> peers.heldPings(true)));
    return all;
  }

  /** The node's side of one connection on this thread; only its own work is timed. */
  private static Served serve(
      HandshakeV24.Environment environment, IdentitySpeaker speaker, StormPeers.Peer peer)
      throws Exception {
    List<byte[]> toNode = peer.open();
    long start = THREADS.getCurrentThreadCpuTime();
    HandshakeV24 handshake = HandshakeV24.acceptor(environment, speaker);
    FrameReaderV24 reader = new FrameReaderV24();
    long cpu = THREADS.getCurrentThreadCpuTime() - start;
    EstablishedV24 session = null;
    String end = null;
    long bytes = 0;
    while (end == null && !toNode.isEmpty()) {
      for (byte[] frame : toNode) {
        bytes += frame.length;
      }
      List<byte[]> out = new ArrayList<>();
      start = THREADS.getCurrentThreadCpuTime();
      try {
        for (byte[] frame : toNode) {
          reader.feed(frame);
          while (session == null) {
            var next = reader.next(handshake::accepts, handshake::minimumLength, handshake::holds);
            if (next.isEmpty()) {
              break;
            }
            out.addAll(handshake.receive(next.get()));
            session = handshake.established().orElse(null);
            if (session != null) {
              establish(session, out);
              end = "established";
            }
          }
        }
      } catch (HandshakeRejectedV24 e) {
        end = e.failure().name();
      }
      cpu += THREADS.getCurrentThreadCpuTime() - start;
      toNode = end == null ? peer.answer(out) : List.of();
    }
    return new Served(end == null ? "waiting" : end, cpu, bytes);
  }

  /** What a node does once a handshake is done: its PING and the frames it has held. */
  private static void establish(EstablishedV24 session, List<byte[]> out) throws Exception {
    out.add(session.seal(FrameTypeV24.PING, new byte[0]));
    boolean ping = false;
    for (var held = session.nextEarly(); held.isPresent(); held = session.nextEarly()) {
      ping |= session.receive(held.get()).kind() == EstablishedV24.Kind.PING;
    }
    if (ping) {
      out.add(session.seal(FrameTypeV24.PONG, new byte[0]));
    }
  }

  // ================================================================ 2. many connections

  private enum Flood {
    NOTHING("connect, send nothing"),
    SILENCE("hello, then silence"),
    HANG_UP("hello, then close"),
    BUNDLE("flight with a wrong anchor signature (d2p)");

    final String label;

    Flood(String label) {
      this.label = label;
    }
  }

  private static final Flood[] FLOODS_WITH_HELLO = {Flood.SILENCE, Flood.HANG_UP, Flood.BUNDLE};

  @Test
  void manyConnections() throws Exception {
    int identities = 2 * (1 + RATES.length * FLOODS_WITH_HELLO.length) * (WINDOW_SECONDS + 4);
    Queue<IdentitySpeaker> newNodes = identities(identities);
    try (NodeProcess node = new NodeProcess()) {
      StormPeers peers = new StormPeers(node.bundle);
      AtomicLong addresses = new AtomicLong();
      try (LiveLink nodeLink = LiveLink.open(node.port, "127.201.0.1", peers, peers.genuine);
          LiveLink lightLink = LiveLink.open(node.port, "127.201.0.2", peers, null)) {
        for (Flood flood : FLOODS_WITH_HELLO) {
          warmUp(node, peers, flood, addresses);
        }
        System.out.printf("%n### Many connections%n%n%s%n%n", machine());
        System.out.println(
            "| flood | offered / achieved conn/s | node cores: all / selector / strangers' workers"
                + " / own / rest (GC, JIT) | ms CPU per connection | generator cores | heap /"
                + " direct MB (max) | sockets / half open / waiting tasks (max) | honest node,"
                + " no delay: median / max ms, failed/tried | honest node, 200 ms delay: median /"
                + " max ms, failed/tried | PING node link ms median / p95 / max (lost) | PING light"
                + " link ms median / p95 / max (lost) | load |");
        System.out.println("|---|---|---|---|---|---|---|---|---|---|---|---|");
        double idle = window(node, peers, null, 0, addresses, newNodes, nodeLink, lightLink, 0);
        for (Flood flood : FLOODS_WITH_HELLO) {
          for (int rate : RATES) {
            window(node, peers, flood, rate, addresses, newNodes, nodeLink, lightLink, idle);
          }
        }
      }
    }
  }

  private static final int[] DISTANCE_RATES = {100, 150, 200, 300, 500};
  private static final int[] ROUND_TRIPS = {50, 100, 200};
  private static final int[] BARE_RATES = {200, 500};

  /** Time to connect by round-trip time while other connections arrive. */
  @Test
  void byRoundTripTime() throws Exception {
    int windows = DISTANCE_RATES.length + BARE_RATES.length;
    Queue<IdentitySpeaker> newNodes =
        identities(windows * ROUND_TRIPS.length * (WINDOW_SECONDS + 4));
    try (NodeProcess node = new NodeProcess()) {
      StormPeers peers = new StormPeers(node.bundle);
      AtomicLong addresses = new AtomicLong();
      IdentitySpeaker[] returning = new IdentitySpeaker[ROUND_TRIPS.length];
      for (int i = 0; i < returning.length; i++) {
        returning[i] = StormPeers.identity();
        // the node has its bundle from here on
        LiveLink.establish(node.port, "127.201.1." + (i + 1), peers, returning[i]).close();
      }
      warmUp(node, peers, Flood.SILENCE, addresses);
      System.out.printf("%n### Time to connect by round-trip time%n%n");
      System.out.println(
          "| the other connections | offered conn/s | round trip ms (a wait before each message) |"
              + " new node: failed/tried, median ms | returning node: failed/tried, median ms |"
              + " load |");
      System.out.println("|---|---|---|---|---|---|");
      for (int i = 0; i < windows; i++) {
        boolean bare = i >= DISTANCE_RATES.length;
        distanceRows(
            node,
            peers,
            bare ? Flood.NOTHING : Flood.SILENCE,
            bare ? BARE_RATES[i - DISTANCE_RATES.length] : DISTANCE_RATES[i],
            addresses,
            newNodes,
            returning);
      }
    }
  }

  private static void distanceRows(
      NodeProcess node,
      StormPeers peers,
      Flood flood,
      int rate,
      AtomicLong addresses,
      Queue<IdentitySpeaker> newNodes,
      IdentitySpeaker[] returning)
      throws Exception {
    List<Honest> fresh = new ArrayList<>();
    List<Honest> known = new ArrayList<>();
    for (int i = 0; i < ROUND_TRIPS.length; i++) {
      fresh.add(
          Honest.fresh(node.port, peers, newNodes, ROUND_TRIPS[i], "127.200." + (10 + i) + "."));
      known.add(
          Honest.returning(
              node.port, peers, returning[i], ROUND_TRIPS[i], "127.200." + (20 + i) + "."));
    }
    try (Generator generator = new Generator(node.port, peers, flood, rate, addresses)) {
      Thread.sleep(3_000);
      fresh.forEach(Thread::start);
      known.forEach(Thread::start);
      Thread.sleep(WINDOW_SECONDS * 1_000L);
      fresh.forEach(Honest::close);
      known.forEach(Honest::close);
    }
    for (int i = 0; i < ROUND_TRIPS.length; i++) {
      System.out.printf(
          "| %s | %d | %d | %s | %s | %s |%n",
          flood.label, rate, ROUND_TRIPS[i], fresh.get(i).brief(), known.get(i).brief(), load());
    }
    node.drain();
  }

  private static void warmUp(NodeProcess node, StormPeers peers, Flood flood, AtomicLong addresses)
      throws Exception {
    try (Generator generator = new Generator(node.port, peers, flood, 200, addresses)) {
      Thread.sleep(5_000);
    }
    node.drain();
  }

  /** One row; returns the node's CPU in cores. */
  private static double window(
      NodeProcess node,
      StormPeers peers,
      Flood flood,
      int rate,
      AtomicLong addresses,
      Queue<IdentitySpeaker> newNodes,
      LiveLink nodeLink,
      LiveLink lightLink,
      double idleCores)
      throws Exception {
    Generator generator =
        flood == null ? null : new Generator(node.port, peers, flood, rate, addresses);
    Honest near = Honest.fresh(node.port, peers, newNodes, 0, "127.200.1.");
    Honest far = Honest.fresh(node.port, peers, newNodes, 200, "127.200.2.");
    Map<String, Double> stats;
    long opened;
    double seconds;
    double generatorCores;
    try {
      Thread.sleep(3_000);
      node.command("mark");
      long before = generator == null ? 0 : generator.opened.get();
      long cpuBefore = generatorCpu();
      long start = System.nanoTime();
      nodeLink.clear();
      lightLink.clear();
      near.start();
      far.start();
      Thread.sleep(WINDOW_SECONDS * 1_000L);
      stats = node.command("stats");
      seconds = (System.nanoTime() - start) / 1e9;
      opened = generator == null ? 0 : generator.opened.get() - before;
      generatorCores = (generatorCpu() - cpuBefore) / 1e9 / seconds;
    } finally {
      near.close();
      far.close();
      if (generator != null) {
        generator.close();
      }
    }
    double cores = stats.get("process") / stats.get("wall");
    double achieved = opened / seconds;
    System.out.printf(
        "| %s | %d / %.0f | %.2f / %.2f / %.2f / %.2f / %.2f | %s | %.2f | %.0f / %.1f | %.0f /"
            + " %.0f / %.0f | %s | %s | %s | %s | %.1f |%n",
        flood == null ? "none" : flood.label,
        rate,
        achieved,
        cores,
        stats.get("selector") / stats.get("wall"),
        stats.get("strangers") / stats.get("wall"),
        stats.get("own") / stats.get("wall"),
        (stats.get("process")
                - stats.get("selector")
                - stats.get("strangers")
                - stats.get("own")
                - stats.get("timer"))
            / stats.get("wall"),
        flood == null ? "-" : String.format("%.2f", (cores - idleCores) / achieved * 1000),
        generatorCores,
        stats.get("heap"),
        stats.get("direct"),
        stats.get("sockets"),
        stats.get("halfOpen"),
        stats.get("waiting"),
        near.summary(),
        far.summary(),
        nodeLink.summary(),
        lightLink.summary(),
        stats.get("load"));
    node.drain();
    return cores;
  }

  private static long generatorCpu() {
    return ((OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean())
        .getProcessCpuTime();
  }

  private static Queue<IdentitySpeaker> identities(int count) throws Exception {
    Queue<IdentitySpeaker> identities = new ConcurrentLinkedQueue<>();
    var pool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() - 2);
    try {
      List<Future<?>> made = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        made.add(pool.submit(() -> identities.add(StormPeers.identity())));
      }
      for (Future<?> future : made) {
        future.get();
      }
    } finally {
      pool.shutdown();
    }
    return identities;
  }

  /** A source address of its own for every connection. */
  private static String address(long number) {
    return "127."
        + (10 + ((number >> 16) & 0x7f))
        + "."
        + ((number >> 8) & 0xff)
        + "."
        + (number & 0xff);
  }

  private static Socket connect(int port, String from) throws IOException {
    Socket socket = new Socket();
    try {
      socket.bind(new InetSocketAddress(from, 0));
      socket.connect(new InetSocketAddress("127.0.0.1", port), 10_000);
      socket.setSoTimeout(12_000);
      socket.setTcpNoDelay(true);
    } catch (IOException e) {
      socket.close();
      throw e;
    }
    return socket;
  }

  private static void send(OutputStream out, List<byte[]> frames) throws IOException {
    if (frames.isEmpty()) {
      return;
    }
    ByteArrayOutputStream all = new ByteArrayOutputStream();
    frames.forEach(all::writeBytes);
    out.write(all.toByteArray());
    out.flush();
  }

  /** The next bytes of the node, as a batch for a {@link StormPeers.Peer}. */
  private static List<byte[]> read(Socket socket) throws IOException {
    byte[] buffer = new byte[16 * 1024];
    int read = socket.getInputStream().read(buffer);
    if (read < 0) {
      throw new IOException("closed by the node");
    }
    return List.of(Arrays.copyOf(buffer, read));
  }

  /** Opens connections at a fixed rate, each from an address of its own. */
  private static final class Generator implements AutoCloseable {
    final AtomicLong opened = new AtomicLong();
    private final AtomicBoolean stop = new AtomicBoolean();
    private final List<Thread> threads = new ArrayList<>();
    private final Selector reaper;
    private final Queue<SocketChannel> silent = new ConcurrentLinkedQueue<>();
    private final AtomicLong slots = new AtomicLong();

    Generator(int port, StormPeers peers, Flood flood, int rate, AtomicLong addresses)
        throws IOException {
      reaper = Selector.open();
      long start = System.nanoTime();
      List<byte[]> hello;
      try {
        hello = peers.lightClient(1).open();
      } catch (HandshakeRejectedV24 e) {
        throw new IllegalStateException(e);
      }
      int workers = flood == Flood.BUNDLE ? 200 : 8;
      for (int i = 0; i < workers; i++) {
        threads.add(
            new Thread(
                () -> {
                  while (!stop.get()) {
                    long due = start + slots.getAndIncrement() * 1_000_000_000L / rate;
                    while (System.nanoTime() < due && !stop.get()) {
                      LockSupport.parkNanos(due - System.nanoTime());
                    }
                    if (!stop.get()) {
                      one(port, peers, flood, hello, address(addresses.incrementAndGet()));
                    }
                  }
                },
                "load-" + i));
      }
      if (flood == Flood.SILENCE || flood == Flood.NOTHING) {
        threads.add(new Thread(this::reap, "load-reaper"));
      }
      threads.forEach(Thread::start);
    }

    private void one(int port, StormPeers peers, Flood flood, List<byte[]> hello, String from) {
      try {
        if (flood == Flood.SILENCE || flood == Flood.NOTHING) {
          SocketChannel channel = SocketChannel.open();
          try {
            channel.bind(new InetSocketAddress(from, 0));
            channel.connect(new InetSocketAddress("127.0.0.1", port));
            if (flood == Flood.SILENCE) {
              channel.write(ByteBuffer.wrap(hello.get(0)));
            }
            channel.configureBlocking(false);
          } catch (IOException e) {
            channel.close();
            throw e;
          }
          opened.incrementAndGet();
          silent.add(channel);
          reaper.wakeup();
          return;
        }
        try (Socket socket = connect(port, from)) {
          opened.incrementAndGet();
          if (flood == Flood.HANG_UP) {
            send(socket.getOutputStream(), hello);
            return;
          }
          StormPeers.Peer peer = peers.wrongAnchorSignature(2, false);
          send(socket.getOutputStream(), peer.open());
          while (!stop.get()) {
            send(socket.getOutputStream(), peer.answer(read(socket)));
          }
        }
      } catch (Exception e) {
        // the node closes what it rejects or has no room for
      }
    }

    /** Reads and drops what the node sends on the silent connections until it closes them. */
    private void reap() {
      ByteBuffer drop = ByteBuffer.allocate(64 * 1024);
      try {
        while (!stop.get()) {
          reaper.select(100);
          for (SocketChannel channel = silent.poll(); channel != null; channel = silent.poll()) {
            channel.register(reaper, SelectionKey.OP_READ);
          }
          for (SelectionKey key : reaper.selectedKeys()) {
            SocketChannel channel = (SocketChannel) key.channel();
            try {
              drop.clear();
              if (channel.read(drop) < 0) {
                channel.close();
              }
            } catch (IOException e) {
              channel.close();
            }
          }
          reaper.selectedKeys().clear();
        }
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    public void close() throws IOException {
      stop.set(true);
      for (Thread thread : threads) {
        try {
          thread.join(30_000);
        } catch (InterruptedException e) {
          throw new IllegalStateException(e);
        }
      }
      for (SelectionKey key : reaper.keys()) {
        key.channel().close();
      }
      for (SocketChannel channel : silent) {
        channel.close();
      }
      reaper.close();
    }
  }

  /** A new node that connects about once a second and times itself until it is connected. */
  private static final class Honest extends Thread implements AutoCloseable {
    private final List<Double> times = new ArrayList<>();
    private final Map<String, Integer> failures = new LinkedHashMap<>();
    private final AtomicBoolean stop = new AtomicBoolean();
    private final int port;
    private final Supplier<StormPeers.Dialer> dialers;
    private final int delayMillis;
    private final String addresses;
    private int tried;

    /**
     * @param delayMillis how long it waits before each message, in place of a round trip
     */
    private Honest(int port, Supplier<StormPeers.Dialer> dialers, int delayMillis, String from) {
      this.port = port;
      this.dialers = dialers;
      this.delayMillis = delayMillis;
      this.addresses = from;
    }

    /** A node neither side has met: four messages of the dialing side. */
    static Honest fresh(
        int port,
        StormPeers peers,
        Queue<IdentitySpeaker> identities,
        int delayMillis,
        String from) {
      return new Honest(
          port,
          () -> {
            IdentitySpeaker identity = identities.poll();
            if (identity == null) {
              throw new IllegalStateException("out of identities");
            }
            return peers.newNodeDialer(identity);
          },
          delayMillis,
          from);
    }

    /** A node that comes back, the bundles known on both sides: two messages. */
    static Honest returning(
        int port, StormPeers peers, IdentitySpeaker identity, int delayMillis, String from) {
      return new Honest(port, () -> peers.nodeDialer(identity, 1), delayMillis, from);
    }

    @Override
    public void run() {
      while (!stop.get()) {
        StormPeers.Dialer dialer = dialers.get();
        tried++;
        long start = System.nanoTime();
        try (Socket socket = connect(port, addresses + (1 + tried % 250))) {
          Thread.sleep(delayMillis);
          send(socket.getOutputStream(), dialer.open());
          while (dialer.session == null || !dialer.session.trafficReceived()) {
            List<byte[]> answer = dialer.answer(read(socket));
            if (!answer.isEmpty()) {
              Thread.sleep(delayMillis);
              send(socket.getOutputStream(), answer);
            }
          }
          times.add((System.nanoTime() - start) / 1e6);
        } catch (Exception e) {
          failures.merge(String.valueOf(e.getMessage()), 1, Integer::sum);
        }
        LockSupport.parkNanos(Math.max(0, start + 1_000_000_000L - System.nanoTime()));
      }
    }

    int failed() {
      return failures.values().stream().mapToInt(Integer::intValue).sum();
    }

    String summary() {
      double[] sorted = times.stream().mapToDouble(Double::doubleValue).sorted().toArray();
      int failed = failures.values().stream().mapToInt(Integer::intValue).sum();
      return sorted.length == 0
          ? String.format("- / -, %d/%d %s", failed, tried, failures)
          : String.format(
              "%.0f / %.0f, %d/%d %s",
              sorted[sorted.length / 2],
              sorted[sorted.length - 1],
              failed,
              tried,
              failures.isEmpty() ? "" : failures);
    }

    String brief() {
      double[] sorted = times.stream().mapToDouble(Double::doubleValue).sorted().toArray();
      return failed()
          + "/"
          + tried
          + (sorted.length == 0 ? "" : String.format(", %.0f", sorted[sorted.length / 2]));
    }

    @Override
    public void close() {
      stop.set(true);
      try {
        join(60_000);
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /** An established link, held by a reader thread that also answers the node's PINGs. */
  private static final class LiveLink implements AutoCloseable {
    final StormPeers.Dialer dialer;
    private final Socket socket;
    private final Object writing = new Object();
    private final Thread reader;
    private Thread pinger;
    private Thread flooder;
    private final List<Double> times = new ArrayList<>();
    private int lost;
    private volatile boolean closed;
    private volatile String broken;

    private LiveLink(Socket socket, StormPeers.Dialer dialer) throws IOException {
      this.socket = socket;
      this.dialer = dialer;
      socket.setSoTimeout(0);
      reader = new Thread(this::read, "client-reader");
      reader.start();
    }

    /** A link of the node {@code identity}, or of a light client if it is null; pinged on. */
    static LiveLink open(int port, String from, StormPeers peers, IdentitySpeaker identity)
        throws Exception {
      LiveLink link = establish(port, from, peers, identity);
      link.pinger = new Thread(link::pingSteadily, "client-pinger");
      link.pinger.start();
      return link;
    }

    static LiveLink establish(int port, String from, StormPeers peers, IdentitySpeaker identity)
        throws Exception {
      Socket socket = connect(port, from);
      StormPeers.Dialer dialer =
          identity == null ? peers.lightClient(1) : peers.nodeDialer(identity, 1);
      HandshakeStormMeasurement.send(socket.getOutputStream(), dialer.open());
      while (dialer.session == null || !dialer.session.trafficReceived()) {
        HandshakeStormMeasurement.send(
            socket.getOutputStream(), dialer.answer(HandshakeStormMeasurement.read(socket)));
      }
      return new LiveLink(socket, dialer);
    }

    private void read() {
      long answered = 0;
      try {
        while (!closed) {
          dialer.answer(HandshakeStormMeasurement.read(socket));
          // a flooding link answers in its writer, so that this thread never waits for it
          while (flooder == null && answered < dialer.pings) {
            seal(FrameTypeV24.PONG, 1);
            answered++;
          }
          synchronized (this) {
            notifyAll();
          }
        }
      } catch (Exception e) {
        if (!closed) {
          broken = String.valueOf(e.getMessage());
        }
      }
    }

    private void seal(byte type, int count) throws Exception {
      synchronized (writing) {
        List<byte[]> frames = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
          frames.add(dialer.session.seal(type, new byte[0]));
        }
        HandshakeStormMeasurement.send(socket.getOutputStream(), frames);
      }
    }

    private void pingSteadily() {
      try {
        while (!closed && broken == null) {
          long pongs = dialer.pongs;
          long start = System.nanoTime();
          seal(FrameTypeV24.PING, 1);
          synchronized (this) {
            while (dialer.pongs == pongs && System.nanoTime() - start < 5_000_000_000L) {
              wait(100);
            }
          }
          synchronized (times) {
            if (dialer.pongs == pongs) {
              lost++;
            } else {
              times.add((System.nanoTime() - start) / 1e6);
            }
          }
          Thread.sleep(100);
        }
      } catch (Exception e) {
        if (!closed) {
          broken = String.valueOf(e.getMessage());
        }
      }
    }

    /** Sends PINGs as fast as the connection takes them. */
    void flood() {
      flooder =
          new Thread(
              () -> {
                try {
                  long answered = 0;
                  while (!closed) {
                    seal(FrameTypeV24.PING, 400);
                    for (; answered < dialer.pings; answered++) {
                      seal(FrameTypeV24.PONG, 1);
                    }
                  }
                } catch (Exception e) {
                  if (!closed) {
                    broken = String.valueOf(e.getMessage());
                  }
                }
              },
              "client-flooder");
      flooder.start();
    }

    void clear() {
      synchronized (times) {
        times.clear();
        lost = 0;
      }
    }

    String summary() {
      synchronized (times) {
        double[] sorted = times.stream().mapToDouble(Double::doubleValue).sorted().toArray();
        String state = broken == null ? "" : ", link lost: " + broken;
        return sorted.length == 0
            ? "- (" + lost + ")" + state
            : String.format(
                "%.2f / %.2f / %.1f (%d)%s",
                sorted[sorted.length / 2],
                sorted[(int) (sorted.length * 0.95)],
                sorted[sorted.length - 1],
                lost,
                state);
      }
    }

    @Override
    public void close() throws IOException {
      closed = true;
      socket.close();
      try {
        for (Thread thread : new Thread[] {reader, pinger, flooder}) {
          if (thread != null) {
            thread.join(10_000);
          }
        }
      } catch (InterruptedException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  // ================================================================ 3. pinging clients

  @Test
  void pingingClients() throws Exception {
    try (NodeProcess node = new NodeProcess()) {
      StormPeers peers = new StormPeers(node.bundle);
      try (LiveLink nodeLink = LiveLink.open(node.port, "127.201.0.1", peers, peers.genuine)) {
        System.out.printf("%n### Two light clients that ping as fast as they can%n%n");
        System.out.println(
            "| flooding clients | PINGs answered per second, both | own threads, cores together |"
                + " selector cores | node process cores | PING node link ms median / p95 / max"
                + " (lost) | load |");
        System.out.println("|---|---|---|---|---|---|---|");
        Thread.sleep(3_000);
        pingRow(node, nodeLink, List.of());
        try (LiveLink first = LiveLink.establish(node.port, "127.201.0.2", peers, null);
            LiveLink second = LiveLink.establish(node.port, "127.201.0.3", peers, null)) {
          first.flood();
          second.flood();
          Thread.sleep(5_000);
          pingRow(node, nodeLink, List.of(first, second));
          pingRow(node, nodeLink, List.of(first, second));
          for (LiveLink link : List.of(first, second)) {
            if (link.broken != null) {
              System.out.println("flooding link lost: " + link.broken);
            }
          }
        }
      }
    }
  }

  private static void pingRow(NodeProcess node, LiveLink nodeLink, List<LiveLink> flooding)
      throws Exception {
    long before = flooding.stream().mapToLong(link -> link.dialer.pongs).sum();
    node.command("mark");
    nodeLink.clear();
    Thread.sleep(WINDOW_SECONDS * 1_000L);
    Map<String, Double> stats = node.command("stats");
    long pongs = flooding.stream().mapToLong(link -> link.dialer.pongs).sum() - before;
    System.out.printf(
        "| %d | %.0f | %.2f | %.2f | %.2f | %s | %.1f |%n",
        flooding.size(),
        pongs / stats.get("wall"),
        stats.get("own") / stats.get("wall"),
        stats.get("selector") / stats.get("wall"),
        stats.get("process") / stats.get("wall"),
        nodeLink.summary(),
        stats.get("load"));
  }

  // ================================================================ 4. memory per link

  private static final int PADDED_SIGNATURE = 60_000;

  @Test
  void memoryPerLink() throws Exception {
    try (NodeProcess node = new NodeProcess()) {
      StormPeers peers = new StormPeers(node.bundle);
      Map<String, PeerSource> states = new LinkedHashMap<>();
      states.put("connected, nothing sent", () -> null);
      states.put(
          "hello sent, flight read, silent",
          () -> StormPeers.silentAfterOpening(peers.lightClient(1)));
      states.put("waits for the bundle, buffers full", () -> peers.fullBuffers(PADDED_SIGNATURE));
      System.out.printf("%n### Memory per half-open link%n%n");
      System.out.println(
          "| state of each link | half open at the measurement | heap KiB per link | heap MB for "
              + LINKS
              + " | direct MB, all | resident set growth MB |");
      System.out.println("|---|---|---|---|---|---|");
      for (var state : states.entrySet()) {
        hold(node, state.getValue(), 8).forEach(HandshakeStormMeasurement::closeQuietly);
        node.drain();
      }
      for (int round = 0; round < 2; round++) {
        for (var state : states.entrySet()) {
          Map<String, Double> before = node.command("mem");
          List<Socket> held = hold(node, state.getValue(), LINKS);
          Thread.sleep(1_000);
          Map<String, Double> with = node.command("mem");
          held.forEach(HandshakeStormMeasurement::closeQuietly);
          node.drain();
          double heap = with.get("heap") - before.get("heap");
          System.out.printf(
              "| %s | %.0f | %.1f | %.1f | %.1f | %.0f |%n",
              state.getKey(),
              with.get("halfOpen"),
              heap * 1024 / LINKS,
              heap,
              with.get("direct"),
              with.get("rss") - before.get("rss"));
        }
      }
    }
  }

  /** Connections in the state their peer leads them to, each from an address of its own. */
  private static List<Socket> hold(NodeProcess node, PeerSource source, int count)
      throws Exception {
    var pool = Executors.newFixedThreadPool(16);
    try {
      List<Future<Socket>> opening = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        String from = address(i + 1L);
        opening.add(
            pool.submit(
                () -> {
                  Socket socket = connect(node.port, from);
                  StormPeers.Peer peer = source.next();
                  if (peer != null) {
                    drive(socket, peer);
                  }
                  return socket;
                }));
      }
      List<Socket> held = new ArrayList<>();
      for (Future<Socket> socket : opening) {
        held.add(socket.get(30, TimeUnit.SECONDS));
      }
      return held;
    } finally {
      pool.shutdown();
    }
  }

  /** Lets the peer answer until the node has had nothing to say for a moment. */
  private static void drive(Socket socket, StormPeers.Peer peer) throws Exception {
    send(socket.getOutputStream(), peer.open());
    socket.setSoTimeout(700);
    try {
      while (true) {
        send(socket.getOutputStream(), peer.answer(read(socket)));
      }
    } catch (java.net.SocketTimeoutException e) {
      // the node waits
    }
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  // ================================================================ the node in its own JVM

  private static final class NodeProcess implements AutoCloseable {
    final int port;
    final byte[] bundle;
    private final Process process;
    private final PrintWriter commands;
    private final LinkedBlockingQueue<String> answers = new LinkedBlockingQueue<>();

    NodeProcess() throws Exception {
      Path log = Path.of("target", "handshake-storm-node.log");
      process =
          new ProcessBuilder(
                  System.getProperty("java.home") + File.separator + "bin/java",
                  "-Xmx512m",
                  "-cp",
                  System.getProperty("java.class.path"),
                  HandshakeStormMeasurement.class.getName())
              .redirectErrorStream(true)
              .start();
      commands = new PrintWriter(process.getOutputStream(), true, StandardCharsets.UTF_8);
      Thread drain =
          new Thread(
              () -> {
                try (var out =
                        new BufferedReader(
                            new InputStreamReader(
                                process.getInputStream(), StandardCharsets.UTF_8));
                    var writer = Files.newBufferedWriter(log)) {
                  for (String line = out.readLine(); line != null; line = out.readLine()) {
                    if (line.startsWith("@@ ")) {
                      answers.add(line.substring(3));
                    } else {
                      writer.write(line);
                      writer.newLine();
                    }
                  }
                } catch (IOException e) {
                  answers.add("failed " + e);
                }
              },
              "client-node-output");
      drain.setDaemon(true);
      drain.start();
      String[] ready = answer().split(" ");
      port = Integer.parseInt(ready[1]);
      bundle = HexFormat.of().parseHex(ready[2]);
    }

    private String answer() throws InterruptedException {
      String answer = answers.poll(60, TimeUnit.SECONDS);
      if (answer == null) {
        throw new IllegalStateException("the node does not answer");
      }
      return answer;
    }

    Map<String, Double> command(String command) throws InterruptedException {
      commands.println(command);
      Map<String, Double> values = new LinkedHashMap<>();
      for (String part : answer().split(" ")) {
        String[] pair = part.split("=");
        if (pair.length == 2) {
          values.put(pair[0], Double.parseDouble(pair[1]));
        }
      }
      return values;
    }

    /** Waits until no handshake is left and nothing is queued. */
    void drain() throws InterruptedException {
      for (int i = 0; i < 120; i++) {
        Thread.sleep(500);
        Map<String, Double> now = command("now");
        if (now.get("halfOpen") == 0 && now.get("waiting") == 0) {
          Thread.sleep(2_000);
          return;
        }
      }
      throw new IllegalStateException("the node does not come to rest");
    }

    @Override
    public void close() throws InterruptedException {
      commands.println("quit");
      if (!process.waitFor(20, TimeUnit.SECONDS)) {
        process.destroyForcibly();
      }
    }
  }

  /** The node under load: production links and limits, on the loopback only. */
  public static void main(String[] args) throws Exception {
    ByteBufferPool.init();
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(true);
    context.setSuiteRegistry(Protocol24Suites.registry());
    context.setNodePolicy(StormPeers.nodePolicy());
    OwnIdentity identity = StormPeers.ownIdentity();
    context.setOwnIdentity(identity);
    ConnectionHandler handler =
        new ConnectionHandler(
            context, false, ConnectionHandler.newInboundHandshakeLimiter(System::nanoTime));
    context.setConnectionHandler(handler);
    ServerSocketChannel server = ServerSocketChannel.open();
    server.configureBlocking(false);
    server.bind(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0));
    int port = ((InetSocketAddress) server.getLocalAddress()).getPort();
    context.setPort(port);
    handler.start();
    ConnectionHandler.selectorLock.lock();
    try {
      handler.addServerSocketChannel(server);
    } finally {
      ConnectionHandler.selectorLock.unlock();
    }
    while (handler.startedLinksV24() == null) {
      Thread.sleep(10);
    }
    Meter meter = new Meter(handler);
    meter.start();
    System.out.println(
        "@@ ready "
            + port
            + " "
            + HexFormat.of().formatHex(identity.speaker().orElseThrow().bundle().signedBundle()));
    var in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String line = in.readLine(); line != null && !line.equals("quit"); line = in.readLine()) {
      System.out.println("@@ " + meter.answer(line));
    }
    System.exit(0);
  }

  /** What the node uses, read inside its JVM. */
  private static final class Meter extends Thread {
    private final ConnectionHandler handler;
    private final ThreadPoolExecutor strangers;
    private final MemoryMXBean memory = ManagementFactory.getMemoryMXBean();
    private final OperatingSystemMXBean system =
        (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private volatile double waiting;
    private volatile double halfOpen;
    private volatile double sockets;
    private volatile double heap;
    private volatile double direct;
    private Map<String, Double> marked = Map.of();

    Meter(ConnectionHandler handler) throws ReflectiveOperationException {
      super("meter");
      setDaemon(true);
      this.handler = handler;
      Field workers = LinksV24.class.getDeclaredField("workers");
      workers.setAccessible(true);
      strangers = (ThreadPoolExecutor) workers.get(handler.startedLinksV24());
    }

    @Override
    public void run() {
      while (true) {
        waiting = Math.max(waiting, strangers.getQueue().size());
        halfOpen = Math.max(halfOpen, handler.getHalfOpenHandshakeCap().openHandles());
        sockets = Math.max(sockets, ConnectionHandler.selector.keys().size() - 1.0);
        heap = Math.max(heap, memory.getHeapMemoryUsage().getUsed() / 1048576.0);
        direct = Math.max(direct, directBytes() / 1048576.0);
        LockSupport.parkNanos(5_000_000);
      }
    }

    private static double directBytes() {
      return ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
          .filter(pool -> pool.getName().equals("direct"))
          .mapToDouble(BufferPoolMXBean::getMemoryUsed)
          .sum();
    }

    String answer(String command) throws Exception {
      Map<String, Double> values = new LinkedHashMap<>();
      switch (command) {
        case "mark" -> {
          marked = cpu();
          waiting = 0;
          halfOpen = 0;
          sockets = 0;
          heap = 0;
          direct = 0;
        }
        case "stats" -> {
          cpu().forEach((key, value) -> values.put(key, value - marked.getOrDefault(key, 0.0)));
          values.put("waiting", waiting);
          values.put("halfOpen", halfOpen);
          values.put("sockets", sockets);
          values.put("heap", heap);
          values.put("direct", direct);
          values.put("load", system.getSystemLoadAverage());
        }
        case "now" -> {
          values.put("waiting", (double) strangers.getQueue().size());
          values.put("halfOpen", (double) handler.getHalfOpenHandshakeCap().openHandles());
        }
        case "mem" -> {
          System.gc();
          Thread.sleep(200);
          System.gc();
          values.put("heap", memory.getHeapMemoryUsage().getUsed() / 1048576.0);
          values.put("direct", directBytes() / 1048576.0);
          values.put("halfOpen", (double) handler.getHalfOpenHandshakeCap().openHandles());
          values.put("rss", residentKiB() / 1024.0);
        }
        default -> throw new IllegalArgumentException(command);
      }
      StringBuilder answer = new StringBuilder("ok");
      values.forEach((key, value) -> answer.append(' ').append(key).append('=').append(value));
      return answer.toString();
    }

    /** CPU seconds so far by group of threads, the meter's own left out, and the wall clock. */
    private Map<String, Double> cpu() {
      Map<String, Double> groups = new LinkedHashMap<>();
      for (String group : new String[] {"selector", "strangers", "own", "timer"}) {
        groups.put(group, 0.0);
      }
      double measuring = 0;
      for (ThreadInfo thread : THREADS.getThreadInfo(THREADS.getAllThreadIds())) {
        if (thread == null) {
          continue;
        }
        double seconds = Math.max(0, THREADS.getThreadCpuTime(thread.getThreadId())) / 1e9;
        String name = thread.getThreadName();
        if (name.startsWith("link24-worker-")) {
          groups.merge("strangers", seconds, Double::sum);
        } else if (name.startsWith("link24-own-")) {
          groups.merge("own", seconds, Double::sum);
        } else if (name.startsWith("link24-timer-")) {
          groups.merge("timer", seconds, Double::sum);
        } else if (name.equals("IncomingHandler")) {
          groups.merge("selector", seconds, Double::sum);
        } else if (name.equals("meter") || name.equals("main")) {
          measuring += seconds;
        }
      }
      groups.put("process", system.getProcessCpuTime() / 1e9 - measuring);
      groups.put("wall", System.nanoTime() / 1e9);
      return groups;
    }

    private static long residentKiB() throws IOException {
      return Files.readAllLines(Path.of("/proc/self/status")).stream()
          .filter(line -> line.startsWith("VmRSS:"))
          .map(line -> Long.parseLong(line.replaceAll("\\D", "")))
          .findFirst()
          .orElse(0L);
    }
  }

  // ================================================================ output

  private static double quantile(long[] sorted, double q) {
    return sorted[(int) Math.min(sorted.length - 1, Math.round(q * sorted.length))];
  }

  private static String machine() {
    return "cores "
        + Runtime.getRuntime().availableProcessors()
        + ", Java "
        + System.getProperty("java.version")
        + ", "
        + load();
  }

  private static String load() {
    return String.format(
        "load %.2f", ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage());
  }
}
