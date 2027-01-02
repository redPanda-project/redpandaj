package im.redpanda.ops;

import im.redpanda.core.ServerContext;
import java.io.File;
import java.util.Arrays;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Settings {

  public static final int DEFAULT_PORT = 59558;
  public static int STD_PORT = 59558;

  /** Default for {@link #MIN_CONNECTIONS} when nothing is configured. */
  static final int DEFAULT_MIN_CONNECTIONS = 20;

  /**
   * How many connections a node tries to establish before {@code OutboundHandler.run()} stops
   * offering peers to the dial logic for this pass.
   *
   * <p>Overridable without rebuilding via the system property {@code redpanda.minConnections} or
   * the environment variable {@code REDPANDA_MIN_CONNECTIONS}, exactly like {@link #knownNodes}:
   * the property wins over the environment, and a blank or unparsable value falls back to the
   * default.
   *
   * <p>Configuring it is the coarse half of TD144; the fine half is that {@code OutboundHandler}
   * caps the effective minimum at the number of peers it could dial at all, so a network smaller
   * than this value does not leave every node permanently in "dial everything" mode.
   */
  public static int MIN_CONNECTIONS =
      parseMinConnections(
          System.getProperty("redpanda.minConnections", System.getenv("REDPANDA_MIN_CONNECTIONS")));

  /**
   * A blank value counts as "not configured" and is accepted silently, exactly as in {@link
   * #parseKnownNodes}; anything else that cannot be used is reported, since it is a configuration
   * mistake someone has to see. The message names both spellings because this method cannot tell
   * which of the two the value came from.
   */
  static int parseMinConnections(String configured) {
    if (configured == null || configured.isBlank()) {
      return DEFAULT_MIN_CONNECTIONS;
    }
    try {
      int parsed = Integer.parseInt(configured.trim());
      if (parsed < 1) {
        return warnInvalidMinConnections(configured, "expected at least 1");
      }
      return parsed;
    } catch (NumberFormatException e) {
      return warnInvalidMinConnections(configured, "expected a number");
    }
  }

  private static int warnInvalidMinConnections(String configured, String expectation) {
    System.err.println(
        "ignoring invalid minimum connection count '"
            + configured
            + "' (-Dredpanda.minConnections / REDPANDA_MIN_CONNECTIONS, "
            + expectation
            + "), using "
            + DEFAULT_MIN_CONNECTIONS);
    return DEFAULT_MIN_CONNECTIONS;
  }

  static final long DEFAULT_PEER_LIST_REQUEST_INTERVAL_MILLIS = 30_000L;

  private static final String PEER_LIST_REQUEST_INTERVAL_PROPERTY =
      "redpanda.peerListRequestIntervalMillis";

  /**
   * How often a node asks one of its peers for that peer's peer list ({@code RequestPeerListJob}).
   * Overridable without rebuilding via the system property {@code
   * redpanda.peerListRequestIntervalMillis}, given in milliseconds and meant for tests, so that a
   * local test network connects up quickly; a blank, unparsable or non-positive value falls back to
   * the default.
   */
  public static long readPeerListRequestIntervalMillis() {
    String configured = System.getProperty(PEER_LIST_REQUEST_INTERVAL_PROPERTY);
    if (configured == null || configured.isBlank()) {
      return DEFAULT_PEER_LIST_REQUEST_INTERVAL_MILLIS;
    }
    try {
      long parsed = Long.parseLong(configured.trim());
      if (parsed > 0) {
        return parsed;
      }
    } catch (NumberFormatException e) {
      // reported below, together with the non-positive case
    }
    System.err.println(
        "ignoring invalid peer list request interval '"
            + configured
            + "' (-D"
            + PEER_LIST_REQUEST_INTERVAL_PROPERTY
            + ", expected a positive number of milliseconds), using "
            + DEFAULT_PEER_LIST_REQUEST_INTERVAL_MILLIS);
    return DEFAULT_PEER_LIST_REQUEST_INTERVAL_MILLIS;
  }

  public static int MAX_CONNECTIONS = 50;

  /**
   * Runtime switch for protocol 24 (T218). On: the node speaks protocol 24 only. Off (the default):
   * protocol 23 only. There is no per-connection choice between the two.
   *
   * <p>On, the node creates and maintains its own identity anchor and key bundle and dials and
   * accepts protocol-24 links only, so it has no connection with a node or client that speaks
   * protocol 23. Without a crypto policy it neither dials nor accepts. Do not turn it on in
   * operation.
   *
   * <p>Set via the system property {@code redpanda.protocol24} or the environment variable {@code
   * REDPANDA_PROTOCOL24} ({@code true} or {@code false}), with the same precedence as {@link
   * #knownNodes}. Read it from {@code ServerContext}, not from here: the composition root hands it
   * over.
   */
  public static final boolean PROTOCOL_24 =
      parseProtocol24(
          System.getProperty("redpanda.protocol24", System.getenv("REDPANDA_PROTOCOL24")));

  /** A blank value counts as "not configured"; anything but true or false is reported and off. */
  static boolean parseProtocol24(String configured) {
    if (configured == null || configured.isBlank()) {
      return false;
    }
    String value = configured.trim();
    if (value.equalsIgnoreCase("true")) {
      return true;
    }
    if (!value.equalsIgnoreCase("false")) {
      System.err.println(
          "ignoring invalid protocol 24 switch '"
              + configured
              + "' (-Dredpanda.protocol24 / REDPANDA_PROTOCOL24, expected true or false),"
              + " leaving it off");
    }
    return false;
  }

  /**
   * Whether this node is to be hidden: it opens no listening socket and names port 0, so that
   * nobody has an address to dial. Only with {@link #PROTOCOL_24} on; without it the setting has no
   * effect.
   *
   * <p>Set via the system property {@code redpanda.hidden} or the environment variable {@code
   * REDPANDA_HIDDEN} ({@code 1} or {@code true}), with the same precedence as {@link #knownNodes}.
   */
  public static final boolean HIDDEN =
      parseHidden(System.getProperty("redpanda.hidden", System.getenv("REDPANDA_HIDDEN")));

  /** A blank value counts as "not configured"; an unknown one is reported and off. */
  static boolean parseHidden(String configured) {
    if (configured == null || configured.isBlank()) {
      return false;
    }
    String value = configured.trim();
    if (value.equals("1") || value.equalsIgnoreCase("true")) {
      return true;
    }
    if (!value.equals("0") && !value.equalsIgnoreCase("false")) {
      System.err.println(
          "ignoring invalid hidden setting '"
              + configured
              + "' (-Dredpanda.hidden / REDPANDA_HIDDEN, expected 1, 0, true or false),"
              + " leaving it off");
    }
    return false;
  }

  static final int MAX_NODES = 64;

  /**
   * More than one node only without hiding and with known nodes of one's own: several nodes at one
   * address do not belong into the public network. Otherwise the number is reported and counts as
   * 1.
   */
  static int nodesToStart(int nodes, boolean hidden, String[] knownNodes) {
    if (nodes == 1) {
      return 1;
    }
    String reason = null;
    if (hidden) {
      reason = "a hidden node runs alone";
    } else if (Arrays.stream(knownNodes).anyMatch(Settings::isDefaultKnownNode)) {
      reason =
          "several nodes need known nodes of their own, -Dredpanda.knownNodes / REDPANDA_KNOWN_NODES, without the public default ones";
    }
    if (reason == null) {
      return nodes;
    }
    System.err.println(
        "ignoring node count "
            + nodes
            + " (-Dredpanda.nodes / REDPANDA_NODES, "
            + reason
            + "), using 1");
    return 1;
  }

  /** By address, as another port there is the public network as well. */
  private static boolean isDefaultKnownNode(String entry) {
    return Arrays.stream(DEFAULT_KNOWN_NODES)
        .anyMatch(node -> entry.startsWith(node.substring(0, node.indexOf(':') + 1)));
  }

  /** A blank value counts as "not configured"; anything but 1 to 64 is reported and counts as 1. */
  static int parseNodes(String configured) {
    if (configured == null || configured.isBlank()) {
      return 1;
    }
    try {
      int parsed = Integer.parseInt(configured.trim());
      if (parsed >= 1 && parsed <= MAX_NODES) {
        return parsed;
      }
    } catch (NumberFormatException e) {
      // reported below, together with a number out of range
    }
    System.err.println(
        "ignoring invalid node count '"
            + configured
            + "' (-Dredpanda.nodes / REDPANDA_NODES, expected 1 to "
            + MAX_NODES
            + "), using 1");
    return 1;
  }

  /**
   * Path of a test root file for the crypto policy (T219), or null. Only looked at with {@link
   * #PROTOCOL_24} on and a build without an embedded root.
   *
   * <p>Set via the system property {@code redpanda.testRoot} or the environment variable {@code
   * REDPANDA_TEST_ROOT}, with the same precedence as {@link #knownNodes}.
   */
  public static final String TEST_ROOT =
      parseTestRoot(System.getProperty("redpanda.testRoot", System.getenv("REDPANDA_TEST_ROOT")));

  /** A blank value counts as "not configured". */
  static String parseTestRoot(String configured) {
    return configured == null || configured.isBlank() ? null : configured.trim();
  }

  /**
   * Hard ceiling for accepting inbound connections (T66), enforced in {@code
   * ConnectionHandler.setupAcceptedChannel} against the number of keys registered with the
   * selector, i.e. every socket the networking layer owns. Deliberately far above {@link
   * #MAX_CONNECTIONS} (4x): a light client is only recognizable once its handshake arrives, so an
   * accept-time check cannot tell a mobile client from a flood — a cap at {@code MAX_CONNECTIONS}
   * would reject legitimate clients on a busy node. Below this ceiling nothing is refused; at the
   * ceiling new accepts are closed immediately, which bounds the file descriptors and handshake
   * state an accept flood can pin.
   */
  public static int MAX_INBOUND_CONNECTIONS = 200;

  /**
   * As {@link #MAX_INBOUND_CONNECTIONS} with the protocol 24 switch on: a node there is linked to
   * all neighbours that have chosen it.
   */
  public static int MAX_INBOUND_CONNECTIONS_V24 = 400;

  public static long pingTimeout = 65L * 1000L; // time in ms
  public static int pingDelay = 1000; // time in ms
  public static int peerListRequestDelay = 60 * 60; // time in sec
  public static boolean seedNode;
  public static boolean loadUpdates;

  public static final String SAVE_DIR = "data";

  public static void init(ServerContext serverContext) {
    // the process has one jar: its first node decides for all
    if (serverContext.getGroup().first() != serverContext) {
      return;
    }
    File file = new File("redpanda.jar");
    if (!file.exists()) {
      System.out.println("No jar to update found, disable auto update");
      loadUpdates = false;

      if (isSeedSetup(serverContext.getPort())) {
        System.out.println("found compiled jar, this is a seed node");
        seedNode = true;
      }
    } else {
      loadUpdates = true;
    }
  }

  /**
   * Whether a node on {@code port} in this directory is a seed node: it has no jar to update, but a
   * compiled one, and listens on the default port.
   */
  public static boolean isSeedSetup(int port) {
    return !new File("redpanda.jar").exists()
        && new File("target/redpanda.jar").exists()
        && port == DEFAULT_PORT;
  }

  /**
   * {@code 127.0.0.1:59558} used to be part of this list and was removed: {@link #DEFAULT_PORT} is
   * 59558 as well, so every node that is started without an explicit configuration dials its own
   * listening port, accepts the connection and then carries the resulting loopback entry in its
   * peer list — where {@code handleRequestPeerList} gossips it on to everyone else. Measured on a
   * node bootstrapped from the testnet seeds: 82 of 278 peer-list entries were {@code 127.0.0.1}.
   * Nothing needs the default: every local topology (the mobile e2e suite, the emulator gate)
   * passes its loopback seeds explicitly via {@code REDPANDA_KNOWN_NODES} / {@code
   * -Dredpanda.knownNodes}, and for a hand-started local node the same one variable does the job.
   *
   * <p>The defaults are fixed IP literals (T158), so that bootstrapping does not depend on a DNS
   * record: two of the public testnet nodes, both on {@link #DEFAULT_PORT}. They only apply to a
   * node started without any configuration — every testnet node sets {@code REDPANDA_KNOWN_NODES}
   * explicitly. Host names stay valid there: they are resolved to IP literals when the seeds are
   * added to the peer list ({@code OutboundHandler.addKnownNodes}), which is what lets the peer
   * list recognise a seed as the same endpoint when that node also reaches us by address.
   */
  @SuppressWarnings("java:S1313") // deliberate: the bootstrap seeds are fixed addresses (T158)
  private static final String[] DEFAULT_KNOWN_NODES = {
    "5.75.137.166:59558", "46.224.156.238:59558"
  };

  /**
   * Upper bound on the peer list. Peer-list gossip is unauthenticated and we re-gossip what we
   * accept, so without a bound a single peer can grow every other node's list without limit. Well
   * above {@link #MAX_CONNECTIONS} so that bootstrapping keeps a healthy reserve of dialable
   * addresses; only the gossip ingest path is capped, connections we actually established are never
   * refused.
   */
  public static int MAX_PEERLIST_SIZE = 200;

  private static final Pattern IPV6_WITH_PORT = Pattern.compile("\\[[^\\]]+\\]:(\\d{1,5})");

  /**
   * Bootstrap peers as {@code host:port}. Overridable without rebuilding via the system property
   * {@code redpanda.knownNodes} (same key the E2E launcher uses) or the environment variable {@code
   * REDPANDA_KNOWN_NODES}, both as a comma-separated list; the property wins over the environment,
   * blank values fall back to the defaults. The literal value {@code none} (case-insensitive)
   * disables bootstrapping entirely — the node starts without any seed peers, which isolated test
   * setups rely on.
   *
   * <p>An IPv6 address is written in brackets and has {@link #DEFAULT_PORT}. With {@link
   * #PROTOCOL_24} on, {@code [address]:port} names another port; with it off such an entry is
   * ignored.
   */
  public static String[] knownNodes =
      parseKnownNodes(
          System.getProperty("redpanda.knownNodes", System.getenv("REDPANDA_KNOWN_NODES")));

  /**
   * How many nodes this process runs, for labs and tests only; see {@code docs/configuration.md}.
   *
   * <p>Set via the system property {@code redpanda.nodes} or the environment variable {@code
   * REDPANDA_NODES}, with the same precedence as {@link #knownNodes}, which has to be read before.
   */
  public static final int NODES =
      nodesToStart(
          parseNodes(System.getProperty("redpanda.nodes", System.getenv("REDPANDA_NODES"))),
          PROTOCOL_24 && HIDDEN,
          knownNodes);

  static final String NO_KNOWN_NODES = "none";

  static String[] parseKnownNodes(String configured) {
    return parseKnownNodes(configured, PROTOCOL_24);
  }

  /**
   * @param protocol24 whether a bracketed IPv6 address may name a port, as protocol 24 reads it
   */
  static String[] parseKnownNodes(String configured, boolean protocol24) {
    if (configured == null) {
      return DEFAULT_KNOWN_NODES.clone();
    }
    if (configured.trim().equalsIgnoreCase(NO_KNOWN_NODES)) {
      return new String[0];
    }
    String[] entries =
        Arrays.stream(configured.split(","))
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .filter(entry -> protocol24 && hasIpv6Port(entry) || isValidKnownNode(entry))
            .toArray(String[]::new);
    return entries.length == 0 ? DEFAULT_KNOWN_NODES.clone() : entries;
  }

  private static boolean hasIpv6Port(String entry) {
    Matcher matcher = IPV6_WITH_PORT.matcher(entry);
    if (!matcher.matches()) {
      return false;
    }
    int port = Integer.parseInt(matcher.group(1));
    return port >= 1 && port <= 65535;
  }

  /** Accepts {@code host:port} or a bracketed IPv6 literal, matching what reseeding can parse. */
  private static boolean isValidKnownNode(String entry) {
    if (entry.startsWith("[")) {
      if (entry.endsWith("]") && entry.length() > 2) {
        return true;
      }
      return warnInvalidKnownNode(entry);
    }
    String[] split = entry.split(":");
    if (split.length != 2 || split[0].isEmpty()) {
      return warnInvalidKnownNode(entry);
    }
    try {
      int port = Integer.parseInt(split[1]);
      if (port < 1 || port > 65535) {
        return warnInvalidKnownNode(entry);
      }
    } catch (NumberFormatException e) {
      return warnInvalidKnownNode(entry);
    }
    return true;
  }

  private static boolean warnInvalidKnownNode(String entry) {
    System.err.println("ignoring invalid known-node entry: '" + entry + "' (expected host:port)");
    return false;
  }

  /**
   * The configured seed pins, or null: the system property {@code redpanda.seedPins} or the
   * environment variable {@code REDPANDA_SEED_PINS}. A method, so that a node with the protocol 24
   * switch off reads neither.
   */
  public static String seedPins() {
    return System.getProperty("redpanda.seedPins", System.getenv("REDPANDA_SEED_PINS"));
  }

  public static int getStartPort() {
    return STD_PORT;
  }

  public static boolean isSeedNode() {
    return seedNode;
  }

  public static boolean isLoadUpdates() {
    return loadUpdates;
  }
}
