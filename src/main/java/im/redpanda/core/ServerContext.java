package im.redpanda.core;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.dht.KadStoreManager;
import im.redpanda.dht.RecordLookupCoalescer;
import im.redpanda.dht.SearchBlacklist;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhResolveCoalescer;
import im.redpanda.mailbox.OutboundService;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.ops.JobRegistry;
import im.redpanda.routing.GMStoreManager;
import im.redpanda.routing.RoutingState;
import im.redpanda.routing.SeenPackets;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.ConnectionHandler;
import im.redpanda.transport.OutboundHandler;
import im.redpanda.transport.PeerList;
import im.redpanda.transport.Saver;
import im.redpanda.transport.SeedPins;
import im.redpanda.updater.UpdateV2State;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class ServerContext {

  /** The nodes of this process, this one among them. */
  private final NodeGroup group;

  /** 0 for the first node of the process, then counted up; further nodes add it to their port. */
  @Setter(AccessLevel.NONE)
  private final int number;

  private int port;
  private LocalSettings localSettings;

  /** Whether this node runs protocol 24, see {@code Settings.PROTOCOL_24}; off unless set. */
  private boolean protocol24;

  /** With {@link #protocol24}: no listening socket, see {@code Settings.HIDDEN}. */
  private boolean hidden;

  /** This node's identity anchor and key bundle; only set with {@link #protocol24}. */
  private volatile OwnIdentity ownIdentity;

  /** The crypto policy in effect; only set with {@link #protocol24} and a trusted root. */
  private NodePolicy nodePolicy;

  /**
   * The one verifier of the key bundles of other nodes, which follows {@link #nodePolicy}; only
   * with such a policy.
   */
  @Setter(AccessLevel.NONE)
  @Getter(AccessLevel.NONE)
  private BundleVerifier bundleVerifier;

  /** Keeps what {@link #bundleVerifier} knows on disk; only set once the node has started it. */
  private volatile BundleCacheKeeper bundleCache;

  /**
   * Verifies updates of format v2; only {@link UpdateStartup} sets it, in a build with an embedded
   * root. With it the node takes updates in format v2 only.
   */
  private volatile UpdateVerifier updateVerifier;

  /** What the exchange of update format v2 remembers for this node. */
  private final UpdateV2State updateV2State = new UpdateV2State();

  /** The fingerprints expected at pinned addresses; only set with {@link #protocol24}. */
  private SeedPins seedPins = SeedPins.NONE;

  /** The suites of protocol 24; set together with {@link #nodePolicy}. */
  private SuiteRegistry suiteRegistry;

  private final KadStoreManager kadStoreManager = new KadStoreManager(this);

  /**
   * The jobs running for this node. Instance state since T118: the map used to be a static on
   * {@code Job}, shared by every {@code ServerContext} in the JVM.
   */
  private final JobRegistry jobRegistry = new JobRegistry();

  /** T162: coalesces and briefly caches this node's MS02b OH host lookups. */
  private final OhResolveCoalescer ohResolveCoalescer = new OhResolveCoalescer();

  /** T162/N5: merges this node's channel-record lookups that wait for the same search. */
  private final RecordLookupCoalescer recordLookupCoalescer = new RecordLookupCoalescer();

  /** The onion packets and layers this node has seen. */
  private final SeenPackets seenPackets = new SeenPackets();

  /** Sees the plaintext of every onion layer this node opens; for tests, nothing otherwise. */
  private volatile Consumer<byte[]> openedLayers = layer -> {};

  /** The garlic messages this node has seen. */
  private final GMStoreManager gmStoreManager = new GMStoreManager();

  /** The rate limits and counters of this node's routing. */
  private final RoutingState routingState = new RoutingState();

  /** The keys this node has searched recently. */
  private final SearchBlacklist searchBlacklist = new SearchBlacklist();

  /** Serializes the writes of this node's peers file. */
  private final Object peersFileLock = new Object();

  /** Serializes the writes of this node's graph file, also when its store or graph is replaced. */
  private final Object graphFileLock = new Object();

  private PeerList peerList = new PeerList();
  private NodeStore nodeStore;
  private Node node;
  private NodeId nodeId;

  /** With {@link #protocol24}: the own id, once the identity has been loaded. */
  @Setter(AccessLevel.NONE)
  @Getter(AccessLevel.NONE)
  private volatile KademliaId ownNodeIdV24;

  /**
   * This node's own Kademlia identity: the 20-byte id of {@link #nodeId}, i.e. the DHT address
   * other nodes route to and the value this node announces in the handshake.
   *
   * <p>With {@link #protocol24} it is the start of the fingerprint of {@link #ownIdentity} instead,
   * and {@code null} until that identity is loaded: callers have to cope with "not yet".
   *
   * <p>This used to be called {@code nonce}, which was a misnomer -- it is a stable identity, not a
   * per-message random value. The rename (T113) is code-level only; nothing on the wire or in
   * persisted node state carries the name (the handshake sends the raw 20 bytes, and {@code
   * LocalSettings} persists the identity as {@code NodeId}, not as this value).
   *
   * <p><b>Derived, not stored (T118 / TD146).</b> It used to be a second field that {@code
   * setNodeId} did not keep in sync -- an invariant held by convention, not by code. All three
   * writers (this class, {@code App#main}, {@code TestNodeLauncher}) set it from {@code
   * getNodeId().getKademliaId()} in the statement right after {@code setNodeId}, so deriving it
   * produces the same value at every read while making a later {@code setNodeId} take effect
   * instead of silently drifting. {@code NodeId.getKademliaId()} caches, so this stays a field read
   * after the first call. A context without a {@code nodeId} yields {@code null}, exactly as the
   * uninitialised field did.
   */
  public KademliaId getOwnNodeId() {
    if (!protocol24) {
      return nodeId == null ? null : nodeId.getKademliaId();
    }
    KademliaId own = ownNodeIdV24;
    OwnIdentity identity = ownIdentity;
    if (own == null && identity != null) {
      // kept: the fingerprint does not change, also while there is no valid bundle
      own =
          identity
              .speaker()
              .map(speaker -> KademliaId.fromFingerprint(speaker.fingerprint()))
              .orElse(null);
      ownNodeIdV24 = own;
    }
    return own;
  }

  private ConnectionHandler connectionHandler;

  /** Dials the connections of this node; {@link Server} sets the one it starts. */
  private OutboundHandler outboundHandler;

  public synchronized OutboundHandler getOutboundHandler() {
    if (outboundHandler == null) {
      outboundHandler = new OutboundHandler(this);
    }
    return outboundHandler;
  }

  /** Whether a connection from outside has reached this node; the console shows it. */
  private volatile boolean natOpen;

  @Getter(AccessLevel.NONE)
  private final AtomicInteger inBytes = new AtomicInteger();

  @Getter(AccessLevel.NONE)
  private final AtomicInteger outBytes = new AtomicInteger();

  public int getInBytes() {
    return inBytes.get();
  }

  public void addInBytes(int bytes) {
    inBytes.addAndGet(bytes);
  }

  public int getOutBytes() {
    return outBytes.get();
  }

  public void addOutBytes(int bytes) {
    outBytes.addAndGet(bytes);
  }

  private OutboundService outboundService;
  private OutboundStore outboundStore;

  /** Built at the first call, once the policy and the suites are set; null without them. */
  public synchronized BundleVerifier getBundleVerifier() {
    if (bundleVerifier == null && nodePolicy != null && suiteRegistry != null) {
      bundleVerifier =
          new BundleVerifier(
              suiteRegistry, () -> System.currentTimeMillis() / 1000, nodePolicy.view());
    }
    return bundleVerifier;
  }

  /** A node alone in its process, or the first one of several. */
  public ServerContext() {
    group = new NodeGroup(this);
    number = 0;
  }

  /** A further node in the process of {@code first}. */
  public ServerContext(ServerContext first) {
    group = first.group;
    number = group.nextNumber();
  }

  /**
   * The settings which hold what is recorded about the jar and the apk of this process: those of
   * its first node.
   */
  public LocalSettings getUpdateSettings() {
    return group.first().getLocalSettings();
  }

  /** Saves {@link #getUpdateSettings()} under the port of the node they belong to. */
  public void saveUpdateSettings() {
    ServerContext first = group.first();
    first.getLocalSettings().save(first.getPort());
  }

  /** The name of this node's peers file; the port tells further nodes of a process apart. */
  public String getPeersFileName() {
    return this == group.first() ? Saver.PEERS_FILE : "peers" + port + ".json";
  }

  public static ServerContext buildDefaultServerContext() {
    ServerContext serverContext = new ServerContext();
    serverContext.setPort(-1);
    serverContext.setLocalSettings(new LocalSettings());
    serverContext.setNodeId(serverContext.getLocalSettings().getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithMemoryCacheOnly(serverContext));
    return serverContext;
  }
}
