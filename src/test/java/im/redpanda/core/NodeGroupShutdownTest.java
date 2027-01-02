package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundStore;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Peer;
import im.redpanda.transport.Saver;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The shutdown of a process with several nodes saves every node which has started. */
class NodeGroupShutdownTest {

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private static final int PORT = 59741;

  @TempDir static Path peersDir;
  private static String previousPeersDir;

  private final CountDownLatch release = new CountDownLatch(1);
  private final List<String> warnings = new CopyOnWriteArrayList<>();
  private final List<ServerContext> nodes = new ArrayList<>();
  private volatile boolean hang;
  private volatile boolean fail;
  private AbstractAppender appender;

  @BeforeAll
  static void usePrivatePeersDir() {
    previousPeersDir = System.setProperty(Saver.PEERS_DIR_PROPERTY, peersDir.toString());
  }

  @AfterAll
  static void restorePreviousPeersDir() {
    if (previousPeersDir == null) {
      System.clearProperty(Saver.PEERS_DIR_PROPERTY);
    } else {
      System.setProperty(Saver.PEERS_DIR_PROPERTY, previousPeersDir);
    }
  }

  @BeforeEach
  void setUp() throws IOException {
    deleteFiles();
    Server.setShuttingDown(false);
    appender =
        new AbstractAppender("NodeGroupShutdownTest", null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
              warnings.add(event.getMessage().getFormattedMessage());
            }
          }
        };
    appender.start();
    ((Logger) LogManager.getLogger(Server.class)).addAppender(appender);
  }

  @AfterEach
  void tearDown() throws Exception {
    release.countDown();
    for (Thread thread : Thread.getAllStackTraces().keySet()) {
      if (thread.getName().startsWith("shutdown-persist")) {
        thread.join(30_000);
      }
    }
    Server.shutdownBudgetMillis = 8_000;
    Server.setShuttingDown(false);
    ((Logger) LogManager.getLogger(Server.class)).removeAppender(appender);
    nodes.forEach(node -> node.getNodeStore().close());
    deleteFiles();
  }

  private static void deleteFiles() throws IOException {
    Files.createDirectories(Path.of("data"));
    for (int port = PORT; port < PORT + 3; port++) {
      Files.deleteIfExists(LocalSettings.settingsFile(port).toPath());
      Files.deleteIfExists(Path.of("data/nodecache" + port + ".mapdb"));
      Files.deleteIfExists(Path.of("data/nodeGraph" + port + ".json"));
      Files.deleteIfExists(Path.of("data/outbound_v2_" + port + ".mapdb"));
    }
    Files.deleteIfExists(peersDir.resolve("peers.json"));
    Files.deleteIfExists(peersDir.resolve("peers" + (PORT + 1) + ".json"));
  }

  /** Node {@code index}, the first one or a further one of the process of the first. */
  private ServerContext node(int index, LocalSettings settings) {
    return setUp(
        index == 0 ? new ServerContext() : new ServerContext(nodes.get(0)), index, settings);
  }

  private ServerContext setUp(ServerContext node, int index, LocalSettings settings) {
    node.setPort(PORT + index);
    node.setLocalSettings(settings);
    node.setNodeId(settings.getMyIdentity());
    node.setNodeStore(NodeStore.buildWithDiskCache(node));
    Peer peer = new Peer("10.0.0." + (index + 1), 1000 + index);
    peer.setNodeId(new NodeId());
    node.getPeerList().add(peer);
    nodes.add(node);
    return node;
  }

  /** Settings whose save hangs or fails once when asked to. */
  private LocalSettings troubled() {
    return new LocalSettings() {
      @Override
      public synchronized void save(int port) {
        if (hang) {
          try {
            release.await(60, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        if (fail) {
          fail = false;
          throw new IllegalStateException("save failed on purpose");
        }
        super.save(port);
      }
    };
  }

  private static OhId ohId(int index) {
    byte[] id = new byte[OhId.GARLIC_BYTES];
    id[0] = (byte) (index + 1);
    return OhId.fromBytes(id);
  }

  @Test
  void everyStartedNodeIsSavedAndNoOther() throws IOException {
    ServerContext first = node(0, new LocalSettings());
    ServerContext second = node(1, new LocalSettings());
    ServerContext starting = node(2, new LocalSettings());
    assertThat(first.getGroup().started(first)).isTrue();
    assertThat(second.getGroup().started(second)).isFalse();
    List<KademliaId> graphNodes = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      ServerContext node = nodes.get(i);
      Node inGraph = new Node(node, new NodeId());
      node.getNodeStore().getNodeGraph().addVertex(inGraph);
      graphNodes.add(inGraph.getNodeId().getKademliaId());
      OutboundStore store = OutboundStore.forContext(node);
      node.setOutboundStore(store);
      store.handles().put(ohId(i), new HandleRecord(new byte[32], 1L, Long.MAX_VALUE));
      store
          .mailbox()
          .addMessage(
              ohId(i), MailItem.newBuilder().setPayload(ByteString.copyFromUtf8("kept")).build());
    }

    Server.shutdown(second);

    for (int i = 0; i < 2; i++) {
      assertThat(LocalSettings.settingsFile(PORT + i)).exists();
      assertThat(Files.readString(Path.of("data/nodeGraph" + (PORT + i) + ".json"))).isNotBlank();
      OutboundStore reopened = OutboundStore.forContext(nodes.get(i));
      assertThat(reopened.mailbox().fetchMessages(ohId(i), 10)).hasSize(1);
      reopened.close();
      NodeStore store = NodeStore.buildWithDiskCache(nodes.get(i));
      assertThat(store.get(graphNodes.get(i))).isNotNull();
      store.close();
    }
    assertThat(peersDir.resolve("peers.json"))
        .content()
        .contains("10.0.0.1")
        .doesNotContain("10.0.0.2");
    assertThat(peersDir.resolve("peers" + (PORT + 1) + ".json"))
        .content()
        .contains("10.0.0.2")
        .doesNotContain("10.0.0.1");
    assertThat(starting.getPeersFileName()).isEqualTo("peers" + (PORT + 2) + ".json");
    assertThat(LocalSettings.settingsFile(PORT + 2)).doesNotExist();
    assertThat(warnings).isEmpty();
  }

  /** Each node has graph and peers files of its own, and a lock of its own for each. */
  @Test
  void aNodeWhoseGraphWriteHangsKeepsNoOtherFromClosing() {
    ServerContext first = node(0, new LocalSettings());
    ServerContext second = startedWithMailbox(first);
    ReentrantReadWriteLock graphLock =
        (ReentrantReadWriteLock) first.getNodeStore().getReadWriteLock();
    Lock held = graphLock.writeLock();
    Server.shutdownBudgetMillis = 3_000;
    held.lock();
    try {
      Thread save = Thread.ofPlatform().start(first.getNodeStore()::saveGraph);
      await(() -> graphLock.hasQueuedThread(save));
      Server.shutdown(first);

      assertStoresClosed(second);
    } finally {
      held.unlock();
    }
  }

  @Test
  void theFileOfAClearedGraphIsWrittenAfterTheOneBefore() throws Exception {
    NodeStore store = node(0, new LocalSettings()).getNodeStore();
    ReentrantReadWriteLock graphLock = (ReentrantReadWriteLock) store.getReadWriteLock();
    Thread before = Thread.ofPlatform().unstarted(store::saveGraph);
    Thread after = Thread.ofPlatform().unstarted(store::saveGraph);
    graphLock.writeLock().lock();
    try {
      before.start();
      await(() -> graphLock.hasQueuedThread(before));
      store.clearGraph();
      after.start();

      await(() -> after.getState() == Thread.State.BLOCKED);
    } finally {
      graphLock.writeLock().unlock();
    }
    before.join();
    after.join();
  }

  @Test
  void aNodeWhosePeersWriteHangsKeepsNoOtherFromClosing() {
    ServerContext first = node(0, new LocalSettings());
    ServerContext second = startedWithMailbox(first);
    Server.shutdownBudgetMillis = 3_000;

    synchronized (first.getPeersFileLock()) {
      Server.shutdown(first);

      assertStoresClosed(second);
    }
  }

  private ServerContext startedWithMailbox(ServerContext first) {
    ServerContext second = node(1, new LocalSettings());
    first.getGroup().started(first);
    second.getGroup().started(second);
    second.setOutboundStore(OutboundStore.forContext(second));
    return second;
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("waited for too long").isLessThan(deadline);
      Thread.onSpinWait();
    }
  }

  /** A store that is still open holds the lock of its file. */
  private static void assertStoresClosed(ServerContext node) {
    assertThat(isClosed(node.getNodeStore())).isTrue();
    OutboundStore.forContext(node).close();
  }

  @Test
  void aNodeWhichStartsAfterACompletedShutdownIsSavedByTheNextCall() {
    ServerContext first = node(0, new LocalSettings());
    ServerContext second = node(1, new LocalSettings());
    first.getGroup().started(first);
    Server.shutdown(first);
    assertThat(LocalSettings.settingsFile(PORT + 1)).doesNotExist();

    second.getGroup().started(second);
    Server.shutdown(first);

    assertThat(LocalSettings.settingsFile(PORT + 1)).exists();
  }

  @Test
  void aThrowBetweenTheStepsFailsTheAttempt() {
    ServerContext first = node(0, new LocalSettings());
    AtomicBoolean broken = new AtomicBoolean(true);
    ServerContext second =
        setUp(
            new ServerContext(first) {
              @Override
              public BundleCacheKeeper getBundleCache() {
                if (broken.getAndSet(false)) {
                  throw new IllegalStateException("broken on purpose");
                }
                return null;
              }
            },
            1,
            new LocalSettings());
    first.getGroup().started(first);
    second.getGroup().started(second);
    NodeStore store = second.getNodeStore();

    assertThatThrownBy(() -> Server.shutdown(first)).isInstanceOf(IllegalStateException.class);
    assertThat(isClosed(store)).isFalse();

    Server.shutdown(first);

    assertThat(isClosed(store)).isTrue();
  }

  private static boolean isClosed(NodeStore store) {
    try {
      java.lang.reflect.Method method = NodeStore.class.getDeclaredMethod("isClosed");
      method.setAccessible(true);
      return (boolean) method.invoke(store);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError(e);
    }
  }

  @Test
  void aNodeReadsTheFileOfItsOwnPeers() {
    ServerContext first = node(0, new LocalSettings());
    ServerContext second = node(1, new LocalSettings());
    Saver.savePeers(second);
    Saver.savePeers(first);
    ServerContext again = new ServerContext(first);
    again.setPort(PORT + 1);

    assertThat(Saver.restorePeers(again)).isEqualTo(1);

    assertThat(again.getPeerList().snapshot()).extracting(Peer::getIp).containsExactly("10.0.0.2");
  }

  @Test
  void aFailingNodeKeepsNoOtherFromBeingSavedAndTheNextCallTriesAgain() {
    ServerContext first = node(0, troubled());
    ServerContext second = node(1, new LocalSettings());
    first.getGroup().started(first);
    second.getGroup().started(second);
    fail = true;

    assertThatThrownBy(() -> Server.shutdown(first)).isInstanceOf(IllegalStateException.class);

    assertThat(LocalSettings.settingsFile(PORT)).doesNotExist();
    assertThat(LocalSettings.settingsFile(PORT + 1)).exists();
    assertThat(warnings)
        .containsExactly("shutdown step 'local settings of the node on port " + PORT + "' failed");

    Server.shutdown(second);

    assertThat(LocalSettings.settingsFile(PORT)).exists();
  }

  @Test
  void aHangingNodeIsNamedAndTheOthersAreSavedMeanwhile() {
    ServerContext first = node(0, troubled());
    ServerContext second = node(1, new LocalSettings());
    first.getGroup().started(first);
    second.getGroup().started(second);
    Server.shutdownBudgetMillis = 3_000;
    hang = true;

    Server.shutdown(first);

    assertThat(LocalSettings.settingsFile(PORT + 1)).exists();
    assertThat(warnings)
        .containsExactly(
            "shutdown not finished within 3000 ms, giving up on step 'local settings of the node"
                + " on port "
                + PORT
                + "'");
  }
}
