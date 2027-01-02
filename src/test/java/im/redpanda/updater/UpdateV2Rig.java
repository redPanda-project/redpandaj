package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateSigning;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.ByteBufferPool;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * Nodes that exchange updates in one JVM, without sockets traffic: what one queues for a peer is
 * handed to the other one's command loop. TEST ROOTS ONLY.
 */
final class UpdateV2Rig implements AutoCloseable {

  /** The timestamp of the signed updates: recent, and behind the files the offering node holds. */
  static final long TS = System.currentTimeMillis() - 60_000;

  static final int PROFILE = TestRoots.TESTNET.profileId();
  static final byte[] NEW_JAR = "the new jar".getBytes(StandardCharsets.UTF_8);
  static final byte[] OLD_JAR = "the old jar".getBytes(StandardCharsets.UTF_8);
  static final byte[] NEW_APK = "the new apk".getBytes(StandardCharsets.UTF_8);

  /** Signing with SLH-DSA takes seconds: once per statement and root for the whole test run. */
  private static final Map<String, UpdateRecord> SIGNED = new ConcurrentHashMap<>();

  /**
   * The settings file of a node is named by its port and lies in the working directory that test
   * JVMs share; nothing listens on these.
   */
  private static final int PORT_BASE = (int) ProcessHandle.current().pid() * 10;

  final List<Node> nodes = new ArrayList<>();
  final CountDownLatch restart = new CountDownLatch(1);
  private final File directory;
  private final Executor poolBefore = UpdateTransfer.updateTaskPool;
  private final long holdBefore = UpdateTransfer.downloadHoldMillis;
  private final long uploadHoldBefore = UpdateTransfer.uploadHoldMillis;
  private final boolean loadUpdatesBefore = Settings.loadUpdates;
  private final long restartDelayBefore = UpdateTransfer.restartDelayMillis;

  /** Tasks run on the calling thread and a request is not waited for. */
  UpdateV2Rig(File directory) {
    this.directory = directory;
    UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
    UpdateTransfer.downloadHoldMillis = 0;
    UpdateTransfer.restartAction = restart::countDown;
    // on the installing thread: once an install has returned, a restart has happened or never will
    UpdateTransfer.restartDelayMillis = 0;
    Settings.loadUpdates = true;
    ByteBufferPool.init();
  }

  static UpdateRecord record(Artifact artifact, long timestamp, byte[] file) {
    return record(artifact, timestamp, file, TestRoots.TESTNET);
  }

  static UpdateRecord record(
      Artifact artifact, long timestamp, byte[] file, TestRoots.TestRoot root) {
    String key = artifact + "/" + timestamp + "/" + root.profileId() + "/" + Arrays.hashCode(file);
    return SIGNED.computeIfAbsent(
        key,
        unused -> {
          PolicySigning.RootKeys keys =
              new PolicySigning.RootKeys(
                  root.profileId(),
                  root.privateKeys().values().stream().map(k -> k.bytes()).toList(),
                  root.encodedPublicKeys());
          UpdateSigning.Signed signed =
              UpdateSigning.sign(Protocol24Suites.registry(), artifact, timestamp, file, keys);
          return new UpdateRecord(
              root.profileId(), timestamp, signed.statement().digest(), signed.signatureBlock());
        });
  }

  static Optional<TrustedRoot> testRoot() {
    return Optional.of(new TrustedRoot(TestRoots.TESTNET.profile(), 1, new byte[1]));
  }

  Node node(String name, boolean version2) throws IOException {
    Node node =
        new Node(
            new File(directory, name),
            PORT_BASE + nodes.size(),
            ServerContext.buildDefaultServerContext(),
            version2);
    nodes.add(node);
    return node;
  }

  /** A further node in the process of {@code first}, with the same jar and apk. */
  Node sibling(Node first) throws IOException {
    ServerContext context = new ServerContext(first.context);
    context.setLocalSettings(new LocalSettings());
    context.setNodeId(context.getLocalSettings().getMyIdentity());
    context.setNodeStore(NodeStore.buildWithMemoryCacheOnly(context));
    Node node = new Node(first.jar.getParentFile(), PORT_BASE + nodes.size(), context, true);
    nodes.add(node);
    return node;
  }

  /** A node holding the new jar and apk with their v2 signatures. */
  Node publisher(String name) throws IOException {
    Node node = node(name, true);
    node.write(node.jar, NEW_JAR, TS - 1_000);
    node.write(node.apk, NEW_APK, TS - 1_000);
    node.context.getLocalSettings().setUpdateV2(record(Artifact.NODE_JAR, TS, NEW_JAR));
    node.context.getLocalSettings().setUpdateAndroidV2(record(Artifact.APK, TS, NEW_APK));
    return node;
  }

  /** A node that runs an older jar and holds no apk. */
  Node receiver(String name) throws IOException {
    Node node = node(name, true);
    node.write(node.jar, OLD_JAR, TS - 100_000);
    return node;
  }

  boolean awaitRestart() throws InterruptedException {
    return restart.await(10, TimeUnit.SECONDS);
  }

  @Override
  public void close() throws IOException {
    for (Node node : nodes) {
      for (Link link : node.links.values()) {
        link.channel.close();
      }
      im.redpanda.core.LocalSettings.settingsFile(node.context.getPort()).delete();
    }
    System.clearProperty(UpdateTransfer.JAR_PATH_PROPERTY);
    System.clearProperty(UpdateTransfer.APK_PATH_PROPERTY);
    System.clearProperty(UpdateTransfer.INSTALL_PATH_PROPERTY);
    UpdateTransfer.updateTaskPool = poolBefore;
    UpdateTransfer.downloadHoldMillis = holdBefore;
    UpdateTransfer.uploadHoldMillis = uploadHoldBefore;
    UpdateTransfer.restartDelayMillis = restartDelayBefore;
    // never System.exit: a straggling restart must not end the test JVM
    UpdateTransfer.restartAction = () -> {};
    Updater.resetPublicUpdaterKeyForTests();
    Settings.loadUpdates = loadUpdatesBefore;
  }

  /** One connection of a node: the peer object with its buffers. */
  static final class Link {
    final Peer peer;
    SocketChannel channel;
    final ByteBuffer read = ByteBuffer.allocate(256 * 1024);

    private Link(Peer peer) {
      this.peer = peer;
    }
  }

  static final class Node {
    final ServerContext context;
    final File jar;
    final File apk;
    final File install;
    private final Map<Peer, Link> links = new HashMap<>();
    private final InboundCommandProcessor processor;

    private Node(File directory, int port, ServerContext context, boolean version2)
        throws IOException {
      Files.createDirectories(directory.toPath());
      jar = new File(directory, "redpanda.jar");
      apk = new File(directory, "android.apk");
      install = new File(directory, "update");
      this.context = context;
      context.setPort(port);
      if (version2) {
        UpdateStartup.start(context, testRoot());
      }
      processor = new InboundCommandProcessor(context);
    }

    void write(File file, byte[] content, long modified) throws IOException {
      Files.write(file.toPath(), content);
      Files.setLastModifiedTime(file.toPath(), FileTime.fromMillis(modified));
    }

    /** Points the update paths, which are settings of the JVM, at this node. */
    void use() {
      System.setProperty(UpdateTransfer.JAR_PATH_PROPERTY, jar.getAbsolutePath());
      System.setProperty(UpdateTransfer.APK_PATH_PROPERTY, apk.getAbsolutePath());
      System.setProperty(UpdateTransfer.INSTALL_PATH_PROPERTY, install.getAbsolutePath());
    }

    Peer connect() throws IOException {
      Peer peer = new Peer("127.0.0.1", 1234, new NodeId());
      reconnect(peer);
      return peer;
    }

    /** A new socket channel for the peer, with empty buffers. */
    void reconnect(Peer peer) throws IOException {
      Link link = new Link(peer);
      link.channel = SocketChannel.open();
      peer.setSocketChannel(link.channel);
      peer.setConnected(true);
      PeerTestSupport.initWriteBuffer(peer, 1024 * 1024);
      links.put(peer, link);
    }

    /** What is queued for the peer, taken out of its write buffer. */
    byte[] sent(Peer peer) {
      ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
      if (buffer == null) {
        return new byte[0];
      }
      byte[] bytes = Arrays.copyOf(buffer.array(), buffer.position());
      buffer.clear();
      return bytes;
    }

    /**
     * Runs the command loop over the bytes, behind what is left of earlier ones.
     *
     * @return the bytes not consumed yet
     */
    int receive(Peer from, byte[] bytes) {
      use();
      Link link = links.get(from);
      link.read.put(bytes);
      processor.loopCommands(from, link.read, true);
      return link.read.position();
    }

    int receive(Peer from, ByteBuffer frame) {
      return receive(from, Arrays.copyOfRange(frame.array(), frame.position(), frame.limit()));
    }
  }

  /** Both ends of one connection between two nodes. */
  record Wire(Node left, Peer atLeft, Node right, Peer atRight) {
    static Wire between(Node left, Node right) throws IOException {
      return new Wire(left, left.connect(), right, right.connect());
    }

    /**
     * Hands what the left node queued to the right one with a PING behind it, and checks that every
     * byte of it was consumed: the PONG answers the PING.
     *
     * @return the bytes handed over
     */
    byte[] toRight() {
      return hand(left, atLeft, right, atRight);
    }

    byte[] toLeft() {
      return hand(right, atRight, left, atLeft);
    }

    private static byte[] hand(Node from, Peer atFrom, Node to, Peer atTo) {
      byte[] bytes = from.sent(atFrom);
      ByteBuffer replies = PeerTestSupport.writeBuffer(atTo);
      int before = replies.position();
      byte[] withPing = Arrays.copyOf(bytes, bytes.length + 1);
      withPing[bytes.length] = Command.PING;
      assertThat(to.receive(atTo, withPing)).isZero();
      assertThat(atTo.isConnected()).isTrue();
      // the PONG is the last thing queued; take it out again
      int after = PeerTestSupport.writeBuffer(atTo).position();
      assertThat(after).isGreaterThan(before);
      assertThat(PeerTestSupport.writeBuffer(atTo).get(after - 1)).isEqualTo(Command.PONG);
      PeerTestSupport.writeBuffer(atTo).position(after - 1);
      return bytes;
    }
  }
}
