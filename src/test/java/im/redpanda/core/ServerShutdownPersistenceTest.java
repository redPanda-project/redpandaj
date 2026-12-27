package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.routing.graph.Node;
import im.redpanda.routing.graph.NodeStore;
import im.redpanda.transport.Saver;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** T237: what the node knows at shutdown is still there after the restart. */
class ServerShutdownPersistenceTest {

  /** Unique to this class: the file names are derived from it and the forks share a CWD. */
  private static final int PORT = 59719;

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  @TempDir static Path peersDir;
  private static String previousPeersDir;

  private ServerContext serverContext;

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
    serverContext = new ServerContext();
    serverContext.setPort(PORT);
    serverContext.setLocalSettings(new LocalSettings());
    serverContext.setNodeId(serverContext.getLocalSettings().getMyIdentity());
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
  }

  @AfterEach
  void tearDown() throws IOException {
    serverContext.getNodeStore().close();
    Server.setShuttingDown(false);
    deleteFiles();
  }

  private static void deleteFiles() throws IOException {
    Files.createDirectories(Path.of("data"));
    Files.deleteIfExists(Path.of("data/nodecache" + PORT + ".mapdb"));
    Files.deleteIfExists(LocalSettings.settingsFile(PORT).toPath());
    Files.deleteIfExists(Path.of("data/nodeGraph" + PORT + ".json"));
  }

  @Test
  void theBundleCacheIsSavedAtShutdown(@TempDir File directory) throws Exception {
    TestSpeakers speakers = new TestSpeakers();
    BundleVerifier verifier = speakers.verifier();
    KeyBundleCacheFile file = new KeyBundleCacheFile(directory, PORT);
    BundleCacheKeeper cache = new BundleCacheKeeper(verifier, file);
    cache.restore();
    verifier.verify(speakers.node().speaker().bundle().signedBundle());
    serverContext.setBundleCache(cache);

    Server.shutdown(serverContext);

    assertThat(file.load().entries()).hasSize(1);
  }

  @Test
  void anEntryWrittenAfterTheLastSaveSurvivesTheShutdown() {
    serverContext.getNodeStore().saveToDisk();
    KademliaId id = new Node(serverContext, new NodeId()).getNodeId().getKademliaId();

    Server.shutdown(serverContext);

    try (Reopened reopened = new Reopened()) {
      assertThat(reopened.store.get(id)).isNotNull();
    }
  }

  /** The peers are restored late in the start-up; a shutdown before that must leave the file. */
  @Test
  void aShutdownBeforeThePeersWereRestoredKeepsThePeersFile() throws IOException {
    Path peersFile = peersDir.resolve("peers.json");
    Files.writeString(peersFile, "the peers of the last run");
    serverContext.getPeerList().setRestorePending(true);

    Server.shutdown(serverContext);

    assertThat(peersFile).hasContent("the peers of the last run");
  }

  @Test
  void aShutdownAfterTheRestoreWritesThePeersFile() {
    serverContext.getPeerList().setRestorePending(true);
    serverContext.getPeerList().setRestorePending(false);

    Server.shutdown(serverContext);

    assertThat(peersDir.resolve("peers.json")).content().contains("redpanda-peers");
  }

  private final class Reopened implements AutoCloseable {
    final NodeStore store = NodeStore.buildWithDiskCache(serverContext);

    Reopened() {
      serverContext.setNodeStore(store);
    }

    @Override
    public void close() {
      store.close();
    }
  }
}
