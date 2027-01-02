package im.redpanda.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.testutil.ConcurrencyTestSupport;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

class SaverTest {

  /**
   * The peers directory of each test. {@code Saver} defaults to the {@code data} directory of the
   * working directory, which all Surefire forks share: {@code ServerShutdownIdempotencyTest}
   * running in another fork used to overwrite or rename away the file under this class.
   */
  @TempDir Path saveDir;

  /** The value of {@link Saver#PEERS_DIR_PROPERTY} before this test, {@code null} if unset. */
  private String previousPeersDir;

  @BeforeEach
  void usePrivatePeersDir() {
    previousPeersDir = System.setProperty(Saver.PEERS_DIR_PROPERTY, saveDir.toString());
  }

  @AfterEach
  void restorePreviousPeersDir() {
    if (previousPeersDir == null) {
      System.clearProperty(Saver.PEERS_DIR_PROPERTY);
    } else {
      System.setProperty(Saver.PEERS_DIR_PROPERTY, previousPeersDir);
    }
  }

  private static Map<KademliaId, Peer> loadById() {
    return Saver.loadPeers().stream()
        .collect(Collectors.toMap(Peer::getKademliaId, Function.identity()));
  }

  private Path peersFile() {
    return saveDir.resolve("peers.json");
  }

  private Path tmpPeersFile() {
    return saveDir.resolve("peers.json.tmp");
  }

  private Path legacyFile() {
    return saveDir.resolve("peers.dat");
  }

  @Test
  void saveAndLoadPeers() {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer1 = new Peer("127.0.0.1", 1234);
    peer1.setNodeId(new NodeId());
    peers.add(peer1);

    Peer peer2 = new Peer("192.168.1.1", 5678);
    peer2.setNodeId(new NodeId());
    peers.add(peer2);

    // Save peers
    Saver.savePeers(peers);

    // Verify file creation
    assertTrue(Files.exists(peersFile()));

    // Load peers
    Map<KademliaId, Peer> loadedPeers = loadById();

    // Verify loaded peers
    assertNotNull(loadedPeers);
    assertEquals(2, loadedPeers.size());

    Peer loadedPeer1 = loadedPeers.get(peer1.getKademliaId());
    assertNotNull(loadedPeer1);
    assertEquals(peer1.getIp(), loadedPeer1.getIp());
    assertEquals(peer1.getPort(), loadedPeer1.getPort());

    Peer loadedPeer2 = loadedPeers.get(peer2.getKademliaId());
    assertNotNull(loadedPeer2);
    assertEquals(peer2.getIp(), loadedPeer2.getIp());
    assertEquals(peer2.getPort(), loadedPeer2.getPort());
  }

  @Test
  void savePeersSkipsUndialablePeers() {
    // T86: an inbound-only peer (a light client announces port 0 in the handshake) cannot be
    // dialled by anyone. Persisting it is what let hundreds of such entries survive restarts and
    // be re-gossiped afterwards - the affected node's peers.dat held 82 loopback entries alone.
    ArrayList<Peer> peers = new ArrayList<>();

    Peer inboundOnly = new Peer("84.147.60.253", 0);
    inboundOnly.setNodeId(new NodeId());
    peers.add(inboundOnly);

    Peer dialable = new Peer("46.224.156.238", 59558);
    dialable.setNodeId(new NodeId());
    peers.add(dialable);

    Saver.savePeers(peers);

    Map<KademliaId, Peer> loadedPeers = loadById();

    assertEquals(1, loadedPeers.size());
    assertNotNull(loadedPeers.get(dialable.getKademliaId()));
  }

  /**
   * T154a: a peer persisted under a seed's host name by an older node must not come back as a
   * second, name-keyed object next to the resolved seed; the other entries still load.
   */
  @Test
  void loadPeersSkipsPeersPersistedUnderAHostName() {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer byName = new Peer("seed1.redpanda.im", 59558);
    byName.setNodeId(new NodeId());
    peers.add(byName);
    Peer byIp = new Peer("5.75.137.166", 59558);
    byIp.setNodeId(new NodeId());
    peers.add(byIp);

    Saver.savePeers(peers);

    Map<KademliaId, Peer> loadedPeers = loadById();
    assertEquals(1, loadedPeers.size());
    assertNotNull(loadedPeers.get(byIp.getKademliaId()));
  }

  @Test
  void savePeersSkipsPeerWithoutVerifyKey() {
    // Simulates the first-boot race: a bootstrap peer's KademliaId is known (e.g. from the DHT)
    // but its handshake has not completed yet, so its NodeId has no verify key. Saving must not
    // throw and must still persist the other, fully-identified peers.
    ArrayList<Peer> peers = new ArrayList<>();

    Peer keyedPeer = new Peer("127.0.0.1", 1234);
    keyedPeer.setNodeId(new NodeId());
    peers.add(keyedPeer);

    Peer bootstrapPeer = new Peer("10.0.0.1", 4321);
    bootstrapPeer.setNodeId(new NodeId(new KademliaId()));
    peers.add(bootstrapPeer);

    Saver.savePeers(peers);

    assertTrue(Files.exists(peersFile()));

    Map<KademliaId, Peer> loadedPeers = loadById();

    assertNotNull(loadedPeers);
    assertEquals(1, loadedPeers.size());

    Peer loadedKeyedPeer = loadedPeers.get(keyedPeer.getKademliaId());
    assertNotNull(loadedKeyedPeer);
    assertEquals(keyedPeer.getIp(), loadedKeyedPeer.getIp());
    assertEquals(keyedPeer.getPort(), loadedKeyedPeer.getPort());

    assertTrue(
        loadedPeers.values().stream().noneMatch(p -> p.getIp().equals(bootstrapPeer.getIp())));
  }

  /**
   * savePeers used to be handed PeerList#getPeerArrayList() - the live list - and iterated it
   * without the peer list read lock, while network threads add and remove peers (redpandaj#260,
   * REDPANDAJ-2DZ). Asserted via the lock itself rather than a racing stress test: a savePeers that
   * takes the read lock cannot make progress while the write lock is held. Deterministic and
   * one-sided, see {@link ConcurrencyTestSupport}.
   */
  @Test
  @Timeout(value = 60_000, unit = TimeUnit.MILLISECONDS)
  void savePeersBlocksWhileThePeerListWriteLockIsHeld() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    PeerList peerList = context.getPeerList();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peerList.add(peer);

    ConcurrencyTestSupport.assertBlockedWhileHeld(
        peerList.getReadWriteLock().writeLock(), () -> Saver.savePeers(context));

    Map<KademliaId, Peer> loadedPeers = loadById();
    assertEquals(1, loadedPeers.size());
    assertNotNull(loadedPeers.get(peer.getKademliaId()));
    assertFalse(Files.exists(tmpPeersFile()));
  }

  @Test
  void loadMissingFile() {
    // Load peers
    Map<KademliaId, Peer> loadedPeers = loadById();

    // Verify empty result (no exception)
    assertNotNull(loadedPeers);
    assertTrue(loadedPeers.isEmpty());
  }

  @Test
  void loadCorruptedFile() throws Exception {
    // Write garbage content
    Files.writeString(peersFile(), "This is not a state document");

    // Load peers
    Map<KademliaId, Peer> loadedPeers = loadById();

    // Verify fallback to empty map
    assertNotNull(loadedPeers);
    assertTrue(loadedPeers.isEmpty());
  }

  /**
   * T117 / user decision 2026-09-01: no migration path. A node that only finds the pre-T117
   * Java-serialized peer list starts empty (it bootstraps from the known nodes) and keeps the file.
   */
  @Test
  void legacyPeersDatIsNotReadAndNotDeleted() throws Exception {
    Files.write(legacyFile(), new byte[] {(byte) 0xac, (byte) 0xed, 0, 5});

    Map<KademliaId, Peer> loadedPeers = loadById();

    assertTrue(loadedPeers.isEmpty());
    assertTrue(Files.exists(legacyFile()), "the legacy file must be kept, not deleted");
  }

  /** A peers file of a future schema version is treated like a corrupt one. */
  @Test
  void unknownFormatVersionLoadsEmpty() throws Exception {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peers.add(peer);
    Saver.savePeers(peers);

    String json = Files.readString(peersFile());
    Files.writeString(peersFile(), json.replace("\"version\":2", "\"version\":42"));

    assertTrue(Saver.loadPeers().isEmpty());
  }

  /** No node state may be Java-serialized any more (DDD review §5, T117). */
  @Test
  void peersFileIsJsonNotAJavaObjectStream() throws Exception {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peers.add(peer);

    Saver.savePeers(peers);

    String written = Files.readString(peersFile());
    assertTrue(written.startsWith("{\"format\":\"redpanda-peers\",\"version\":2"), written);
    assertFalse(written.contains("im.redpanda"), "no fully qualified class name may be pinned");
  }

  /** The retry counter is part of the peer state and has to survive the roundtrip. */
  @Test
  void roundtripKeepsRetries() {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peer.retries = 3;
    peers.add(peer);

    Saver.savePeers(peers);

    Peer loaded = loadById().get(peer.getKademliaId());
    assertNotNull(loaded);
    assertEquals(3, loaded.retries);
  }

  /**
   * Copilot review of #338: savePeers only ever writes dialable peers (T86), so a port of 0 in the
   * file means it is corrupt or tampered with. Loading it would re-introduce the undialable entries
   * T86 removed, so the whole file is rejected.
   */
  @Test
  void undialablePortInTheFileRejectsTheWholeFile() throws Exception {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peers.add(peer);
    Saver.savePeers(peers);

    String json = Files.readString(peersFile());
    Files.writeString(peersFile(), json.replace("\"port\":1234", "\"port\":0"));

    assertTrue(Saver.loadPeers().isEmpty());
  }

  @Test
  void negativeRetryCountRejectsTheWholeFile() throws Exception {
    ArrayList<Peer> peers = new ArrayList<>();
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setNodeId(new NodeId());
    peers.add(peer);
    Saver.savePeers(peers);

    String json = Files.readString(peersFile());
    Files.writeString(peersFile(), json.replace("\"retries\":0", "\"retries\":-1"));

    assertTrue(Saver.loadPeers().isEmpty());
  }
}
