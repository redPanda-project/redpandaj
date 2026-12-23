package im.redpanda.routing.graph;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Security;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mapdb.DBException;

/** T237: {@link NodeStore#saveAndClose()}, the store's part of a shutdown. */
class NodeStoreSaveAndCloseTest {

  private static final int PORT = 59721;

  static {
    Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  private final Path cachePath = Path.of(NodeStore.nodeCachePath(PORT));
  private ServerContext serverContext;

  @BeforeEach
  void setUp() throws IOException {
    Files.createDirectories(cachePath.getParent());
    Files.deleteIfExists(cachePath);
    serverContext = new ServerContext();
    serverContext.setPort(PORT);
    serverContext.setLocalSettings(new LocalSettings());
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
  }

  @AfterEach
  void tearDown() throws IOException {
    NodeStore.betweenFlushStepsForTest = null;
    serverContext.getNodeStore().close();
    Files.deleteIfExists(cachePath);
  }

  @Test
  void entriesOfAllThreeTiersAreOnDiskAfterwards() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node onDisk = detachedNode();
    Node offHeap = detachedNode();
    Node onHeap = detachedNode();
    tier(store, "onDisk").put(id(onDisk), onDisk);
    tier(store, "offHeap").put(id(offHeap), offHeap);
    tier(store, "onHeap").put(id(onHeap), onHeap);

    store.saveAndClose();

    assertThat(store.isClosed()).isTrue();
    NodeStore reopened = NodeStore.buildWithDiskCache(serverContext);
    serverContext.setNodeStore(reopened);
    assertThat(tier(reopened, "onDisk").keySet())
        .containsExactlyInAnyOrder(id(onDisk), id(offHeap), id(onHeap));
  }

  @Test
  void aSaveWhichFailsKeepsWhatWasSavedEarlier() {
    NodeStore store = serverContext.getNodeStore();
    KademliaId earlier = id(new Node(serverContext, new NodeId()));
    store.saveToDisk();
    new Node(serverContext, new NodeId());
    store.breakDiskTierForTest();

    assertThatCode(store::saveAndClose).doesNotThrowAnyException();

    assertThat(store.isClosed()).isTrue();
    assertThat(serverContext.getNodeStore()).isSameAs(store);
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(serverContext.getNodeStore().get(earlier)).isNotNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"onHeap", "offHeap"})
  void aSaveWhichFailsOnceLosesNothing(String tierName) throws Exception {
    NodeStore store = serverContext.getNodeStore();
    List<KademliaId> ids = new ArrayList<>();
    for (int i = 0; i < 100; i++) {
      Node node = i == 50 ? unserializableNode(1) : detachedNode();
      // off-heap serializes on put, so the failing node can only be handed to the on-heap tier
      tier(store, i == 50 ? "onHeap" : tierName).put(id(node), node);
      ids.add(id(node));
    }

    store.saveAndClose();

    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(tier(serverContext.getNodeStore(), "onDisk").keySet())
        .containsExactlyInAnyOrderElementsOf(ids);
  }

  @Test
  void theNewerValueWinsAlthoughTheFirstPassOverItsTierFailed() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node older = detachedNode();
    Node newer = new Node(older.getNodeId(), 42L, new ArrayList<>(), 7, 0, 0);
    AtomicInteger failures = new AtomicInteger(1);
    // serializes, unlike the heap store, so that reading a value can be made to fail
    org.mapdb.DB db = org.mapdb.DBMaker.memoryDB().make();
    Field onHeap = NodeStore.class.getDeclaredField("onHeap");
    onHeap.setAccessible(true);
    onHeap.set(
        store,
        db.hashMap(
                "failingOnce",
                NodeStoreSerializers.KADEMLIA_ID,
                new org.mapdb.Serializer<Node>() {
                  @Override
                  public void serialize(org.mapdb.DataOutput2 out, Node node) throws IOException {
                    NodeStoreSerializers.NODE.serialize(out, node);
                  }

                  @Override
                  public Node deserialize(org.mapdb.DataInput2 in, int available)
                      throws IOException {
                    if (failures.getAndDecrement() > 0) {
                      throw new OutOfMemoryError("Java heap space");
                    }
                    return NodeStoreSerializers.NODE.deserialize(in, available);
                  }
                })
            .create());
    tier(store, "offHeap").put(id(older), older);
    tier(store, "onHeap").put(id(newer), newer);

    store.saveAndClose();

    assertThat(failures.get()).isNotPositive();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(tier(serverContext.getNodeStore(), "onDisk").get(id(older)).getGmTestsSuccessful())
        .isEqualTo(7);
  }

  @Test
  void aNodeWhichCannotBeWrittenDoesNotKeepTheOthersFromBeingSaved() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node earlier = detachedNode();
    tier(store, "onDisk").put(id(earlier), earlier);
    List<KademliaId> expected = new ArrayList<>(List.of(id(earlier)));
    for (int i = 0; i < 100; i++) {
      Node node = i == 50 ? unserializableNode(Integer.MAX_VALUE) : detachedNode();
      tier(store, "onHeap").put(id(node), node);
      if (i != 50) {
        expected.add(id(node));
      }
    }

    assertThatCode(store::saveAndClose).doesNotThrowAnyException();

    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(tier(serverContext.getNodeStore(), "onDisk").keySet())
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void aCacheFileHeldByAnotherStoreIsKept() {
    KademliaId saved = id(new Node(serverContext, new NodeId()));
    serverContext.getNodeStore().saveToDisk();

    assertThatThrownBy(() -> NodeStore.buildWithDiskCache(serverContext))
        .isInstanceOf(DBException.FileLocked.class);

    assertThat(cachePath).exists();
    serverContext.getNodeStore().saveAndClose();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(serverContext.getNodeStore().get(saved)).isNotNull();
  }

  @Test
  void aCacheFileWithoutAccessIsKept() {
    serverContext.getNodeStore().saveAndClose();
    File file = cachePath.toFile();
    try {
      assumeTrue(file.setReadable(false) && !file.canRead(), "permissions are not enforced");

      assertThatThrownBy(() -> NodeStore.buildWithDiskCache(serverContext))
          .isInstanceOf(DBException.VolumeIOError.class);

      assertThat(cachePath).exists();
    } finally {
      file.setReadable(true);
    }
  }

  @Test
  void onlyDamagedContentIsReasonToRemoveTheCacheFile() {
    IOException mapFailed = new IOException("Map failed", new OutOfMemoryError("Map failed"));

    assertThat(
            List.of(
                new DBException.VolumeIOError(mapFailed),
                new DBException.OutOfMemory(new OutOfMemoryError("Direct buffer memory")),
                new OutOfMemoryError("unable to create native thread"),
                new NoClassDefFoundError("org/mapdb/DB"),
                new IllegalStateException("something else")))
        .allSatisfy(t -> assertThat(NodeStore.damageOf(t)).isEqualTo(NodeStore.Damage.NONE));
    assertThat(
            List.of(
                new DBException.DataCorruption("File is empty"),
                new DBException.PointerChecksumBroken(),
                new DBException.WrongFormat("bad magic"),
                new DBException.VolumeEOF("beyond file size"),
                new IndexOutOfBoundsException(),
                new NegativeArraySizeException()))
        .allSatisfy(t -> assertThat(NodeStore.damageOf(t)).isEqualTo(NodeStore.Damage.CONTENT));
    assertThat(NodeStore.damageOf(new OutOfMemoryError("Java heap space")))
        .isEqualTo(NodeStore.Damage.HEAP);
  }

  @Test
  void runningOutOfMemoryOnAReadKeepsTheDiskTier() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node saved = detachedNode();
    tier(store, "onDisk").put(id(saved), saved);
    org.mapdb.DB db = org.mapdb.DBMaker.heapDB().make();
    Field onHeap = NodeStore.class.getDeclaredField("onHeap");
    onHeap.setAccessible(true);
    onHeap.set(
        store,
        db.hashMap("failing", NodeStoreSerializers.KADEMLIA_ID, NodeStoreSerializers.NODE)
            .valueLoader(
                key -> {
                  throw new OutOfMemoryError("Java heap space");
                })
            .create());

    assertThat(store.get(new KademliaId())).isNull();

    assertThat(tier(store, "onDisk")).containsKey(id(saved));
  }

  @Test
  void theNewerValueOfAKeyIsTheOneSaved() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node older = detachedNode();
    Node newer = new Node(older.getNodeId(), 42L, new ArrayList<>(), 7, 0, 0);
    tier(store, "offHeap").put(id(older), older);
    tier(store, "onHeap").put(id(older), newer);

    store.saveAndClose();

    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(tier(serverContext.getNodeStore(), "onDisk").get(id(older)).getGmTestsSuccessful())
        .isEqualTo(7);
  }

  @Test
  void whenTimeRunsOutTheOnHeapTierIsSavedAndTheStoreClosed() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Node latest = detachedNode();
    Node older = detachedNode();
    tier(store, "onHeap").put(id(latest), latest);
    tier(store, "offHeap").put(id(older), older);
    // the copy stops one second before the deadline; hold it between the tiers until then
    long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
    NodeStore.betweenFlushStepsForTest =
        () -> {
          while (System.nanoTime() - deadline < -java.util.concurrent.TimeUnit.SECONDS.toNanos(1)) {
            Thread.onSpinWait();
          }
        };

    store.saveAndClose(deadline);

    assertThat(store.isClosed()).isTrue();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(tier(serverContext.getNodeStore(), "onDisk").keySet()).containsExactly(id(latest));
  }

  @Test
  void anExpiryTaskWithoutALockWhichDoesNotEndDoesNotPreventTheSave() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    Field field = NodeStore.class.getDeclaredField("threadPool");
    field.setAccessible(true);
    Node latest = detachedNode();
    tier(store, "onHeap").put(id(latest), latest);
    Field dbDisk = NodeStore.class.getDeclaredField("dbDisk");
    dbDisk.setAccessible(true);
    org.mapdb.DB disk = (org.mapdb.DB) dbDisk.get(store);
    // the abandoned store keeps its file locked: read a copy, as after the end of the process
    ServerContext after = new ServerContext();
    after.setPort(PORT + 1);
    after.setLocalSettings(new LocalSettings());
    Path copy = Path.of(NodeStore.nodeCachePath(PORT + 1));
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch running = new java.util.concurrent.CountDownLatch(1);
    ((java.util.concurrent.ExecutorService) field.get(store))
        .execute(
            () -> {
              running.countDown();
              boolean done = false;
              while (!done) {
                try {
                  release.await();
                  done = true;
                } catch (InterruptedException e) {
                  // as a task which hangs in the file system would
                }
              }
            });
    try {
      assertThat(running.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      long start = System.nanoTime();

      store.saveAndClose(start + java.util.concurrent.TimeUnit.SECONDS.toNanos(30));

      // the deadline is far off: only a small share of it goes into the wait for the executor
      assertThat(System.nanoTime() - start)
          .isLessThan(java.util.concurrent.TimeUnit.SECONDS.toNanos(15));
      assertThat(store.isClosed()).isTrue();
      Files.copy(cachePath, copy, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
      NodeStore reopened = NodeStore.buildWithDiskCache(after);
      after.setNodeStore(reopened);
      assertThat(tier(reopened, "onDisk").keySet()).containsExactly(id(latest));
      reopened.close();
    } finally {
      release.countDown();
      disk.close();
      Files.deleteIfExists(copy);
    }
  }

  @Test
  void onAStoreARecoveryHasReplacedItPersistsTheSuccessor() {
    NodeStore original = serverContext.getNodeStore();
    new Node(serverContext, new NodeId()); // without an entry the flush does not touch the disk
    original.breakDiskTierForTest();
    original.saveToDisk();
    NodeStore successor = serverContext.getNodeStore();
    assertThat(successor).isNotSameAs(original);
    KademliaId id = id(new Node(serverContext, new NodeId()));

    original.saveAndClose();

    assertThat(successor.isClosed()).isTrue();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(serverContext.getNodeStore().get(id)).isNotNull();
  }

  @Test
  void aSecondCallAndAMemoryOnlyStoreAreFine() {
    NodeStore memoryOnly = NodeStore.buildWithMemoryCacheOnly(serverContext);

    assertThatCode(
            () -> {
              memoryOnly.saveAndClose();
              memoryOnly.saveAndClose();
            })
        .doesNotThrowAnyException();
    assertThat(memoryOnly.isClosed()).isTrue();
  }

  /** Writers running across the flush and the close see no exception. */
  @Test
  void writersRunningAcrossTheShutdownSeeNoException() throws Exception {
    NodeStore store = serverContext.getNodeStore();
    List<KademliaId> before = new ArrayList<>();
    for (int i = 0; i < 200; i++) {
      before.add(id(new Node(serverContext, new NodeId())));
    }
    Node node = detachedNode();
    List<Throwable> failures = new java.util.concurrent.CopyOnWriteArrayList<>();
    java.util.concurrent.CountDownLatch writing = new java.util.concurrent.CountDownLatch(4);
    List<Thread> writers = new ArrayList<>();
    for (int w = 0; w < 4; w++) {
      Thread writer =
          new Thread(
              () -> {
                try {
                  int writes = 0;
                  while (!store.isClosed()) {
                    store.put(new KademliaId(), node);
                    store.get(new KademliaId());
                    if (++writes == 50) {
                      writing.countDown();
                    }
                  }
                  store.put(new KademliaId(), node);
                } catch (Throwable t) {
                  failures.add(t);
                  writing.countDown();
                }
              });
      writer.setDaemon(true);
      writers.add(writer);
      writer.start();
    }
    assertThat(writing.await(20, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

    store.saveAndClose();

    for (Thread writer : writers) {
      writer.join(20_000);
      assertThat(writer.isAlive()).isFalse();
    }
    assertThat(failures).isEmpty();
    NodeStore reopened = NodeStore.buildWithDiskCache(serverContext);
    serverContext.setNodeStore(reopened);
    assertThat(before).allSatisfy(id -> assertThat(reopened.get(id)).isNotNull());
  }

  /** What a power cut or a full disk can leave behind must not keep the node from starting. */
  @ParameterizedTest
  @ValueSource(strings = {"empty", "header", "cut 1/8", "cut 3/8", "cut 5/8", "cut 7/8"})
  void aDamagedCacheFileNeitherFailsTheOpenNorTheReads(String damage) throws IOException {
    List<KademliaId> ids = new ArrayList<>();
    for (int i = 0; i < 3000; i++) {
      ids.add(id(new Node(serverContext, new NodeId())));
    }
    serverContext.getNodeStore().saveAndClose();
    try (RandomAccessFile file = new RandomAccessFile(cachePath.toFile(), "rw")) {
      switch (damage) {
        case "empty" -> file.setLength(0);
        case "header" -> file.write(new byte[4096]);
        default -> file.setLength(file.length() * (damage.charAt(4) - '0') / 8);
      }
    }

    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    for (KademliaId id : ids) {
      assertThatCode(() -> serverContext.getNodeStore().get(id)).doesNotThrowAnyException();
    }

    // and the node has a working disk cache again, at the latest after one more restart
    serverContext.getNodeStore().saveAndClose();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    Node node = new Node(serverContext, new NodeId());
    serverContext.getNodeStore().saveAndClose();
    serverContext.setNodeStore(NodeStore.buildWithDiskCache(serverContext));
    assertThat(serverContext.getNodeStore().get(id(node))).isNotNull();
  }

  /** A node which no store knows yet: built against a context of its own. */
  private static Node detachedNode() {
    ServerContext other = new ServerContext();
    other.setLocalSettings(new LocalSettings());
    NodeStore scratch = NodeStore.buildWithMemoryCacheOnly(other);
    other.setNodeStore(scratch);
    Node node = new Node(other, new NodeId());
    scratch.close();
    return node;
  }

  /** A node whose serialization throws the first {@code failures} times. */
  private static Node unserializableNode(int failures) {
    AtomicInteger left = new AtomicInteger(failures);
    return new Node(
        new NodeId(),
        System.currentTimeMillis(),
        new ArrayList<>() {
          @Override
          public Iterator<Node.ConnectionPoint> iterator() {
            if (left.getAndDecrement() > 0) {
              throw new ConcurrentModificationException();
            }
            return super.iterator();
          }
        },
        0,
        0,
        0);
  }

  private static KademliaId id(Node node) {
    return node.getNodeId().getKademliaId();
  }

  @SuppressWarnings("unchecked")
  private static Map<KademliaId, Node> tier(NodeStore store, String name)
      throws ReflectiveOperationException {
    Field field = NodeStore.class.getDeclaredField(name);
    field.setAccessible(true);
    return (Map<KademliaId, Node>) field.get(store);
  }
}
