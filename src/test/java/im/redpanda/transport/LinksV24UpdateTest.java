package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.updater.UpdateV24Fixture.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.updater.UpdateV24Fixture;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Updates of format v2 between nodes on protocol 24, over real sockets. */
class LinksV24UpdateTest {

  private static final byte OFFER = CommandV24.UPDATE_V2_OFFER.type();
  private static final byte REQUEST = CommandV24.UPDATE_V2_REQUEST.type();
  private static final byte ANSWER = CommandV24.UPDATE_V2_ANSWER.type();

  /**
   * The most that may wait on the connection of an upload: the mark, one part and what framing
   * adds.
   */
  private static final int MOST_WAITING = 128 * 1024 + UpdateV24Fixture.PART_BYTES + 1024;

  private static final byte[] SMALL = content(3 * UpdateV24Fixture.PART_BYTES + 17);

  @TempDir File directory;

  private UpdateV24Fixture fixture;
  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<Node> started = new ArrayList<>();
  private final List<CountDownLatch> latches = new ArrayList<>();

  @BeforeEach
  void setUp() {
    fixture = new UpdateV24Fixture(directory);
  }

  @AfterEach
  void tearDown() {
    latches.forEach(CountDownLatch::countDown);
    nodes.close();
    started.forEach(node -> LocalSettings.settingsFile(node.port).delete());
    fixture.close();
  }

  private static byte[] content(int length) {
    byte[] content = new byte[length];
    new Random(length).nextBytes(content);
    return content;
  }

  private Node node(Settings24 settings) {
    Node node = nodes.node(settings);
    started.add(node);
    return node;
  }

  /** A node that takes updates. */
  private Node updating(Settings24 settings) {
    Node node = node(settings);
    UpdateStartup.start(node.context, UpdateV24Fixture.root());
    return node;
  }

  private Node updating() {
    return updating(new Settings24());
  }

  /** The jar of the publisher, which is also the one the receiver runs: older than the update. */
  private void hold(File file, byte[] content) throws IOException {
    Files.write(file.toPath(), content);
    Files.setLastModifiedTime(file.toPath(), FileTime.fromMillis(TS - 1_000));
  }

  private Node publisher(Settings24 settings, byte[] jar) throws IOException {
    hold(fixture.jar, jar);
    Node node = updating(settings);
    node.context
        .getLocalSettings()
        .setUpdateV2(UpdateV24Fixture.record(Artifact.NODE_JAR, TS, jar));
    return node;
  }

  private static LinkV24 connect(Node from, Node to) {
    Peer peer = from.dial(to);
    LinkV24 link = from.awaitDialed(peer);
    await(() -> link.servicePeer() != null && linkTo(to, from) != null);
    return link;
  }

  private static LinkV24 linkTo(Node from, Node to) {
    return from.established().stream()
        .filter(link -> link.servicePeer() != null)
        .filter(link -> link.peerFingerprint().orElseThrow().equals(to.speaker.fingerprint()))
        .findFirst()
        .orElse(null);
  }

  /** A node without an updater of its own: it records what it gets and says what a test wants. */
  private final class Scripted {
    final Node node = LinksV24UpdateTest.this.node(new Settings24());
    final List<byte[]> offers = new CopyOnWriteArrayList<>();
    final List<byte[]> requests = new CopyOnWriteArrayList<>();
    final List<byte[]> parts = new CopyOnWriteArrayList<>();
    final CountDownLatch reading = new CountDownLatch(1);
    volatile boolean stops;
    LinkV24 link;

    Scripted(Node other) {
      latches.add(reading);
      CommandDispatcherV24 commands = node.links.commands();
      commands.register(CommandV24.UPDATE_V2_OFFER, null, r -> offers.add(r.body()));
      commands.register(CommandV24.UPDATE_V2_REQUEST, null, r -> requests.add(r.body()));
      commands.register(
          CommandV24.UPDATE_V2_ANSWER,
          null,
          r -> {
            parts.add(r.body());
            if (stops) {
              try {
                reading.await(60, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
            }
          });
      link = connect(node, other);
    }

    void send(byte type, byte[] body) {
      assertThat(link.send(type, body)).isTrue();
    }

    boolean isClosed() {
      return link.state() == LinkV24.State.CLOSED;
    }
  }

  private static UpdateRecord small() {
    return UpdateV24Fixture.record(Artifact.NODE_JAR, TS, SMALL);
  }

  private static byte[] part(int fileLength, int offset, int length) {
    return UpdateV24Fixture.part(
        Artifact.NODE_JAR,
        small(),
        fileLength,
        offset,
        Arrays.copyOfRange(SMALL, offset, offset + length));
  }

  /** A receiver that has asked a scripted node for the small jar. */
  private Scripted requested(Node receiver) {
    Scripted sender = new Scripted(receiver);
    offerTo(sender);
    return sender;
  }

  private static void offerTo(Scripted sender) {
    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, small()));
    await(() -> sender.requests.size() == 1);
  }

  private Node receiver() throws IOException {
    hold(fixture.jar, content(100));
    return updating();
  }

  private boolean downloadGone() {
    return !Files.exists(fixture.temporary(Artifact.NODE_JAR));
  }

  private void tick(Node node, Duration later) {
    nodes.advance(later);
    node.links.tick();
  }

  @Test
  void aNodeOffersItsUpdateAndTheOtherOneInstallsIt() throws Exception {
    Node publisher = publisher(new Settings24(), SMALL);
    Node receiver = updating();

    connect(receiver, publisher);

    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(fixture.install).hasBinaryContent(SMALL);
    assertThat(receiver.context.getLocalSettings().getUpdateV2().getTimestamp()).isEqualTo(TS);
    assertThat(downloadGone()).isTrue();
  }

  @Test
  void aLargeFileLeavesRoomForOtherCommandsAndLittleWaits() throws Exception {
    byte[] large = content(36 * 1024 * 1024);
    Node publisher = publisher(new Settings24(), large);
    Node receiver = updating();
    LinkV24 link = connect(receiver, publisher);
    List<byte[]> lists = new CopyOnWriteArrayList<>();
    receiver
        .links
        .commands()
        .register(CommandV24.SEND_PEERLIST, null, request -> lists.add(request.body()));
    File temporary = fixture.temporary(Artifact.NODE_JAR).toFile();
    await(() -> temporary.length() > 0);

    long pongs = link.pongsReceived();
    link.send(CommandV24.PING.type(), new byte[0]);
    link.send(CommandV24.REQUEST_PEERLIST.type(), new byte[0]);
    await(() -> link.pongsReceived() > pongs && !lists.isEmpty());
    assertThat(temporary.length()).isPositive().isLessThan(large.length);

    LinkV24 upload = linkTo(publisher, receiver);
    int most = 0;
    while (fixture.restart.getCount() > 0 && temporary.exists()) {
      most = Math.max(most, upload.backlog());
      Thread.sleep(1);
    }
    assertThat(most).isLessThanOrEqualTo(MOST_WAITING);
    assertThat(fixture.restart.await(60, TimeUnit.SECONDS)).isTrue();
    assertThat(Files.mismatch(fixture.install.toPath(), fixture.jar.toPath())).isEqualTo(-1);
  }

  @Test
  void aGapClosesTheConnectionAndLeavesNothingBehind() throws Exception {
    assertDeviation(part(SMALL.length, 0, 100), part(SMALL.length, 200, 100));
  }

  @Test
  void aRepeatedPartClosesTheConnection() throws Exception {
    assertDeviation(part(SMALL.length, 0, 100), part(SMALL.length, 0, 100));
  }

  @Test
  void morePartsThanTheFileHasCloseTheConnection() throws Exception {
    assertDeviation(part(150, 0, 100), part(150, 100, 51));
  }

  @Test
  void anotherFileLengthInALaterPartClosesTheConnection() throws Exception {
    assertDeviation(part(SMALL.length, 0, 100), part(SMALL.length + 1, 100, 100));
  }

  @Test
  void aPartOfSomethingNotAskedForClosesTheConnection() throws Exception {
    assertDeviation(UpdateV24Fixture.part(Artifact.APK, small(), 100, 0, new byte[100]));
  }

  @Test
  void aPartWithoutDataClosesTheConnection() throws Exception {
    assertDeviation(Arrays.copyOf(part(SMALL.length, 0, 1), part(SMALL.length, 0, 1).length - 1));
  }

  @Test
  void anotherFileThanTheSignedOneIsNotInstalled() throws Exception {
    assertDeviation(UpdateV24Fixture.part(Artifact.NODE_JAR, small(), 100, 0, new byte[100]));
    assertThat(fixture.install).doesNotExist();
  }

  private void assertDeviation(byte[]... parts) throws IOException {
    Scripted sender = requested(receiver());

    for (byte[] part : parts) {
      sender.send(ANSWER, part);
    }

    await(sender::isClosed);
    await(this::downloadGone);
  }

  @Test
  void anAnswerNobodyAskedForClosesTheConnection() throws Exception {
    Scripted sender = new Scripted(receiver());

    sender.send(ANSWER, part(SMALL.length, 0, 100));

    await(sender::isClosed);
    assertThat(downloadGone()).isTrue();
  }

  @Test
  void anOfferWithAWrongSignatureIsNotRequested() throws Exception {
    Node receiver = receiver();
    Scripted sender = new Scripted(receiver);
    byte[] offer = UpdateV24Fixture.offer(Artifact.NODE_JAR, small());
    offer[offer.length - 1] ^= 1;

    sender.send(OFFER, offer);
    Scripted honest = new Scripted(receiver);
    offerTo(honest);

    assertThat(sender.requests).isEmpty();
    assertThat(sender.isClosed()).isFalse();
  }

  @Test
  void anOfferMadeWhileADownloadRunsIsTakenUpAfterIt() throws Exception {
    Node receiver = receiver();
    Scripted first = requested(receiver);
    first.send(ANSWER, part(SMALL.length, 0, 100));
    Scripted second = new Scripted(receiver);
    second.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, small()));
    // answered behind the offer on the same connection: the offer has been read
    second.send(REQUEST, UpdateV24Fixture.request(Artifact.NODE_JAR, small()));
    second.send(CommandV24.PING.type(), new byte[0]);
    await(() -> second.link.pongsReceived() > 0);
    assertThat(second.requests).isEmpty();

    first.link.close("in the middle");

    await(() -> second.requests.size() == 1);
    // what the first one has delivered is gone, the second one starts from 0
    await(() -> fixture.temporary(Artifact.NODE_JAR).toFile().length() == 0);
  }

  @Test
  void theCommandsOfALightClientAreSkipped() throws Exception {
    Node receiver = receiver();

    try (LightClientV24 client = new LightClientV24(nodes, receiver, new NodeId())) {
      client.send(CommandV24.UPDATE_V2_OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, small()));
      client.send(CommandV24.UPDATE_V2_ANSWER, part(SMALL.length, 0, 100));

      assertThat(client.commandsUntilPong()).isEmpty();
    }
    assertThat(downloadGone()).isTrue();
  }

  @Test
  void anOfferThatDoesNotFitItsFrameIsNotSent() throws Exception {
    hold(fixture.jar, SMALL);
    Node publisher = updating();
    UpdateRecord record = small();
    publisher
        .context
        .getLocalSettings()
        .setUpdateV2(
            new UpdateRecord(record.getRootProfile(), TS, record.getDigest(), new byte[64 * 1024]));
    Scripted other = new Scripted(publisher);

    // answered behind the offer, if there were one
    other.send(CommandV24.PING.type(), new byte[0]);
    await(() -> other.link.pongsReceived() > 0);
    Thread.sleep(200);

    assertThat(other.offers).isEmpty();
    assertThat(other.isClosed()).isFalse();
  }

  @Test
  void aSilentSenderLosesTheDownloadAndGetsNoOther() throws Exception {
    Node receiver = receiver();
    Scripted silent = requested(receiver);
    silent.send(ANSWER, part(SMALL.length, 0, 100));
    await(() -> fixture.temporary(Artifact.NODE_JAR).toFile().length() == 100);

    tick(receiver, Duration.ofSeconds(31));

    await(this::downloadGone);
    silent.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, small()));
    Scripted other = new Scripted(receiver);
    offerTo(other);
    assertThat(silent.requests).hasSize(1);
  }

  @Test
  void aDownloadEndsAfterAQuarterOfAnHourAltogether() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    File temporary = fixture.temporary(Artifact.NODE_JAR).toFile();

    int parts = 0;
    do {
      sender.send(ANSWER, part(SMALL.length, parts, 1));
      int written = ++parts;
      await(() -> temporary.length() == written);
      tick(receiver, Duration.ofSeconds(28));
    } while (temporary.exists() && parts < 40);

    // never longer than 28 s without a part, so only the time in all can have ended it
    assertThat(parts).isEqualTo(33);
    assertThat(sender.isClosed()).isFalse();
  }

  @Test
  void theFileLeftByAnEarlierRunIsRemovedAtStart() throws Exception {
    Files.write(fixture.temporary(Artifact.NODE_JAR), new byte[10]);
    Files.write(fixture.temporary(Artifact.APK), new byte[10]);

    node(new Settings24());

    assertThat(fixture.temporary(Artifact.NODE_JAR)).doesNotExist();
    assertThat(fixture.temporary(Artifact.APK)).doesNotExist();
  }

  /** A publisher with a file that does not fit into the buffers of a connection. */
  private Node slowLinePublisher(byte[] jar) throws IOException {
    Settings24 settings = new Settings24();
    settings.sendBuffer = 32 * 1024;
    return publisher(settings, jar);
  }

  private static void ask(Scripted receiver, UpdateRecord record) {
    await(() -> !receiver.offers.isEmpty());
    receiver.send(REQUEST, UpdateV24Fixture.request(Artifact.NODE_JAR, record));
  }

  @Test
  void aSlowReceiverHoldsTheUploadForALimitedTime() throws Exception {
    byte[] jar = content(16 * 1024 * 1024);
    Node publisher = slowLinePublisher(jar);
    UpdateRecord record = UpdateV24Fixture.record(Artifact.NODE_JAR, TS, jar);
    Scripted slow = new Scripted(publisher);
    slow.stops = true;
    ask(slow, record);
    await(() -> slow.parts.size() == 1);
    LinkV24 upload = linkTo(publisher, slow.node);
    await(() -> upload.backlog() >= 128 * 1024);
    Scripted next = new Scripted(publisher);
    ask(next, record);
    Thread.sleep(200);
    assertThat(next.parts).isEmpty();
    assertThat(upload.backlog()).isLessThanOrEqualTo(MOST_WAITING);

    nodes.advance(Duration.ofSeconds(31));

    // the upload is free again: the one that was turned away hears of the update once more
    await(() -> next.offers.size() == 2);
    next.send(REQUEST, UpdateV24Fixture.request(Artifact.NODE_JAR, record));
    await(() -> !next.parts.isEmpty());
  }

  @Test
  void anUploadEndsWhenTheFileBecomesShorter() throws Exception {
    byte[] jar = content(16 * 1024 * 1024);
    Node publisher = slowLinePublisher(jar);
    UpdateRecord record = UpdateV24Fixture.record(Artifact.NODE_JAR, TS, jar);
    Scripted receiver = new Scripted(publisher);
    receiver.stops = true;
    ask(receiver, record);
    await(() -> receiver.parts.size() == 1);
    await(() -> linkTo(publisher, receiver.node).backlog() >= 128 * 1024);
    Scripted next = new Scripted(publisher);
    ask(next, record);
    await(() -> next.offers.size() == 1);
    Thread.sleep(200);

    try (RandomAccessFile file = new RandomAccessFile(fixture.jar, "rw")) {
      file.setLength(1);
    }
    receiver.stops = false;
    receiver.reading.countDown();

    // the upload ends; the file is no longer the signed one, so nothing is offered again
    await(() -> linkTo(publisher, receiver.node).backlog() == 0);
    assertThat(receiver.parts.size()).isLessThan(jar.length / UpdateV24Fixture.PART_BYTES);
    assertThat(receiver.isClosed()).isFalse();
  }

  @Test
  void aNewApkIsOfferedToTheOtherConnections() throws Exception {
    byte[] apk = content(1000);
    UpdateRecord record = UpdateV24Fixture.record(Artifact.APK, TS, apk);
    Node receiver = updating();
    Scripted other = new Scripted(receiver);
    Scripted sender = new Scripted(receiver);
    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.APK, record));
    await(() -> sender.requests.size() == 1);
    assertThat(other.offers).isEmpty();

    sender.send(ANSWER, UpdateV24Fixture.part(Artifact.APK, record, apk.length, 0, apk));

    await(() -> other.offers.size() == 1);
    assertThat(other.offers.get(0)).isEqualTo(UpdateV24Fixture.offer(Artifact.APK, record));
    assertThat(fixture.apk).hasBinaryContent(apk);
  }

  @Test
  void aNodeWithoutAnEmbeddedRootSkipsTheCommands() throws Exception {
    Node plain = node(new Settings24());
    Scripted sender = new Scripted(plain);

    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, small()));
    sender.send(CommandV24.PING.type(), new byte[0]);

    await(() -> linkTo(plain, sender.node).commandsSkipped() == 1);
    assertThat(sender.requests).isEmpty();
    assertThat(sender.isClosed()).isFalse();
  }
}
