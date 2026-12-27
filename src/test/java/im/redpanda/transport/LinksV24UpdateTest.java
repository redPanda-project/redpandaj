package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static im.redpanda.updater.UpdateV24Fixture.TS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.UpdateRecord;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Settings;
import im.redpanda.transport.LinkTestNodes.Node;
import im.redpanda.transport.LinkTestNodes.Settings24;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.updater.UpdateExchangeV24;
import im.redpanda.updater.UpdateV24Fixture;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Updates of format v2 between nodes on protocol 24, over real sockets. */
class LinksV24UpdateTest {

  private static final byte OFFER = CommandV24.UPDATE_V2_OFFER.type();
  private static final byte REQUEST = CommandV24.UPDATE_V2_REQUEST.type();
  private static final byte ANSWER = CommandV24.UPDATE_V2_ANSWER.type();

  private static final int PART = UpdateV24Fixture.PART_BYTES;

  /** The sender reads the next part only when at most this waits on the connection. */
  private static final int MARK = 32 * 1024;

  /**
   * The most that may wait on the connection of an upload: the mark, one part and what framing
   * adds.
   */
  private static final int MOST_WAITING = MARK + PART + 1024;

  private static final byte[] SMALL = content(3 * PART + 17);

  /** The declared length of a file that a test never completes. */
  private static final int ENDLESS = 30 * 1024 * 1024;

  private static final byte[] TINY_APK = content(1000);

  /** Further ahead than an offer may be. */
  private static final long FUTURE = System.currentTimeMillis() + Duration.ofDays(2).toMillis();

  private static final int LARGE = 36 * 1024 * 1024;
  private static final int UPLOADED = 16 * 1024 * 1024;

  @TempDir File directory;

  private UpdateV24Fixture fixture;
  private final LinkTestNodes nodes = new LinkTestNodes();
  private final List<Node> started = new ArrayList<>();
  private final List<CountDownLatch> latches = new ArrayList<>();

  /**
   * A signature takes seconds and is made once per record: all records of this class are signed
   * side by side from the start. A test that needs one earlier waits for it, so none depends on
   * this.
   */
  @BeforeAll
  static void signAhead() {
    Stream.<Runnable>of(
            LinksV24UpdateTest::small,
            LinksV24UpdateTest::smallApk,
            () -> UpdateV24Fixture.record(Artifact.APK, TS, TINY_APK),
            () -> UpdateV24Fixture.record(Artifact.NODE_JAR, TS + 1, SMALL),
            () -> UpdateV24Fixture.record(Artifact.NODE_JAR, TS - 2_000, SMALL),
            () -> UpdateV24Fixture.record(Artifact.NODE_JAR, FUTURE, SMALL),
            () -> UpdateV24Fixture.record(Artifact.NODE_JAR, TS, content(UPLOADED)),
            () -> UpdateV24Fixture.record(Artifact.NODE_JAR, TS, content(LARGE)))
        .forEach(CompletableFuture::runAsync);
  }

  @BeforeEach
  void setUp() {
    fixture = new UpdateV24Fixture(directory);
    nodes.freezeClock();
  }

  @AfterEach
  void tearDown() {
    latches.forEach(CountDownLatch::countDown);
    try {
      nodes.close();
      started.forEach(node -> LocalSettings.settingsFile(node.port).delete());
    } finally {
      fixture.close();
    }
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
    // settle() pings after each part, faster than a node answers by default
    settings.pingBurst = 10_000;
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
    // the dialer pings with its handshake: that PONG must not count for a later settle()
    await(() -> link.pongsReceived() > 0);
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

    /** Returns when the other side has read all that was sent before. */
    void settle() {
      long pongs = link.pongsReceived();
      send(CommandV24.PING.type(), new byte[0]);
      await(() -> link.pongsReceived() > pongs);
    }

    /** Closes the connection and makes a new one to the same node. */
    void reconnect(Node other) {
      link.close("reconnect");
      await(() -> other.established().stream().noneMatch(this::isFromHere));
      link = connect(node, other);
    }

    private boolean isFromHere(LinkV24 there) {
      return there.peerFingerprint().orElseThrow().equals(node.speaker.fingerprint());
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

  private static byte[] firstPart() {
    return part(SMALL.length, 0, PART);
  }

  /** The part with this number of a file that is never completed. */
  private static byte[] endlessPart(int number) {
    return UpdateV24Fixture.part(
        Artifact.NODE_JAR, small(), ENDLESS, number * PART, new byte[PART]);
  }

  private static byte[] smallOffer() {
    return UpdateV24Fixture.offer(Artifact.NODE_JAR, small());
  }

  /** A receiver that has asked a scripted node for the small jar. */
  private Scripted requested(Node receiver) {
    Scripted sender = new Scripted(receiver);
    offerTo(sender);
    return sender;
  }

  private static void offerTo(Scripted sender) {
    int before = sender.requests.size();
    sender.send(OFFER, smallOffer());
    await(() -> sender.requests.size() == before + 1);
  }

  /**
   * Returns when the other side has read all that was sent before, has done what its updater took
   * on for it and what that sent has arrived.
   */
  private void quiet(Scripted scripted) {
    scripted.settle();
    await(fixture::tasksDone);
    scripted.settle();
  }

  private void assertNotAsked(Scripted sender) {
    int before = sender.requests.size();
    sender.send(OFFER, smallOffer());
    quiet(sender);
    assertThat(sender.requests).hasSize(before);
  }

  private Node receiver() throws IOException {
    hold(fixture.jar, content(100));
    return updating();
  }

  /**
   * The download has ended with all that follows from it. The missing file alone does not say so:
   * an installation deletes it first and sets its pause later, by the clock of the test. For await
   * only: tasks of the updater may also run while there is no download.
   */
  private boolean downloadGone(Node receiver) {
    return fixture.temporary(Artifact.NODE_JAR).isEmpty() && fixture.tasksDone();
  }

  /** The bytes of the running download; -1 without one. */
  private long written(Node receiver) {
    List<Path> files = fixture.temporary(Artifact.NODE_JAR);
    return files.size() == 1 ? files.get(0).toFile().length() : -1;
  }

  private void tick(Node node, Duration later) {
    nodes.advance(later);
    node.links.tick();
  }

  /** Lets the time pass in steps in which the connections stay alive. */
  private void pass(Node node, Duration time, Scripted... connected) {
    for (Duration left = time; left.isPositive(); left = left.minusSeconds(30)) {
      nodes.advance(left.compareTo(Duration.ofSeconds(30)) < 0 ? left : Duration.ofSeconds(30));
      for (Scripted other : connected) {
        other.settle();
      }
      node.links.tick();
    }
  }

  /** Sends the parts of an endless file and waits for them to be written. */
  private void deliver(Scripted sender, Node receiver, int from, int count) {
    for (int number = from; number < from + count; number++) {
      sender.send(ANSWER, endlessPart(number));
      // answered behind the part: it is written and counted
      sender.settle();
      assertThat(written(receiver)).isEqualTo((long) (number + 1) * PART);
    }
  }

  @Test
  void aNodeOffersItsUpdateAndTheOtherOneInstallsIt() throws Exception {
    Node publisher = publisher(new Settings24(), SMALL);
    Node receiver = updating();

    connect(receiver, publisher);

    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(fixture.install).hasBinaryContent(SMALL);
    assertThat(receiver.context.getLocalSettings().getUpdateV2().getTimestamp()).isEqualTo(TS);
    await(() -> downloadGone(receiver));
  }

  @Test
  void aLargeFileLeavesRoomForOtherCommandsAndLittleWaits() throws Exception {
    byte[] large = content(LARGE);
    Node publisher = publisher(new Settings24(), large);
    Node receiver = updating();
    LinkV24 link = connect(receiver, publisher);
    List<byte[]> lists = new CopyOnWriteArrayList<>();
    receiver
        .links
        .commands()
        .register(CommandV24.SEND_PEERLIST, null, request -> lists.add(request.body()));
    await(() -> written(receiver) > 0);

    long pongs = link.pongsReceived();
    link.send(CommandV24.PING.type(), new byte[0]);
    link.send(CommandV24.REQUEST_PEERLIST.type(), new byte[0]);
    await(() -> link.pongsReceived() > pongs && !lists.isEmpty());
    assertThat(written(receiver)).isPositive().isLessThan(large.length);

    LinkV24 upload = linkTo(publisher, receiver);
    int most = 0;
    while (fixture.restart.getCount() > 0 && !downloadGone(receiver)) {
      most = Math.max(most, upload.backlog());
      Thread.sleep(1);
    }
    assertThat(most).isLessThanOrEqualTo(MOST_WAITING);
    assertThat(fixture.restart.await(60, TimeUnit.SECONDS)).isTrue();
    assertThat(Files.mismatch(fixture.install.toPath(), fixture.jar.toPath())).isEqualTo(-1);
  }

  @Test
  void aGapClosesTheConnectionAndLeavesNothingBehind() throws Exception {
    assertDeviation(firstPart(), part(SMALL.length, 2 * PART, PART));
  }

  @Test
  void aRepeatedPartClosesTheConnection() throws Exception {
    assertDeviation(firstPart(), part(SMALL.length, PART, PART), part(SMALL.length, PART, PART));
  }

  @Test
  void aFileThatDoesNotStartAtItsBeginningClosesTheConnection() throws Exception {
    assertDeviation(part(SMALL.length, PART, PART));
  }

  @Test
  void aPartAtOffsetZeroStartsTheFileAnew() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    sender.send(ANSWER, firstPart());
    sender.send(ANSWER, part(SMALL.length, PART, PART));
    sender.settle();

    sender.send(ANSWER, firstPart());
    sender.settle();
    assertThat(written(receiver)).isEqualTo(PART);
    sendRest(sender);

    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(fixture.install).hasBinaryContent(SMALL);
  }

  /** What follows the first part of the small jar. */
  private static void sendRest(Scripted sender) {
    sender.send(ANSWER, part(SMALL.length, PART, PART));
    sender.send(ANSWER, part(SMALL.length, 2 * PART, PART));
    sender.send(ANSWER, part(SMALL.length, 3 * PART, 17));
  }

  @Test
  void morePartsThanTheFileHasCloseTheConnection() throws Exception {
    assertDeviation(part(PART + 10, 0, PART), part(PART + 10, PART, 11));
  }

  @Test
  void anotherFileLengthInALaterPartClosesTheConnection() throws Exception {
    assertDeviation(firstPart(), part(SMALL.length + 1, PART, PART));
  }

  @Test
  void aPartThatIsNotFullClosesTheConnection() throws Exception {
    assertDeviation(part(SMALL.length, 0, 100));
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
  void anotherFileThanTheSignedOneIsNotInstalledAndItsSenderNotAskedAgain() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);

    sender.send(ANSWER, UpdateV24Fixture.part(Artifact.NODE_JAR, small(), 100, 0, new byte[100]));

    await(sender::isClosed);
    await(() -> downloadGone(receiver));
    assertThat(fixture.install).doesNotExist();
    assertBlockedForAnHour(receiver, sender);
  }

  private void assertDeviation(byte[]... parts) throws IOException {
    Node receiver = receiver();
    Scripted sender = requested(receiver);

    for (byte[] part : parts) {
      sender.send(ANSWER, part);
    }

    await(sender::isClosed);
    await(() -> downloadGone(receiver));
    assertBlockedForAnHour(receiver, sender);
  }

  /** Also over a new connection. */
  private void assertBlockedForAnHour(Node receiver, Scripted sender) {
    nodes.advance(Duration.ofMinutes(59));
    sender.reconnect(receiver);
    assertNotAsked(sender);
    nodes.advance(Duration.ofMinutes(2));
    sender.reconnect(receiver);
    offerTo(sender);
  }

  @Test
  void anAnswerNobodyAskedForClosesTheConnection() throws Exception {
    Node receiver = receiver();
    Scripted sender = new Scripted(receiver);

    sender.send(ANSWER, firstPart());

    await(sender::isClosed);
    assertThat(fixture.temporary(Artifact.NODE_JAR)).isEmpty();
  }

  @Test
  void onlyTheAskedConnectionDeliversTheDownload() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    sender.send(ANSWER, firstPart());
    sender.settle();
    Scripted other = new Scripted(receiver);

    other.send(ANSWER, part(SMALL.length, PART, PART));

    await(other::isClosed);
    assertThat(written(receiver)).isEqualTo(PART);
    sendRest(sender);
    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(fixture.install).hasBinaryContent(SMALL);
  }

  @Test
  void aRequestForAnotherVersionIsSkipped() throws Exception {
    Node publisher = publisher(new Settings24(), SMALL);
    Scripted receiver = new Scripted(publisher);
    await(() -> receiver.offers.size() == 1);
    UpdateRecord own = small();

    receiver.send(
        REQUEST,
        UpdateV24Fixture.request(
            Artifact.NODE_JAR, UpdateV24Fixture.record(Artifact.NODE_JAR, TS + 1, SMALL)));
    receiver.send(
        REQUEST,
        UpdateV24Fixture.request(
            Artifact.NODE_JAR,
            new UpdateRecord(
                own.getRootProfile() + 1, TS, own.getDigest(), own.getSignatureBlock())));
    quiet(receiver);

    assertThat(receiver.parts).isEmpty();
    assertThat(receiver.isClosed()).isFalse();
  }

  @Test
  void aRequestOfAWrongLengthClosesTheConnection() throws Exception {
    Node publisher = publisher(new Settings24(), SMALL);
    Scripted receiver = new Scripted(publisher);
    byte[] request = UpdateV24Fixture.request(Artifact.NODE_JAR, small());

    receiver.send(REQUEST, Arrays.copyOf(request, request.length + 1));

    await(receiver::isClosed);
    assertThat(receiver.parts).isEmpty();
  }

  @Test
  void anOfferWithBytesBehindItsSignatureClosesTheConnection() throws Exception {
    Scripted sender = new Scripted(receiver());

    sender.send(OFFER, Arrays.copyOf(smallOffer(), smallOffer().length + 1));

    await(sender::isClosed);
    assertThat(sender.requests).isEmpty();
  }

  @Test
  void aWrongSignatureClosesTheConnectionAndBlocksTheNode() throws Exception {
    Node receiver = receiver();
    Scripted sender = new Scripted(receiver);
    byte[] offer = smallOffer();
    offer[offer.length - 1] ^= 1;

    sender.send(OFFER, offer);

    await(sender::isClosed);
    assertThat(sender.requests).isEmpty();
    assertBlockedForAnHour(receiver, sender);
  }

  @Test
  void anOfferThatIsNotNewerThanWhatWeHoldIsIgnored() throws Exception {
    assertIgnored(UpdateV24Fixture.record(Artifact.NODE_JAR, TS - 2_000, SMALL));
  }

  @Test
  void anOfferFromTheFutureIsIgnored() throws Exception {
    assertIgnored(UpdateV24Fixture.record(Artifact.NODE_JAR, FUTURE, SMALL));
  }

  private void assertIgnored(UpdateRecord record) throws IOException {
    Scripted sender = new Scripted(receiver());

    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, record));
    offerTo(sender);

    assertThat(sender.requests)
        .containsExactly(UpdateV24Fixture.request(Artifact.NODE_JAR, small()));
  }

  @Test
  void anOfferUnderAnotherRootIsIgnored() throws Exception {
    Scripted sender = new Scripted(receiver());
    byte[] offer = smallOffer();
    offer[2] ^= 1;

    sender.send(OFFER, offer);

    offerTo(sender);
    assertThat(sender.requests)
        .containsExactly(UpdateV24Fixture.request(Artifact.NODE_JAR, small()));
  }

  @Test
  void aNodeThatLoadsNoUpdatesAsksForNoJar() throws Exception {
    Node receiver = receiver();
    Settings.loadUpdates = false;
    Scripted sender = new Scripted(receiver);
    UpdateRecord apk = UpdateV24Fixture.record(Artifact.APK, TS, SMALL);

    sender.send(OFFER, smallOffer());
    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.APK, apk));

    await(() -> !sender.requests.isEmpty());
    assertThat(sender.requests).containsExactly(UpdateV24Fixture.request(Artifact.APK, apk));
  }

  @Test
  void offersMadeWhileADownloadRunsAreTakenUpOldestFirst() throws Exception {
    Node receiver = receiver();
    Scripted first = requested(receiver);
    first.send(ANSWER, firstPart());
    List<Scripted> waiting = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      Scripted next = new Scripted(receiver);
      next.send(OFFER, smallOffer());
      next.settle();
      assertThat(next.requests).isEmpty();
      waiting.add(next);
    }
    // offering again does not move a node
    waiting.get(0).send(OFFER, smallOffer());
    waiting.get(0).settle();

    Scripted running = first;
    for (Scripted next : waiting) {
      running.link.close("in the middle");
      await(() -> next.requests.size() == 1);
      // what the one before has delivered is gone, this one starts from 0
      await(() -> written(receiver) == 0);
      running = next;
    }
  }

  @Test
  void theCommandsOfALightClientAreSkipped() throws Exception {
    Node receiver = receiver();

    try (LightClientV24 client = new LightClientV24(nodes, receiver, new NodeId())) {
      client.send(CommandV24.UPDATE_V2_OFFER, smallOffer());
      client.send(CommandV24.UPDATE_V2_ANSWER, firstPart());

      assertThat(client.commandsUntilPong()).isEmpty();
    }
    assertThat(fixture.temporary(Artifact.NODE_JAR)).isEmpty();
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

    assertNothingOffered(publisher);
  }

  @Test
  void aFileThatIsNotTheSignedOneIsNotOffered() throws Exception {
    hold(fixture.jar, content(100));
    Node publisher = updating();
    publisher.context.getLocalSettings().setUpdateV2(small());

    assertNothingOffered(publisher);
  }

  private void assertNothingOffered(Node publisher) {
    Scripted other = new Scripted(publisher);

    // an offer would be here
    quiet(other);

    assertThat(other.offers).isEmpty();
    assertThat(other.isClosed()).isFalse();
  }

  @Test
  void aFileReplacedAfterTheOfferIsNotSent() throws Exception {
    Node publisher = publisher(new Settings24(), SMALL);
    Scripted receiver = new Scripted(publisher);
    await(() -> receiver.offers.size() == 1);
    Files.write(fixture.jar.toPath(), content(100));

    receiver.send(REQUEST, UpdateV24Fixture.request(Artifact.NODE_JAR, small()));
    quiet(receiver);

    assertThat(receiver.parts).isEmpty();
    assertThat(receiver.isClosed()).isFalse();
  }

  @Test
  void theRestOfADownloadThatWeEndedIsDropped() throws Exception {
    Node receiver = receiver();
    Scripted slow = requested(receiver);
    slow.send(ANSWER, firstPart());
    slow.settle();
    tick(receiver, Duration.ofSeconds(31));
    await(() -> downloadGone(receiver));

    slow.send(ANSWER, part(SMALL.length, PART, PART));
    slow.settle();
    assertThat(slow.isClosed()).isFalse();
    // asked again: what is left of the first answer comes before the second one
    pass(receiver, Duration.ofSeconds(61), slow);
    await(() -> slow.requests.size() == 2);
    slow.send(ANSWER, part(SMALL.length, 2 * PART, PART));
    slow.send(ANSWER, part(SMALL.length, 3 * PART, 17));
    slow.send(ANSWER, firstPart());
    sendRest(slow);

    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
    assertThat(fixture.install).hasBinaryContent(SMALL);
  }

  @Test
  void aBusySenderIsAskedAgainAfterAMinuteForAsLongAsItTakes() throws Exception {
    Node receiver = receiver();
    Scripted busy = requested(receiver);

    for (int asked = 1; asked <= 4; asked++) {
      // no offer again: it is kept
      pass(receiver, Duration.ofSeconds(13), busy);
      assertThat(fixture.temporary(Artifact.NODE_JAR)).isNotEmpty();
      pass(receiver, Duration.ofSeconds(3), busy);
      await(() -> downloadGone(receiver));
      pass(receiver, Duration.ofSeconds(42), busy);
      assertThat(busy.requests).hasSize(asked);
      pass(receiver, Duration.ofSeconds(4), busy);
      int again = asked + 1;
      await(() -> busy.requests.size() == again);
    }
  }

  @Test
  void theOfferAskedForLeastRecentlyComesNext() throws Exception {
    Node receiver = receiver();
    Scripted first = requested(receiver);
    Scripted second = new Scripted(receiver);
    second.send(OFFER, smallOffer());
    second.settle();

    pass(receiver, Duration.ofSeconds(16), first, second);
    await(() -> second.requests.size() == 1);
    pass(receiver, Duration.ofSeconds(46), first, second);
    await(() -> first.requests.size() == 2);
    // nothing is asked for a while, so that both may be asked again at the same moment
    fixture.onWrite(
        file -> {
          throw new UncheckedIOException(new IOException("no space left"));
        });
    first.send(ANSWER, firstPart());
    await(() -> downloadGone(receiver));
    // just past the pause: later the first one would be asked a third time
    pass(receiver, Duration.ofSeconds(301), first, second);

    // the first one offered earlier but was asked for more recently
    await(() -> second.requests.size() == 2);
    assertThat(first.requests).hasSize(2);
  }

  @Test
  void theNewestOfferOfAConnectionIsTheOneAskedFor() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    UpdateRecord newer = UpdateV24Fixture.record(Artifact.NODE_JAR, TS + 1, SMALL);

    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.NODE_JAR, newer));
    // an older one does not take its place
    sender.send(OFFER, smallOffer());
    sender.settle();
    pass(receiver, Duration.ofSeconds(61), sender);

    await(() -> sender.requests.size() == 2);
    assertThat(sender.requests.get(1))
        .isEqualTo(UpdateV24Fixture.request(Artifact.NODE_JAR, newer));
  }

  @Test
  void aDownloadThatStopsPausesItsSenderEverLonger() throws Exception {
    Node receiver = receiver();
    Scripted slow = requested(receiver);

    int asked = 1;
    for (int minutes : new int[] {1, 2, 4, 8, 16, 30, 30}) {
      slow.send(ANSWER, firstPart());
      slow.settle();
      pass(receiver, Duration.ofSeconds(31), slow);
      await(() -> downloadGone(receiver));
      assertThat(slow.isClosed()).isFalse();
      pass(receiver, Duration.ofMinutes(minutes).minusSeconds(3), slow);
      assertThat(slow.requests).hasSize(asked);
      pass(receiver, Duration.ofSeconds(4), slow);
      int again = ++asked;
      await(() -> slow.requests.size() == again);
    }
  }

  @Test
  void aPauseHoldsAlsoOverANewConnection() throws Exception {
    Node receiver = receiver();
    Scripted slow = requested(receiver);
    for (int aborts = 0; aborts < 3; aborts++) {
      slow.send(ANSWER, firstPart());
      slow.settle();
      pass(receiver, Duration.ofSeconds(31), slow);
      await(() -> downloadGone(receiver));
      if (aborts < 2) {
        int again = slow.requests.size() + 1;
        pass(receiver, Duration.ofMinutes(1L << aborts).plusSeconds(2), slow);
        await(() -> slow.requests.size() == again);
      }
    }

    nodes.advance(Duration.ofMinutes(3));
    slow.reconnect(receiver);
    assertNotAsked(slow);
    nodes.advance(Duration.ofMinutes(2));
    slow.reconnect(receiver);
    offerTo(slow);
  }

  @Test
  void aBusySenderIsAskedAtOnceOverNoNewConnectionWithinAMinute() throws Exception {
    Node receiver = receiver();
    Scripted busy = requested(receiver);

    busy.reconnect(receiver);
    await(() -> downloadGone(receiver));

    assertNotAsked(busy);
  }

  @Test
  void aDownloadBelowTheMinimumRateGivesWayToAWaitingOffer() throws Exception {
    Node receiver = receiver();
    Scripted slow = requested(receiver);
    Scripted other = new Scripted(receiver);
    other.send(OFFER, smallOffer());
    other.settle();

    // the minute starts with the first part, not with the request
    pass(receiver, Duration.ofSeconds(14), slow, other);
    deliver(slow, receiver, 0, 1);
    pass(receiver, Duration.ofSeconds(25), slow, other);
    deliver(slow, receiver, 1, 1);
    pass(receiver, Duration.ofSeconds(25), slow, other);
    assertThat(written(receiver)).isEqualTo(2L * PART);
    // 16 parts of 60 KiB are a minute of 16 KiB/s
    deliver(slow, receiver, 2, 14);
    pass(receiver, Duration.ofSeconds(11), slow, other);
    int sent = 16;
    for (int round = 0; round < 6; round++) {
      deliver(slow, receiver, sent, 6);
      sent += 6;
      pass(receiver, Duration.ofSeconds(20), slow, other);
    }
    assertThat(other.requests).isEmpty();
    for (int round = 0; round < 3; round++) {
      deliver(slow, receiver, sent++, 1);
      pass(receiver, Duration.ofSeconds(25), slow, other);
    }

    await(() -> other.requests.size() == 1);
    slow.send(ANSWER, endlessPart(sent));
    slow.settle();
    assertThat(slow.isClosed()).isFalse();
  }

  @Test
  void aSlowDownloadThatNobodyWaitsForEndsAfterAnHour() throws Exception {
    Node receiver = receiver();
    Scripted slow = requested(receiver);
    // another artifact of the same node does not wait
    slow.send(OFFER, UpdateV24Fixture.offer(Artifact.APK, smallApk()));
    Scripted gone = new Scripted(receiver);
    gone.send(OFFER, smallOffer());
    gone.settle();
    gone.link.close("gone");
    await(() -> receiver.established().size() == 1);

    // one part every 25 s, far below the minimum rate
    int sent = 0;
    while (sent < 143) {
      deliver(slow, receiver, sent++, 1);
      tick(receiver, Duration.ofSeconds(25));
      assertThat(written(receiver)).isEqualTo((long) sent * PART);
    }
    deliver(slow, receiver, sent++, 1);
    tick(receiver, Duration.ofSeconds(25));

    await(() -> downloadGone(receiver));
  }

  private static UpdateRecord smallApk() {
    return UpdateV24Fixture.record(Artifact.APK, TS, SMALL);
  }

  @Test
  void aPausedSenderDoesNotCountAsWaiting() throws Exception {
    Node receiver = receiver();
    Scripted paused = requested(receiver);
    paused.send(ANSWER, firstPart());
    paused.settle();
    Scripted slow = new Scripted(receiver);
    slow.send(OFFER, smallOffer());
    slow.settle();
    pass(receiver, Duration.ofSeconds(31), paused, slow);
    await(() -> slow.requests.size() == 1);
    deliver(slow, receiver, 0, 1);

    pass(receiver, Duration.ofSeconds(29), paused, slow);
    deliver(slow, receiver, 1, 1);
    pass(receiver, Duration.ofSeconds(29), paused, slow);
    deliver(slow, receiver, 2, 1);
    // the pause is over now, and the minute of the minimum rate starts over
    pass(receiver, Duration.ofSeconds(29), paused, slow);

    assertThat(written(receiver)).isEqualTo(3L * PART);
  }

  @Test
  void anInstalledOfferDoesNotWait() throws Exception {
    byte[] apk = TINY_APK;
    UpdateRecord record = UpdateV24Fixture.record(Artifact.APK, TS, apk);
    Node receiver = receiver();
    Scripted sender = new Scripted(receiver);
    sender.send(OFFER, UpdateV24Fixture.offer(Artifact.APK, record));
    await(() -> sender.requests.size() == 1);
    Scripted other = new Scripted(receiver);
    other.send(OFFER, UpdateV24Fixture.offer(Artifact.APK, record));
    other.settle();
    sender.send(ANSWER, UpdateV24Fixture.part(Artifact.APK, record, apk.length, 0, apk));
    await(() -> other.offers.size() == 1);
    Scripted slow = requested(receiver);

    deliver(slow, receiver, 0, 1);
    for (int part = 1; part < 4; part++) {
      pass(receiver, Duration.ofSeconds(25), sender, other, slow);
      deliver(slow, receiver, part, 1);
    }

    assertThat(other.requests).isEmpty();
  }

  @Test
  void anUpdateThatCannotBeInstalledIsNotFetchedAgainAtOnce() throws Exception {
    Files.createDirectories(fixture.install.toPath().resolve("in the way"));
    Node receiver = receiver();
    Scripted sender = requested(receiver);

    sender.send(ANSWER, firstPart());
    sendRest(sender);
    await(() -> downloadGone(receiver));

    pass(receiver, Duration.ofMinutes(4), sender);
    assertThat(sender.requests).hasSize(1);
    // just past the pause: a minute later the node would ask a third time
    pass(receiver, Duration.ofSeconds(61), sender);
    await(() -> sender.requests.size() == 2);
  }

  @Test
  void afterAFailedWriteTheNodeWaitsAndKeepsTheConnection() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    Scripted other = new Scripted(receiver);
    other.send(OFFER, smallOffer());
    other.settle();
    fixture.onWrite(
        file -> {
          throw new UncheckedIOException(new IOException("no space left"));
        });

    sender.send(ANSWER, firstPart());
    await(() -> downloadGone(receiver));
    sender.send(ANSWER, part(SMALL.length, PART, PART));
    quiet(sender);

    assertThat(sender.isClosed()).isFalse();
    assertThat(other.requests).isEmpty();
    pass(receiver, Duration.ofMinutes(4), sender, other);
    assertThat(other.requests).isEmpty();
    assertThat(sender.requests).hasSize(1);
    fixture.onWrite(file -> {});
    pass(receiver, Duration.ofSeconds(61), sender, other);

    // over the same connection, without a new offer: it has waited longer than the other one
    await(() -> sender.requests.size() == 2);
    sender.send(ANSWER, firstPart());
    sendRest(sender);
    assertThat(fixture.restart.await(20, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void aHangingDiskStopsNeitherTheTimerNorTheEndOfAConnection() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    Scripted bystander = new Scripted(receiver);
    CountDownLatch writing = new CountDownLatch(1);
    CountDownLatch disk = new CountDownLatch(1);
    latches.add(disk);
    fixture.onWrite(
        file -> {
          writing.countDown();
          try {
            disk.await(60, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        });
    sender.send(ANSWER, firstPart());
    assertThat(writing.await(10, TimeUnit.SECONDS)).isTrue();

    assertTimeoutPreemptively(Duration.ofSeconds(5), () -> tick(receiver, Duration.ofSeconds(31)));
    bystander.link.close("while the disk hangs");
    await(() -> receiver.established().size() == 1);
    // the selector still serves
    new Scripted(receiver).settle();

    disk.countDown();
    await(() -> downloadGone(receiver));
  }

  @Test
  void aFileThatHasGrownIsNotReadAndNobodyIsBlamed() throws Exception {
    Node receiver = receiver();
    Scripted sender = requested(receiver);
    fixture.onWrite(
        file -> {
          try {
            Files.write(file, new byte[2 * PART], StandardOpenOption.APPEND);
          } catch (IOException e) {
            throw new UncheckedIOException(e);
          }
        });

    sender.send(ANSWER, part(100, 0, 100));
    await(() -> downloadGone(receiver));
    sender.settle();

    assertThat(sender.isClosed()).isFalse();
    assertThat(fixture.install).doesNotExist();
  }

  @Test
  void whatWasLeftADayAgoIsRemovedAtStart() throws Exception {
    Node node = node(new Settings24());
    node.links.stop();
    Path directory = fixture.install.toPath().getParent();
    Path old = directory.resolve("update.1.part");
    Path oldApk = directory.resolve("android.apk.2.part");
    Path young = directory.resolve("update.3.part");
    Path other = directory.resolve("update.notes.part");
    long day = Duration.ofHours(24).toMillis();
    for (Path file : List.of(old, oldApk, young, other)) {
      Files.write(file, new byte[10]);
      long age = file.equals(young) ? day - 60_000 : day + 60_000;
      Files.setLastModifiedTime(file, FileTime.fromMillis(System.currentTimeMillis() - age));
    }

    new UpdateExchangeV24(node.context, System::nanoTime);

    assertThat(old).doesNotExist();
    assertThat(oldApk).doesNotExist();
    assertThat(young).exists();
    assertThat(other).exists();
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

  /** A large jar on a slow line, with a node that takes the upload and stops reading. */
  private final class Upload {
    final byte[] jar = content(UPLOADED);
    final Node publisher;
    final UpdateRecord record;
    final Scripted holder;

    Upload() throws IOException {
      publisher = slowLinePublisher(jar);
      record = UpdateV24Fixture.record(Artifact.NODE_JAR, TS, jar);
      holder = stopping();
      ask(holder, record);
      await(() -> holder.parts.size() == 1);
      await(() -> linkTo(publisher, holder.node).backlog() > MARK);
    }

    Scripted stopping() {
      Scripted receiver = new Scripted(publisher);
      receiver.stops = true;
      return receiver;
    }
  }

  @Test
  void aRequestFromTheSourceOfARunningUploadIsSkipped() throws Exception {
    Upload upload = new Upload();
    Scripted next = new Scripted(upload.publisher);
    ask(next, upload.record);
    next.settle();
    Thread.sleep(200);
    assertThat(next.parts).isEmpty();
    assertThat(next.offers).hasSize(1);

    upload.holder.link.close("gone");
    await(
        () -> {
          ask(next, upload.record);
          next.settle();
          return !next.parts.isEmpty();
        });
  }

  @Test
  void bundleAnswersFitBesideAnUploadOnAStandingLine() throws Exception {
    Upload upload = new Upload();
    LinkV24 link = linkTo(upload.publisher, upload.holder.node);
    Thread.sleep(200);
    assertThat(link.backlog()).isLessThanOrEqualTo(MOST_WAITING);

    for (int i = 0; i < 4; i++) {
      assertThat(link.send(CommandV24.KEY_BUNDLE_ANSWER.type(), new byte[41_000])).isTrue();
    }

    assertThat(link.state()).isEqualTo(LinkV24.State.ESTABLISHED);
  }

  @Test
  void anUploadEndsWhenTheFileBecomesShorter() throws Exception {
    Upload upload = new Upload();

    try (RandomAccessFile file = new RandomAccessFile(fixture.jar, "rw")) {
      file.setLength(1);
    }
    upload.holder.stops = false;
    upload.holder.reading.countDown();

    await(() -> linkTo(upload.publisher, upload.holder.node).backlog() == 0);
    upload.holder.settle();
    assertThat(upload.holder.parts.size()).isLessThan(upload.jar.length / PART);
    assertThat(upload.holder.isClosed()).isFalse();
  }

  @Test
  void aNewApkIsOfferedToTheOtherConnections() throws Exception {
    byte[] apk = TINY_APK;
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

    sender.send(OFFER, smallOffer());
    sender.send(CommandV24.PING.type(), new byte[0]);

    await(() -> linkTo(plain, sender.node).commandsSkipped() == 1);
    assertThat(sender.requests).isEmpty();
    assertThat(sender.isClosed()).isFalse();
  }
}
