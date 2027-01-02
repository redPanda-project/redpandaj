package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.transport.Peer;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the receiving side keeps of connections and nodes. */
class UpdateExchangeV24Test {

  @TempDir File directory;

  private final Executor pool = UpdateTransfer.updateTaskPool;
  private final AtomicLong clock = new AtomicLong();
  private ServerContext context;
  private UpdateV24Fixture fixture;
  private UpdateExchangeV24 exchange;
  private byte[] offer;

  /** A connection that counts the requests it gets. */
  private static final class Line extends Peer {
    private final Fingerprint node;
    boolean connected = true;
    boolean lightClient;
    int offers;
    int requests;

    Line(int number) {
      super("127.0.0.1", number);
      node = new Fingerprint(ByteBuffer.allocate(Fingerprint.LENGTH).putInt(number).array());
    }

    @Override
    public Fingerprint fingerprintOfNodeV24() {
      return node;
    }

    @Override
    public boolean isConnected() {
      return connected;
    }

    @Override
    public boolean isLightClient() {
      return lightClient;
    }

    @Override
    public boolean fitsFrame(byte command, int length) {
      return true;
    }

    @Override
    public boolean enqueueFrame(byte command, byte[] body) {
      if (command == Command.UPDATE_V2_OFFER) {
        offers++;
      }
      if (command == Command.UPDATE_V2_REQUEST) {
        requests++;
      }
      return true;
    }

    @Override
    public void disconnect(String reason) {
      connected = false;
    }
  }

  @BeforeEach
  void setUp() {
    fixture = new UpdateV24Fixture(directory);
    UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
    context = ServerContext.buildDefaultServerContext();
    UpdateStartup.start(context, UpdateV24Fixture.root());
    exchange = new UpdateExchangeV24(context, clock::get);
    offer =
        UpdateV24Fixture.offer(
            Artifact.NODE_JAR,
            UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, new byte[10]));
  }

  @AfterEach
  void tearDown() {
    UpdateTransfer.updateTaskPool = pool;
    fixture.close();
  }

  private Line offering(int number) {
    Line line = new Line(number);
    exchange.attached(line);
    exchange.offered(line, offer);
    return line;
  }

  /** A node that breaks a rule, so that something is remembered of it. */
  private void breakRule(int number) {
    Line line = new Line(number);
    exchange.attached(line);
    exchange.offered(line, new byte[1]);
    assertThat(line.connected).isFalse();
    exchange.closed(line);
  }

  @Test
  void onlySoManyNodesAreRemembered() {
    breakRule(1);
    for (int number = 2; number <= UpdateExchangeV24.REMEMBERED_NODES; number++) {
      breakRule(number);
    }
    Line blocked = offering(1);
    assertThat(blocked.requests).isZero();
    exchange.closed(blocked);

    // the one not seen longest is the second now
    breakRule(UpdateExchangeV24.REMEMBERED_NODES + 1);

    assertThat(offering(2).requests).isEqualTo(1);
  }

  private void pass(Duration time) {
    clock.addAndGet(time.toNanos());
    exchange.tick();
  }

  /** The line is asked again when the pause of so many minutes is over, not before. */
  private void assertAskedAfter(Line line, int minutes) {
    int before = line.requests;
    pass(Duration.ofMinutes(minutes).minusSeconds(1));
    assertThat(line.requests).isEqualTo(before);
    pass(Duration.ofSeconds(1));
    assertThat(line.requests).isEqualTo(before + 1);
  }

  private void deliver(Line line, Artifact artifact, UpdateRecord record, byte[] file) {
    exchange.received(line, UpdateV24Fixture.part(artifact, record, file.length, 0, file));
  }

  @Test
  void theNodeWaitsEverLongerAfterItsOwnFailuresUntilAnInstallation() {
    byte[] file = new byte[10];
    UpdateRecord record = UpdateV24Fixture.record(Artifact.APK, UpdateV24Fixture.TS, file);
    Line line = new Line(1);
    exchange.attached(line);
    exchange.offered(line, UpdateV24Fixture.offer(Artifact.APK, record));
    Consumer<Path> full =
        path -> {
          throw new UncheckedIOException(new IOException("no space left"));
        };
    fixture.onWrite(full);
    for (int minutes : new int[] {5, 10, 20, 40, 80, 160, 160}) {
      deliver(line, Artifact.APK, record, file);
      assertAskedAfter(line, minutes);
    }
    fixture.onWrite(path -> {});
    deliver(line, Artifact.APK, record, file);
    assertThat(fixture.apk).hasBinaryContent(file);

    UpdateRecord jar = UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, file);
    pass(Duration.ofSeconds(61));
    exchange.offered(line, UpdateV24Fixture.offer(Artifact.NODE_JAR, jar));
    fixture.onWrite(full);
    deliver(line, Artifact.NODE_JAR, jar, file);

    assertAskedAfter(line, 5);
  }

  @Test
  void afterAFileThatCannotBeCreatedTheNodeWaits() throws IOException {
    Path missing = directory.toPath().resolve("missing");
    System.setProperty(UpdateTransfer.INSTALL_PATH_PROPERTY, missing.resolve("update").toString());
    Line line = offering(1);
    assertThat(line.requests).isZero();
    Files.createDirectory(missing);

    pass(Duration.ofMinutes(5).minusSeconds(1));
    assertThat(line.requests).isZero();
    pass(Duration.ofSeconds(1));

    assertThat(line.requests).isEqualTo(1);
  }

  /** Another node of the process installed a newer file while this one was downloading. */
  @Test
  void aNewerFileFromAnotherNodeIsNoFailureAndEndsTheOffersItCovers() {
    byte[] file = new byte[10];
    UpdateRecord old = UpdateV24Fixture.record(Artifact.APK, UpdateV24Fixture.TS, file);
    UpdateRecord newer = UpdateV24Fixture.record(Artifact.APK, UpdateV24Fixture.TS + 1, file);
    context.setLocalSettings(new LocalSettings());
    Line downloading = new Line(1);
    exchange.attached(downloading);
    exchange.offered(downloading, UpdateV24Fixture.offer(Artifact.APK, old));
    Line other = new Line(2);
    exchange.attached(other);
    exchange.offered(other, UpdateV24Fixture.offer(Artifact.APK, newer));
    context.getUpdateSettings().setUpdateAndroidV2(newer);

    deliver(downloading, Artifact.APK, old, file);
    exchange.offered(other, offer);

    // neither a pause nor a turn spent on the offer that is covered
    assertThat(other.requests).isEqualTo(1);
  }

  /** A record from the future is no installation: the offer stays and the node waits. */
  @Test
  void aFailedInstallationIsNotHiddenByARecordFromTheFuture() throws IOException {
    byte[] file = new byte[10];
    UpdateRecord record = UpdateV24Fixture.record(Artifact.APK, UpdateV24Fixture.TS, file);
    long future = System.currentTimeMillis() + 2 * UpdateTransfer.MAX_FUTURE_SKEW_MS;
    context.setLocalSettings(new LocalSettings());
    context
        .getUpdateSettings()
        .setUpdateAndroidV2(UpdateV24Fixture.record(Artifact.APK, future, file));
    Path blocked = UpdateTransfer.updateApkTmpPath(UpdateTransfer.updateApkPath());
    Files.createDirectory(blocked);
    Line line = new Line(1);
    exchange.attached(line);
    exchange.offered(line, UpdateV24Fixture.offer(Artifact.APK, record));
    assertThat(line.requests).isEqualTo(1);

    deliver(line, Artifact.APK, record, file);

    assertThat(fixture.apk).doesNotExist();
    assertAskedAfter(line, 5);

    Files.delete(blocked);
    deliver(line, Artifact.APK, record, file);
    assertThat(fixture.apk).hasBinaryContent(file);
  }

  @Test
  void noPartIsTakenAfterTheLastOne() {
    byte[] file = new byte[10];
    UpdateRecord record = UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, file);
    Line line = offering(1);
    // the installation does not come to run
    UpdateTransfer.updateTaskPool = task -> {};
    deliver(line, Artifact.NODE_JAR, record, file);
    assertThat(line.connected).isTrue();

    deliver(line, Artifact.NODE_JAR, record, file);

    assertThat(line.connected).isFalse();
  }

  @Test
  void aLightClientIsOfferedNothing() throws IOException {
    byte[] jar = new byte[10];
    Files.write(fixture.jar.toPath(), jar);
    context
        .getLocalSettings()
        .setUpdateV2(UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, jar));
    Line node = new Line(1);
    Line client = new Line(2);
    client.lightClient = true;

    exchange.attached(node);
    exchange.attached(client);

    assertThat(node.offers).isEqualTo(1);
    assertThat(client.offers).isZero();
  }

  @Test
  void nothingIsKeptOfAConnectionThatIsGone() {
    Line gone = new Line(1);
    gone.connected = false;

    exchange.attached(gone);
    exchange.offered(gone, offer);

    assertThat(gone.requests).isZero();
  }
}
