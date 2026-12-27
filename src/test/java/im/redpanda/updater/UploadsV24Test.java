package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateRecord;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.Peer;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The slots and time limits of uploads, with connections whose speed the test sets. */
class UploadsV24Test {

  @TempDir File directory;

  private final AtomicLong clock = new AtomicLong();
  private final List<Line> lines = new CopyOnWriteArrayList<>();
  private UpdateV24Fixture fixture;
  private UploadsV24 uploads;
  private UpdateRecord record;

  /** A connection that takes a part only when the test lets it. */
  private final class Line extends Peer {
    private final Fingerprint node;
    private final SourceRateLimiter.Source source;
    final Semaphore room = new Semaphore(0);
    final AtomicInteger parts = new AtomicInteger();
    volatile boolean closed;

    /** The parts the upload has counted: it looks at the backlog only after that. */
    volatile int counted = -1;

    Line(int node, int source) {
      super("127.0.0.1", node);
      byte[] bytes = new byte[Fingerprint.LENGTH];
      bytes[0] = (byte) node;
      this.node = new Fingerprint(bytes);
      this.source = new SourceRateLimiter.Source(false, source);
      lines.add(this);
    }

    @Override
    public Fingerprint fingerprintOfNodeV24() {
      return node;
    }

    @Override
    public SourceRateLimiter.Source sourceV24() {
      return source;
    }

    @Override
    public boolean isConnected() {
      return !closed;
    }

    @Override
    public int backlogBytesV24() {
      counted = parts.get();
      return room.availablePermits() > 0 ? 0 : Integer.MAX_VALUE;
    }

    @Override
    public boolean enqueueFrame(byte command, byte[] body) {
      room.acquireUninterruptibly();
      parts.incrementAndGet();
      return true;
    }
  }

  @BeforeEach
  void setUp() throws IOException {
    fixture = new UpdateV24Fixture(directory);
    byte[] jar = new byte[16 * 1024 * 1024];
    Files.write(fixture.jar.toPath(), jar);
    ServerContext context = ServerContext.buildDefaultServerContext();
    UpdateStartup.start(context, UpdateV24Fixture.root());
    record = UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, jar);
    LocalSettings settings = context.getLocalSettings();
    settings.setUpdateV2(record);
    uploads = new UploadsV24(context, new UpdateV2Handler(context), clock::get);
  }

  @AfterEach
  void tearDown() {
    lines.forEach(line -> line.closed = true);
    fixture.close();
  }

  private boolean ask(Line line) {
    return uploads.requested(line, Artifact.NODE_JAR, record);
  }

  /** An upload that runs and waits for room. */
  private Line uploading(int node) {
    Line line = new Line(node, node);
    assertThat(ask(line)).isTrue();
    await(() -> line.counted == 0);
    return line;
  }

  private void send(Line line) {
    int target = line.parts.get() + 1;
    line.room.release();
    await(() -> line.counted == target);
  }

  private void advance(Duration time) {
    clock.addAndGet(time.toNanos());
  }

  /** The slot of the node and source of this one is free again. */
  private void awaitEndOf(Line line) {
    await(() -> ask(new Line(line.getPort(), line.getPort())));
  }

  @Test
  void eachNodeAndEachSourceHasOneUpload() {
    uploading(1);

    assertThat(ask(new Line(1, 2))).isFalse();
    assertThat(ask(new Line(2, 1))).isFalse();
    assertThat(ask(new Line(2, 2))).isTrue();
  }

  @Test
  void aRequestDisplacesTheOldestUploadOnceItRunsLongerThanTenMinutes() throws Exception {
    List<Line> running = new ArrayList<>();
    for (int node = 1; node <= 8; node++) {
      running.add(uploading(node));
      advance(Duration.ofSeconds(1));
    }
    // all of them go on; the first one has run for 588 s then
    for (int round = 0; round < 29; round++) {
      advance(Duration.ofSeconds(20));
      running.forEach(this::send);
    }
    advance(Duration.ofSeconds(11));
    assertThat(ask(new Line(9, 9))).isFalse();
    advance(Duration.ofSeconds(1));
    assertThat(ask(new Line(9, 9))).isFalse();
    advance(Duration.ofMillis(1));

    assertThat(ask(new Line(9, 9))).isTrue();

    // the next one in age is not yet due, and only the oldest has ended
    assertThat(ask(new Line(10, 10))).isFalse();
    Thread.sleep(100);
    int before = running.get(0).parts.get();
    running.get(0).room.release();
    send(running.get(1));
    Thread.sleep(100);
    assertThat(running.get(0).parts.get()).isEqualTo(before);
  }

  @Test
  void oneUploadIsDisplacedInTenMinutes() {
    List<Line> running = new ArrayList<>();
    for (int node = 1; node <= 8; node++) {
      running.add(uploading(node));
    }
    keepGoing(running, 31);
    Line ninth = uploading(9);
    running.set(0, ninth);
    // the other seven are due for a long time now
    keepGoing(running, 29);
    advance(Duration.ofSeconds(19));
    assertThat(ask(new Line(10, 10))).isFalse();

    advance(Duration.ofSeconds(1));

    assertThat(ask(new Line(10, 10))).isTrue();
    assertThat(ask(new Line(11, 11))).isFalse();
  }

  /** So many times 20 s, after each of which every upload sends a part. */
  private void keepGoing(List<Line> running, int rounds) {
    for (int round = 0; round < rounds; round++) {
      advance(Duration.ofSeconds(20));
      running.forEach(this::send);
    }
  }

  @Test
  void anUploadEndsAfterThirtySecondsWithoutProgress() {
    Line stalled = uploading(1);
    advance(Duration.ofSeconds(29));
    pause(50);
    assertThat(ask(new Line(1, 1))).isFalse();

    advance(Duration.ofSeconds(1));

    awaitEndOf(stalled);
  }

  @Test
  void anUploadEndsAfterAnHour() {
    Line slow = uploading(1);
    // a part every 29 s: it never stalls
    for (int part = 0; part < 124; part++) {
      advance(Duration.ofSeconds(29));
      send(slow);
    }
    assertThat(ask(new Line(1, 1))).isFalse();

    advance(Duration.ofSeconds(4));

    awaitEndOf(slow);
  }

  @Test
  void theSlotOfAClosedConnectionIsFree() {
    Line gone = uploading(1);

    gone.closed = true;

    awaitEndOf(gone);
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).isLessThan(deadline);
      pause(1);
    }
  }

  private static void pause(int millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
