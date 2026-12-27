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
import java.nio.file.Files;
import java.time.Duration;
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

/** The time limits of an upload, with connections whose speed the test sets part by part. */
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
    final Semaphore room = new Semaphore(0);
    final AtomicInteger parts = new AtomicInteger();
    final AtomicInteger offers = new AtomicInteger();
    volatile boolean closed;

    /** The parts the upload has counted: it looks at the backlog only after that. */
    volatile int counted;

    Line(int number) {
      super("127.0.0.1", number);
      byte[] bytes = new byte[Fingerprint.LENGTH];
      bytes[0] = (byte) number;
      node = new Fingerprint(bytes);
      lines.add(this);
    }

    @Override
    public Fingerprint fingerprintOfNodeV24() {
      return node;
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
      if (command == Command.UPDATE_V2_ANSWER) {
        room.acquireUninterruptibly();
        parts.incrementAndGet();
      } else {
        offers.incrementAndGet();
      }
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

  private void ask(Line line) {
    uploads.requested(line, Artifact.NODE_JAR, record);
  }

  /**
   * So many parts in so many seconds, unless the upload ends first and {@code next} hears of it.
   */
  private void send(Line line, int parts, int seconds) {
    send(line, parts, seconds, () -> false);
  }

  private void send(Line line, int parts, int seconds, BooleanSupplier over) {
    int target = line.parts.get() + parts;
    line.room.release(parts);
    await(() -> line.counted == target || over.getAsBoolean());
    clock.addAndGet(Duration.ofSeconds(seconds).toNanos());
    pause(10);
  }

  @Test
  void anUploadBelowTheMinimumRateGivesWayOnlyToAWaitingNode() {
    Line slow = new Line(1);
    ask(slow);
    // 4 parts in 20 s are below 16 KiB/s
    for (int round = 0; round < 6; round++) {
      send(slow, 4, 20);
    }
    Line next = new Line(2);
    ask(next);
    await(() -> next.offers.get() == 1);

    for (int round = 0; round < 4; round++) {
      send(slow, 4, 20, () -> next.offers.get() > 1);
    }

    await(() -> next.offers.get() == 2);
  }

  @Test
  void anUploadEndsAfterAnHour() {
    Line slow = new Line(1);
    ask(slow);
    // a part every 29 s: it never stalls
    for (int part = 0; part < 124; part++) {
      send(slow, 1, 29);
    }
    Line next = new Line(2);
    ask(next);
    await(() -> next.offers.get() == 1);

    send(slow, 1, 5);

    await(() -> next.offers.get() == 2);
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
