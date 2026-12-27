package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import im.redpanda.App;
import im.redpanda.crypto.identity.BundleCacheSnapshot;
import im.redpanda.crypto.identity.BundleContent;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.StoreException;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.ops.Job;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The identity files and their wiring into the start of the node. */
class OwnIdentityStartupTest {

  private static final long NOW = 1_800_000_000L;
  private static final int PORT = 4711;

  @TempDir File directory;

  private static ServerContext context(boolean protocol24) {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(protocol24);
    return context;
  }

  private static IdentityState state() {
    return new IdentityState(
        List.of(new byte[] {1, 2, 3}),
        new byte[] {4},
        7,
        List.of(new byte[] {5, 6, 7}),
        List.of(new byte[] {8, 9, 10}),
        null);
  }

  private static String permissions(File file) throws IOException {
    return PosixFilePermissions.toString(Files.getPosixFilePermissions(file.toPath()));
  }

  @Test
  void withTheSwitchOffNothingHappens() {
    ServerContext context = context(false);
    List<Job> jobs = new ArrayList<>();

    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);

    assertThat(jobs).isEmpty();
    assertThat(context.getOwnIdentity()).isNull();
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void anUnreadableFileIsLeftByteForByte() throws Exception {
    File file = new IdentityAnchorFile(directory, PORT).file();
    byte[] garbage =
        "{\"format\":\"redpanda-identity-anchor\",\"version\":2}".getBytes(StandardCharsets.UTF_8);
    Files.write(file.toPath(), garbage);
    ServerContext context = context(true);
    List<Job> jobs = new ArrayList<>();

    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);
    // no signing and no new identity: the run only logs, and the next one tries again
    jobs.get(0).run();
    jobs.get(0).run();

    assertThat(context.getOwnIdentity().current()).isEmpty();
    assertThat(Files.readAllBytes(file.toPath())).isEqualTo(garbage);
    assertThat(directory.list()).containsExactly(file.getName());
  }

  /** The real algorithms: the job has to stay scheduled and follow the clock on a later tick. */
  @Test
  void theJobLooksEveryMinuteAndFollowsACorrectedClock() throws Exception {
    ServerContext context = context(true);
    AtomicLong clock = new AtomicLong(0);
    List<Job> jobs = new ArrayList<>();
    OwnIdentityStartup.start(context, directory, clock::get, jobs::add);
    Job job = jobs.get(0);
    assertThat(job.getReRunDelay()).isEqualTo(Duration.ofMinutes(1).toMillis());
    job.run();
    long seq = content(context).seq();

    for (long time : new long[] {NOW, NOW + Duration.ofDays(200).toSeconds(), NOW}) {
      clock.set(time);
      job.run();

      BundleContent content = content(context);
      assertThat(content.seq()).isGreaterThan(seq);
      assertThat(content.notAfter()).isEqualTo(time + Duration.ofDays(30).toSeconds());
      seq = content.seq();
    }

    // an hour of ticks, so that the job may sign again if it wanted to
    for (int tick = 0; tick < 60; tick++) {
      job.run();
    }

    // nothing due: neither the file is touched nor anything logged
    File file = new IdentityAnchorFile(directory, PORT).file();
    Files.delete(file.toPath());
    try (LogCapture log = new LogCapture()) {
      job.run();
      job.run();
      assertThat(log.messages).isEmpty();
    }
    assertThat(file).doesNotExist();
  }

  private static BundleContent content(ServerContext context) {
    return context.getOwnIdentity().current().orElseThrow().content();
  }

  /** The messages the wiring logs from this thread while the capture is open. */
  private static final class LogCapture extends AbstractAppender implements AutoCloseable {
    final List<String> messages = new CopyOnWriteArrayList<>();
    private final long thread = Thread.currentThread().threadId();
    private final LoggerContext context = (LoggerContext) LogManager.getContext(false);

    LogCapture() {
      super("OwnIdentityStartupTestAppender", null, null, true, Property.EMPTY_ARRAY);
      start();
      LoggerConfig config = new LoggerConfig(OwnIdentityStartup.class.getName(), Level.ALL, false);
      config.addAppender(this, Level.ALL, null);
      context.getConfiguration().addLogger(OwnIdentityStartup.class.getName(), config);
      context.updateLoggers();
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == thread) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    }

    @Override
    public void close() {
      context.getConfiguration().removeLogger(OwnIdentityStartup.class.getName());
      context.updateLoggers();
      stop();
    }
  }

  @Test
  void aFailureIsRetriedOnTheNextTickAndThenHourly() throws Exception {
    File file = new IdentityAnchorFile(directory, PORT).file();
    Files.writeString(file.toPath(), "not an identity");
    List<Job> jobs = new ArrayList<>();
    ServerContext context = context(true);
    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);
    Job job = jobs.get(0);
    try (LogCapture log = new LogCapture()) {
      job.run();
      job.run();
      assertThat(log.messages).hasSize(2);

      // repaired, but the next attempt is an hour after the second failure
      Files.delete(file.toPath());
      for (int tick = 1; tick < 60; tick++) {
        job.run();
      }
      assertThat(log.messages).hasSize(2);
      assertThat(file).doesNotExist();

      job.run();
    }
    assertThat(context.getOwnIdentity().current()).isPresent();
  }

  @Test
  void aClockThatKeepsJumpingDoesNotMakeTheNodeSignAllDay() {
    AtomicLong clock = new AtomicLong();
    AtomicLong signedAt = new AtomicLong();
    List<Integer> signedAtTick = new ArrayList<>();
    AtomicInteger tick = new AtomicInteger();
    // signs when the clock is half a lifetime away from the last signature, as a node does
    Job job =
        OwnIdentityStartup.refreshJob(
            context(true),
            () -> {
              if (Math.abs(clock.get() - signedAt.get()) < Duration.ofDays(15).toSeconds()) {
                return Optional.empty();
              }
              signedAt.set(clock.get());
              signedAtTick.add(tick.get());
              return Optional.of("signed");
            });

    for (; tick.get() < 1440; tick.incrementAndGet()) {
      clock.set(tick.get() % 2 == 0 ? NOW : NOW + Duration.ofDays(200).toSeconds());
      job.run();
    }

    assertThat(signedAtTick).startsWith(0, 1, 2, 3);
    assertThat(signedAtTick).hasSizeBetween(20, 4 + 24);
    // after the first four, each one had to wait for its own hour
    for (int i = 4; i < signedAtTick.size(); i++) {
      assertThat(signedAtTick.get(i)).isGreaterThanOrEqualTo(60 * (i - 3));
    }

    // one correction of the clock is followed within the minute after a quiet spell
    clock.set(signedAt.get());
    for (int quiet = 0; quiet < 240; quiet++) {
      job.run();
    }
    clock.set(signedAt.get() + Duration.ofDays(200).toSeconds());
    int before = signedAtTick.size();
    job.run();
    assertThat(signedAtTick).hasSize(before + 1);
  }

  @Test
  void anyFailureBacksOffAndASuccessStartsAfresh() {
    for (Exception failure :
        List.of(new StoreException("disk full"), new IllegalStateException("exhausted"))) {
      AtomicInteger attempts = new AtomicInteger();
      AtomicBoolean failing = new AtomicBoolean(true);
      Job job =
          OwnIdentityStartup.refreshJob(
              context(true),
              () -> {
                attempts.incrementAndGet();
                if (!failing.get()) {
                  return Optional.empty();
                }
                if (failure instanceof RuntimeException unchecked) {
                  throw unchecked;
                }
                throw (StoreException) failure;
              });

      // at once, on the next tick, then hourly, also after the third failure
      run(job, 2);
      assertThat(attempts).hasValue(2);
      for (int hour = 1; hour <= 3; hour++) {
        run(job, 59);
        assertThat(attempts).hasValue(1 + hour);
        run(job, 1);
        assertThat(attempts).hasValue(2 + hour);
      }

      failing.set(false);
      run(job, 60);
      assertThat(attempts).hasValue(6);

      // a single failure much later is retried on the next tick again
      failing.set(true);
      run(job, 2);
      assertThat(attempts).as(failure.toString()).hasValue(8);
    }
  }

  private static void run(Job job, int ticks) {
    for (int i = 0; i < ticks; i++) {
      job.run();
    }
  }

  @Test
  void aLinkInPlaceOfTheIdentityFileIsNeitherReadAsAbsentNorReplaced() throws Exception {
    IdentityAnchorFile file = new IdentityAnchorFile(directory, PORT);
    Path link = file.file().toPath();
    Path target = directory.toPath().resolve("elsewhere");
    for (boolean targetExists : new boolean[] {false, true}) {
      Files.deleteIfExists(link);
      if (targetExists) {
        new IdentityAnchorFile(directory, PORT + 1).save(state());
        Files.move(new IdentityAnchorFile(directory, PORT + 1).file().toPath(), target);
      }
      Files.createSymbolicLink(link, target);

      assertThatThrownBy(file::load).isInstanceOf(StoreException.class);
      assertThatThrownBy(() -> file.save(state())).isInstanceOf(StoreException.class);

      assertThat(Files.isSymbolicLink(link)).isTrue();
      assertThat(Files.exists(target)).isEqualTo(targetExists);
    }
  }

  @Test
  void aLinkInPlaceOfTheCacheFileIsNotReplaced() throws Exception {
    KeyBundleCacheFile file = new KeyBundleCacheFile(directory, PORT);
    Path link = file.file().toPath();
    Files.createSymbolicLink(link, directory.toPath().resolve("elsewhere"));

    assertThatThrownBy(() -> file.save(new BundleCacheSnapshot(List.of())))
        .isInstanceOf(StoreException.class);

    assertThat(Files.isSymbolicLink(link)).isTrue();
  }

  @Test
  void aFileThatCannotBeLookedAtIsNotAnAbsentOne() throws Exception {
    Path closed = Files.createDirectory(directory.toPath().resolve("closed"));
    IdentityAnchorFile file = new IdentityAnchorFile(closed.toFile(), PORT);
    Files.setPosixFilePermissions(closed, PosixFilePermissions.fromString("---------"));
    try {
      // not so for a superuser
      assumeThat(Files.isExecutable(closed)).isFalse();

      assertThatThrownBy(file::load).isInstanceOf(StoreException.class);
    } finally {
      Files.setPosixFilePermissions(closed, PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  void theStartOfTheNodeAndOfTheTestNodeUseTheWiring() throws Exception {
    for (Class<?> launcher : new Class<?>[] {App.class, testNodeLauncher()}) {
      assertThat(new ClassFileImporter().importClass(launcher).getMethodCallsFromSelf())
          .as(launcher.getSimpleName())
          .anyMatch(
              call ->
                  call.getTargetOwner().isEquivalentTo(OwnIdentityStartup.class)
                      && call.getName().equals("start"));
    }
  }

  private static Class<?> testNodeLauncher() throws ClassNotFoundException {
    return Class.forName("im.redpanda.testutil.TestNodeLauncher");
  }

  @Test
  void theIdentityFileKeepsTheStateAndIsForItsOwnerOnly() throws Exception {
    IdentityAnchorFile file = new IdentityAnchorFile(directory, PORT);
    assertThat(file.load()).isEmpty();
    // left over from a crash, and wider open than it may be
    File tmp = new File(directory, file.file().getName() + ".tmp");
    Files.writeString(tmp.toPath(), "left over");
    Files.setPosixFilePermissions(tmp.toPath(), PosixFilePermissions.fromString("rw-rw-rw-"));

    file.save(state());

    IdentityState loaded = file.load().orElseThrow();
    assertThat(loaded.seq()).isEqualTo(7);
    assertThat(loaded.powNonce()).containsExactly(4);
    assertThat(loaded.anchorKeys()).containsExactly(new byte[] {1, 2, 3});
    assertThat(loaded.sigKeys()).containsExactly(new byte[] {5, 6, 7});
    assertThat(loaded.kemKeys()).containsExactly(new byte[] {8, 9, 10});
    assertThat(loaded.signedBundle()).isNull();
    assertThat(permissions(file.file())).isEqualTo("rw-------");
    assertThat(directory.list()).containsExactly(file.file().getName());
    assertThat(Files.readString(file.file().toPath()))
        .startsWith("{\"format\":\"redpanda-identity-anchor\",\"version\":1,");
  }

  @Test
  void aDamagedIdentityFileIsAnErrorThatNamesItAndNoContent() throws Exception {
    IdentityAnchorFile file = new IdentityAnchorFile(directory, PORT);
    for (String damaged :
        List.of(
            "",
            "secretsecret",
            "{\"format\":\"redpanda-identity-anchor\",\"version\":1,\"seq\":1}",
            "{\"format\":\"redpanda-identity-anchor\",\"version\":1,\"anchorKeys\":[{}]}")) {
      Files.writeString(file.file().toPath(), damaged);

      assertThatThrownBy(file::load)
          .isInstanceOf(StoreException.class)
          .hasMessageContaining(file.file().getName())
          .hasMessageNotContaining("secretsecret")
          .hasNoCause();
    }
  }

  @Test
  void theCacheFileKeepsItsEntriesAndStartsEmptyIfUnreadable() throws Exception {
    KeyBundleCacheFile file = new KeyBundleCacheFile(directory, PORT);
    assertThat(file.load().entries()).isEmpty();

    file.save(
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(new byte[] {1}, 2, new byte[] {3}, 4, null),
                new BundleCacheSnapshot.Entry(
                    new byte[] {5}, 6, new byte[] {7}, 8, new byte[] {9}))));

    List<BundleCacheSnapshot.Entry> loaded = file.load().entries();
    assertThat(loaded).extracting(BundleCacheSnapshot.Entry::seq).containsExactly(2L, 6L);
    assertThat(loaded.get(0).signedBundle()).isNull();
    assertThat(loaded.get(1).fingerprint()).containsExactly(5);
    assertThat(loaded.get(1).bundleHash()).containsExactly(7);
    assertThat(loaded.get(1).keepUntil()).isEqualTo(8);
    assertThat(loaded.get(1).signedBundle()).containsExactly(9);
    assertThat(permissions(file.file())).isEqualTo("rw-------");

    Files.writeString(
        file.file().toPath(),
        "{\"format\":\"redpanda-key-bundle-cache\",\"version\":1,\"entries\":[{}]}");
    assertThat(file.load().entries()).isEmpty();
    Files.writeString(file.file().toPath(), "not json");
    assertThat(file.load().entries()).isEmpty();
  }

  /** Takes the tasks of a job, for the test to run when it likes. */
  private static final class Scheduled implements OwnIdentityStartup.Later {
    final Deque<Runnable> tasks = new ArrayDeque<>();
    final List<Long> delays = new ArrayList<>();

    @Override
    public void run(Runnable task, long delayMillis) {
      tasks.add(task);
      delays.add(delayMillis);
    }

    void runNext() {
      tasks.remove().run();
    }
  }

  private static OwnIdentityStartup.Refresh counting(AtomicInteger runs, AtomicBoolean failing) {
    return () -> {
      runs.incrementAndGet();
      if (failing.get()) {
        throw new StoreException("disk full");
      }
      return Optional.of("signed");
    };
  }

  @Test
  void aWakeUpRunsAtOnceAfterFailedTicks() {
    AtomicInteger runs = new AtomicInteger();
    AtomicBoolean failing = new AtomicBoolean(true);
    Scheduled later = new Scheduled();
    OwnIdentityStartup.RefreshJob job =
        OwnIdentityStartup.refreshJob(context(true), counting(runs, failing), later);
    run(job, 3);
    assertThat(runs).hasValue(2);

    failing.set(false);
    job.wake();
    assertThat(runs).as("not on the thread that wakes").hasValue(2);
    later.runNext();
    assertThat(runs).hasValue(3);
    // and the ticks are not held back any more
    job.run();
    assertThat(runs).hasValue(4);
  }

  @Test
  void aWakeUpSignsAlsoWhenTheTicksHaveUsedUpTheirSignatures() {
    AtomicInteger runs = new AtomicInteger();
    Scheduled later = new Scheduled();
    OwnIdentityStartup.RefreshJob job =
        OwnIdentityStartup.refreshJob(context(true), counting(runs, new AtomicBoolean()), later);
    run(job, 10);
    assertThat(runs).hasValue(4);

    for (int wake = 1; wake <= 10; wake++) {
      job.wake();
      later.runNext();
      assertThat(runs).hasValue(4 + wake);
    }
    // the wake-ups neither used up the ticks' signatures nor counted as ticks
    run(job, 50);
    assertThat(runs).hasValue(14);
    job.run();
    assertThat(runs).hasValue(15);
  }

  @Test
  void aWokenRunThatFailsIsRepeatedThreeTimes() {
    AtomicInteger runs = new AtomicInteger();
    AtomicBoolean failing = new AtomicBoolean(true);
    Scheduled later = new Scheduled();
    OwnIdentityStartup.RefreshJob job =
        OwnIdentityStartup.refreshJob(context(true), counting(runs, failing), later);

    job.wake();
    while (!later.tasks.isEmpty()) {
      later.runNext();
    }
    assertThat(runs).hasValue(4);
    assertThat(later.delays).containsExactly(0L, 5_000L, 30_000L, 120_000L);

    // a new wake-up starts afresh and makes a repetition that still waits pointless
    job.wake();
    later.runNext();
    Runnable stale = later.tasks.remove();
    job.wake();
    failing.set(false);
    later.runNext();
    stale.run();
    assertThat(runs).hasValue(6);
    assertThat(later.tasks).isEmpty();
  }

  @Test
  void wakeUpsDuringARunLeadToExactlyOneMore() throws Exception {
    for (boolean wokenFirst : new boolean[] {false, true}) {
      CountDownLatch inside = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      AtomicInteger runs = new AtomicInteger();
      AtomicInteger running = new AtomicInteger();
      AtomicInteger most = new AtomicInteger();
      List<Thread> woken = new CopyOnWriteArrayList<>();
      OwnIdentityStartup.RefreshJob job =
          OwnIdentityStartup.refreshJob(
              context(true),
              () -> {
                most.accumulateAndGet(running.incrementAndGet(), Math::max);
                if (runs.incrementAndGet() == 1) {
                  inside.countDown();
                  await(release);
                }
                running.decrementAndGet();
                return Optional.empty();
              },
              (task, delay) -> woken.add(Thread.ofPlatform().start(task)));
      Thread first;
      if (wokenFirst) {
        job.wake();
        first = woken.get(0);
      } else {
        first = Thread.ofPlatform().start(job);
      }
      await(inside);

      job.wake();
      job.wake();
      job.wake();
      release.countDown();
      first.join();
      for (Thread thread : woken) {
        thread.join();
      }

      assertThat(runs).hasValue(2);
      assertThat(most).hasValue(1);
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /**
   * The node as it starts: under the baseline its bundle says what it says without a policy, and an
   * applied policy wakes the job. Signs twice with the real algorithms.
   */
  @Test
  void theBundleFollowsThePolicyOfTheNode() throws Exception {
    List<Job> jobs = new ArrayList<>();
    ServerContext plain = context(true);
    OwnIdentityStartup.start(plain, directory, () -> NOW, jobs::add);
    assertThat(jobs).hasSize(1);
    jobs.get(0).run();
    BundleContent withoutPolicy = content(plain);

    TestPolicies policies = new TestPolicies(TestRoots.TESTNET);
    ServerContext context = context(true);
    context.setSuiteRegistry(TestPolicies.SUITES);
    context.setNodePolicy(TestNodePolicies.of(policies.service(1, new MemoryPolicyStore())));
    jobs.clear();
    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);
    assertThat(jobs).hasSize(2);
    jobs.get(0).run();

    // the same seq: the content under the baseline is the same, so nothing was signed
    BundleContent underBaseline = content(context);
    assertThat(underBaseline.seq()).isEqualTo(withoutPolicy.seq());
    assertThat(underBaseline.suites()).isEqualTo(withoutPolicy.suites());
    assertThat(context.getOwnIdentity().isPublishedFor(1)).isTrue();

    context.getNodePolicy().accept(policies.signed(2));

    long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (!context.getOwnIdentity().isPublishedFor(2) && System.nanoTime() < end) {
      Thread.onSpinWait();
    }
    assertThat(context.getOwnIdentity().isPublishedForCurrentPolicy()).isTrue();
    assertThat(content(context).seq()).isGreaterThan(underBaseline.seq());
    assertThat(content(context).sigKeys()).isEqualTo(withoutPolicy.sigKeys());
  }

  /** The highest seq of another node is still known after a restart. */
  @Test
  void theBundleCacheKeepsTheHighestSeqAcrossARestart() throws Exception {
    TestSpeakers speakers = new TestSpeakers();
    TestSpeakers.Node other = speakers.node();
    byte[] older = other.speaker().bundle().signedBundle();
    // half a lifetime later the other node renews
    speakers.now += Duration.ofDays(16).toSeconds();
    other.renew();
    byte[] newer = other.speaker().bundle().signedBundle();
    KeyBundleCacheFile file = new KeyBundleCacheFile(directory, PORT);
    BundleVerifier verifier = speakers.verifier();
    BundleCacheKeeper cache = new BundleCacheKeeper(verifier, file);

    verifier.verify(older);
    cache.saveIfChanged();
    assertThat(file.file()).as("not before what is stored was taken over").doesNotExist();
    cache.restore();
    verifier.verify(newer);
    cache.saveIfChanged();
    assertThat(file.file()).exists();
    Files.delete(file.file().toPath());
    cache.saveIfChanged();
    assertThat(file.file()).as("unchanged").doesNotExist();
    verifier.verify(speakers.node().speaker().bundle().signedBundle());
    cache.saveIfChanged();

    BundleVerifier restarted = speakers.verifier();
    new BundleCacheKeeper(restarted, file).restore();
    assertThatThrownBy(() -> restarted.verify(older)).isInstanceOf(BundleException.class);
    assertThat(restarted.find(other.speaker().fingerprint())).isPresent();

    Files.writeString(file.file().toPath(), "damaged");
    BundleVerifier empty = speakers.verifier();
    new BundleCacheKeeper(empty, file).restore();
    assertThat(empty.snapshot().entries()).isEmpty();
  }
}
