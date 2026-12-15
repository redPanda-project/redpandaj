package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.suite.MissingLibraryProviderFixture;
import im.redpanda.testutil.IsolatedNodeClasses;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The start-up check of the crypto core in {@link App#main}: a registry that cannot be built, or
 * whose ports fail their known-answer self test, stops the start with one fatal line naming the
 * cause, before any node state is touched.
 */
class AppCryptoStartCheckTest {

  private static final String LOGGER = App.class.getName();
  private static final String FATAL_PREFIX =
      "the crypto registry is not usable - redpanda cannot start";
  private static final String X25519_AGREEMENT =
      "org.bouncycastle.crypto.agreement.X25519Agreement";

  @TempDir Path temp;

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;

  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("AppCryptoStartCheckTestAppender", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == testThreadId) {
        events.add(event.toImmutable());
      }
    }
  }

  @BeforeEach
  void setUp() {
    testThreadId = Thread.currentThread().threadId();
    context = (LoggerContext) LogManager.getContext(false);
    appender = new CapturingAppender();
    appender.start();
    LoggerConfig loggerConfig = new LoggerConfig(LOGGER, Level.ALL, false);
    loggerConfig.addAppender(appender, Level.ALL, null);
    context.getConfiguration().addLogger(LOGGER, loggerConfig);
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    context.getConfiguration().removeLogger(LOGGER);
    context.updateLoggers();
    appender.stop();
  }

  @Test
  void aWorkingRegistryPassesSilently() {
    assertThat(App.cryptoRegistryUsable(() -> {})).isTrue();
    assertThat(events).isEmpty();
  }

  /** The real check of this JVM's registry: the BouncyCastle adapters answer every vector. */
  @Test
  void theRealCheckPassesOnTheHealthyRegistry() {
    assertThat(App.cryptoStartCheck()).isTrue();
    assertThat(events).isEmpty();
  }

  /** One fatal line that names the failure once (review 06-4); the cause is in its message. */
  @Test
  void aFailingRegistryIsOneFatalLineNamingTheFailureOnce() {
    IllegalStateException failure =
        new IllegalStateException(
            "crypto registry could not be built: java.lang.NoClassDefFoundError:"
                + " org/example/Missing",
            new NoClassDefFoundError("org/example/Missing"));

    assertThat(
            App.cryptoRegistryUsable(
                () -> {
                  throw failure;
                }))
        .isFalse();

    assertThat(events).hasSize(1);
    LogEvent event = events.get(0);
    assertThat(event.getLevel()).isEqualTo(Level.FATAL);
    String line = event.getMessage().getFormattedMessage();
    assertThat(line)
        .startsWith(FATAL_PREFIX)
        .endsWith(
            ": java.lang.IllegalStateException: crypto registry could not be built:"
                + " java.lang.NoClassDefFoundError: org/example/Missing");
    assertThat(occurrences(line, "org/example/Missing")).isEqualTo(1);
    assertThat(event.getThrown()).isSameAs(failure);
  }

  @Test
  void aLinkageErrorIsCaughtToo() {
    assertThat(
            App.cryptoRegistryUsable(
                () -> {
                  throw new NoClassDefFoundError("org/example/Missing");
                }))
        .isFalse();
    assertThat(events).hasSize(1);
    assertThat(events.get(0).getLevel()).isEqualTo(Level.FATAL);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .endsWith(": java.lang.NoClassDefFoundError: org/example/Missing");
  }

  /** The real check against a registry whose provider fails: the copy of App in its own loader. */
  @Test
  void theRealCheckFailsOnABrokenRegistry() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, MissingLibraryProviderFixture.class, temp)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      String line = theOneFatalLine();
      assertThat(line)
          .contains("crypto registry could not be built")
          .contains("java.lang.NoClassDefFoundError: org/example/MissingCryptoLibrary");
      assertThat(occurrences(line, "org/example/MissingCryptoLibrary")).isEqualTo(1);
    }
  }

  /**
   * Review 06-1: a jar whose BouncyCastle lacks a class an adapter computes with still builds the
   * registry (adapters load their library classes on first use); the known-answer self test runs
   * the algorithm and stops the start.
   */
  @Test
  void theSelfTestCatchesAnIncompleteCryptoLibrary() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, temp)
            .hiding(X25519_AGREEMENT)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine())
          .contains(
              "crypto self test: Protocol23Suites.link() key agreement (RFC 7748 6.1): shared secret failed:"
                  + " java.lang.NoClassDefFoundError: org/bouncycastle/crypto/agreement/"
                  + "X25519Agreement");
    }
  }

  /** A port that computes but answers wrongly stops the start as well. */
  @Test
  void theSelfTestCatchesAWrongAnswer() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, WrongHashProviderFixture.class, temp)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine())
          .endsWith(
              ": java.lang.IllegalStateException: crypto self test: Protocol23Suites.link() hash (SHA-256 of"
                  + " \"abc\") gave a wrong answer");
    }
  }

  /**
   * Review 06-3: {@code App.main} itself runs the check first and stops. A child JVM runs the real
   * {@code main} (in a loader whose BouncyCastle lacks {@code X25519Agreement}) in an empty working
   * directory that holds an identity file: exit code 1, the fatal line, and no settings file was
   * written or changed.
   */
  @Test
  void mainStopsWithExitCodeOneBeforeTouchingNodeState() throws Exception {
    Path workingDirectory = Files.createDirectories(temp.resolve("node"));
    Path data = Files.createDirectories(workingDirectory.resolve("data"));
    Path identity = data.resolve("localSettings59558.json");
    byte[] identityBytes = "{\"not\":\"read\"}".getBytes(StandardCharsets.UTF_8);
    Files.write(identity, identityBytes);

    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add("-Dredpanda.hashcash.skip=true");
    command.add(AppMainInIsolation.class.getName());
    command.add(temp.toString());
    command.add(X25519_AGREEMENT);
    Path log = temp.resolve("main.log");
    Process process =
        new ProcessBuilder(command)
            .directory(workingDirectory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile())
            .start();
    if (!process.waitFor(120, TimeUnit.SECONDS)) {
      process.destroyForcibly().waitFor();
      throw new AssertionError("App.main did not stop: " + Files.readString(log));
    }

    String output = Files.readString(log);
    assertThat(process.exitValue()).as(output).isEqualTo(1);
    assertThat(output)
        .containsPattern("FATAL .*App - " + Pattern.quote(FATAL_PREFIX))
        .contains("org/bouncycastle/crypto/agreement/X25519Agreement")
        .doesNotContain("started node");
    assertThat(Files.readAllBytes(identity)).isEqualTo(identityBytes);
    try (Stream<Path> files = Files.list(data)) {
      assertThat(files.map(file -> file.getFileName().toString()))
          .allMatch(name -> name.equals("localSettings59558.json") || name.endsWith(".log"));
    }
  }

  private String theOneFatalLine() {
    assertThat(events).hasSize(1);
    LogEvent event = events.get(0);
    assertThat(event.getLevel()).isEqualTo(Level.FATAL);
    String line = event.getMessage().getFormattedMessage();
    assertThat(line).startsWith(FATAL_PREFIX);
    return line;
  }

  private static int occurrences(String text, String part) {
    int count = 0;
    for (int at = text.indexOf(part); at >= 0; at = text.indexOf(part, at + 1)) {
      count++;
    }
    return count;
  }
}
