package im.redpanda;

import static org.assertj.core.api.Assertions.assertThat;

import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaFieldAccess;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.suite.MissingLibraryProviderFixture;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.ops.Log;
import im.redpanda.testutil.IsolatedNodeClasses;
import io.sentry.NoOpTransportFactory;
import io.sentry.Sentry;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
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
  private static final String BOUNCY_CASTLE_PROVIDER =
      "org.bouncycastle.jce.provider.BouncyCastleProvider";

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
   * Review 06, finding 3: the self test checks every suite and scheme {@link Protocol23Suites}
   * hands out. Leaving one out of {@code CryptoSelfTest.run} turns this red.
   */
  @Test
  void theSelfTestChecksEveryAccessorOfProtocol23Suites() {
    List<String> accessors =
        Arrays.stream(Protocol23Suites.class.getDeclaredMethods())
            .filter(method -> Modifier.isPublic(method.getModifiers()))
            .filter(method -> Modifier.isStatic(method.getModifiers()))
            .filter(method -> method.getParameterCount() == 0)
            .map(Method::getName)
            .map(name -> "Protocol23Suites." + name + "()")
            .toList();

    assertThat(accessors).hasSize(5);
    assertThat(CryptoSelfTest.run()).containsExactlyInAnyOrderElementsOf(accessors);
  }

  /** Review 06, finding 3: a verifier that accepts a forged signature stops the start. */
  @Test
  void theSelfTestCatchesAVerifierThatAcceptsAForgedSignature() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, AcceptingVerifierProviderFixture.class, temp)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine())
          .endsWith(
              ": java.lang.IllegalStateException: crypto self test: Protocol23Suites.signature()"
                  + " signature (RFC 8032 7.1 TEST 1): verify with one signature bit flipped gave a"
                  + " wrong answer");
    }
  }

  /** Review 06, finding 3: an AEAD that opens a ciphertext with a forged tag stops the start. */
  @Test
  void theSelfTestCatchesAnAeadThatAcceptsAForgedTag() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, ForgedTagAeadProviderFixture.class, temp)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine())
          .endsWith(
              ": java.lang.IllegalStateException: crypto self test: Protocol23Suites.link() AEAD"
                  + " (GCM test case 16): open with one tag bit flipped was accepted (it must not"
                  + " authenticate)");
    }
  }

  /**
   * Review 06, finding 4: the BouncyCastle JCA provider is registered inside the check, so a jar
   * that lacks it stops with the fatal line (and a Sentry report) instead of a bare error.
   */
  @Test
  void theCheckCatchesAMissingJcaProvider() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, temp)
            .hiding(BOUNCY_CASTLE_PROVIDER)) {
      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine())
          .endsWith(
              ": java.lang.NoClassDefFoundError: org/bouncycastle/jce/provider/BouncyCastleProvider");
    }
  }

  /**
   * Review 06, finding 1: with Sentry enabled the check runs long before {@code Log.init}, so the
   * failure branch must not go through {@code Log.sentry} (whose throttle is still unset there). In
   * a fresh copy of the node's classes, {@code Log} has never been initialised; Sentry itself is
   * not initialised here, so reporting is a no-op. The branch completes and logs the line once.
   */
  @Test
  void withSentryEnabledBeforeLogInitTheFailureBranchCompletes() throws Throwable {
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, temp)
            .hiding(X25519_AGREEMENT)) {
      enableSentryReporting(isolated);

      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      assertThat(theOneFatalLine()).contains("X25519Agreement");
    }
  }

  /**
   * Review 06, finding 1: what reaches Sentry is the crypto failure itself (the one in the fatal
   * line), not an error of the reporting. Sentry runs with a no-op transport and a {@code
   * beforeSend} hook that records the event and drops it, so nothing leaves the JVM.
   */
  @Test
  void withSentryEnabledTheCryptoFailureItselfIsReported() throws Throwable {
    List<Throwable> reported = new CopyOnWriteArrayList<>();
    Sentry.init(
        options -> {
          options.setDsn("https://public@sentry.invalid/1");
          options.setTransportFactory(NoOpTransportFactory.getInstance());
          options.setSendClientReports(false);
          options.setEnableUncaughtExceptionHandler(false);
          options.setEnableShutdownHook(false);
          options.setBeforeSend(
              (event, hint) -> {
                reported.add(event.getThrowable());
                return null;
              });
        });
    try (IsolatedNodeClasses isolated =
        IsolatedNodeClasses.withProvider(App.class, BcAlgorithmProvider.class, temp)
            .hiding(X25519_AGREEMENT)) {
      assertThat(Sentry.isEnabled()).isTrue();
      enableSentryReporting(isolated);

      Object usable = isolated.invokeStatic(App.class, "cryptoStartCheck", new Class<?>[0]);

      assertThat(usable).isEqualTo(false);
      LogEvent fatal = events.get(0);
      assertThat(theOneFatalLine()).contains("X25519Agreement");
      assertThat(reported).hasSize(1);
      assertThat(reported.get(0)).isSameAs(fatal.getThrown());
      assertThat(reported.get(0))
          .hasMessageContaining("crypto self test: Protocol23Suites.link()")
          .hasMessageContaining("X25519Agreement");
    } finally {
      Sentry.close();
    }
  }

  /**
   * Review 06, finding 2: {@code main} runs the check after Sentry is initialised and reporting is
   * switched on (so that a broken jar still reports), and before the node's state is built. Pinned
   * on the byte code of {@code main}: the line of each call, in source order.
   */
  @Test
  void mainRunsTheCheckAfterSentryIsUpAndBeforeTheNodeStarts() {
    JavaMethod main =
        new ClassFileImporter().importClass(App.class).getMethod("main", String[].class);

    int sentryInit =
        theOneLine(
            main.getMethodCallsFromSelf(),
            call ->
                call.getTarget().getOwner().isEquivalentTo(Sentry.class)
                    && call.getName().equals("init"));
    int sentryAllowed =
        theOneLine(
            main.getFieldAccesses(),
            access ->
                access.getTarget().getOwner().isEquivalentTo(Log.class)
                    && access.getName().equals("sentryAllowed")
                    && ((JavaFieldAccess) access).getAccessType()
                        == JavaFieldAccess.AccessType.SET);
    int check =
        theOneLine(
            main.getMethodCallsFromSelf(),
            call ->
                call.getTarget().getOwner().isEquivalentTo(App.class)
                    && call.getName().equals("cryptoStartCheck"));
    int nodeState =
        theOneLine(
            main.getConstructorCallsFromSelf(),
            call -> call.getTarget().getOwner().isEquivalentTo(ServerContext.class));
    int startServer =
        theOneLine(
            main.getMethodCallsFromSelf(),
            call ->
                call.getTarget().getOwner().isEquivalentTo(App.class)
                    && call.getName().equals("startServer"));

    assertThat(sentryInit).isLessThan(sentryAllowed);
    assertThat(sentryAllowed).isLessThan(check);
    assertThat(check).isLessThan(nodeState).isLessThan(startServer);
  }

  /**
   * Review 06-3: {@code App.main} itself runs the check first and stops. A child JVM runs the real
   * {@code main} (in a loader whose BouncyCastle lacks {@code X25519Agreement}) in an empty working
   * directory that holds an identity file: exit code 1, the fatal line, and no settings file was
   * written or changed.
   *
   * <p>Review 06, finding 5: should the check ever stop stopping {@code main}, the child must not
   * become a node on the network or take a fixed port: it binds an ephemeral port ({@code PORT=0},
   * so its identity file is {@code localSettings0.json}) and has no seed nodes.
   */
  @Test
  void mainStopsWithExitCodeOneBeforeTouchingNodeState() throws Exception {
    Path workingDirectory = Files.createDirectories(temp.resolve("node"));
    Path data = Files.createDirectories(workingDirectory.resolve("data"));
    Path identity = data.resolve("localSettings0.json");
    byte[] identityBytes = "{\"not\":\"read\"}".getBytes(StandardCharsets.UTF_8);
    Files.write(identity, identityBytes);

    List<String> command = new ArrayList<>();
    command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add("-Dredpanda.hashcash.skip=true");
    command.add("-Dredpanda.knownNodes=none");
    command.add(AppMainInIsolation.class.getName());
    command.add(temp.toString());
    command.add(X25519_AGREEMENT);
    Path log = temp.resolve("main.log");
    ProcessBuilder builder =
        new ProcessBuilder(command)
            .directory(workingDirectory.toFile())
            .redirectErrorStream(true)
            .redirectOutput(log.toFile());
    builder.environment().put("PORT", "0");
    builder.environment().remove("REDPANDA_KNOWN_NODES");
    Process process = builder.start();
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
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
          .allMatch(name -> name.equals("localSettings0.json") || name.endsWith(".log"));
    }
  }

  /** Switches Sentry reporting on in the copy's {@code Log}, as {@code main} does. */
  private static void enableSentryReporting(IsolatedNodeClasses isolated) throws Exception {
    Class<?> log = isolated.loadClass(Log.class.getName());
    assertThat(log).isNotSameAs(Log.class);
    log.getField("sentryAllowed").setBoolean(null, true);
  }

  private static <A extends JavaAccess<?>> int theOneLine(
      Set<? extends A> accesses, Predicate<? super A> matching) {
    List<Integer> lines =
        accesses.stream().filter(matching).map(JavaAccess::getLineNumber).toList();
    assertThat(lines).hasSize(1);
    return lines.get(0);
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
