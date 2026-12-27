package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.ops.Log;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The hop descriptors of a {@link ReturnPath} are chosen freely by the sender. A small-order point
 * as a hop's {@code encryptionPub} must end in {@link ReverseGarlic#buildOnion} as an {@link
 * InvalidKeyException} and be dropped quietly by {@link ReverseGarlic#sendTaggedPayload}: no
 * exception out of it, nothing at WARN or above (the level of {@code Log.sentry}), nothing sent to
 * the first hop — whether the degenerate key sits in the first, a middle or the last hop.
 *
 * <p>Seams as in {@link GarlicQuietDropTest} (log4j appender on the test thread) and {@link
 * ReverseGarlicReflectionLimitTest} (the first hop's write buffer).
 */
class ReverseGarlicDegenerateHopTest {

  private static final SecureRandom RANDOM = new SecureRandom();
  private static final int HOPS = 3;
  private static final String QUIET_LINE_PREFIX = "failed to build reverse-garlic onion, dropping";
  private static final List<String> LOGGERS =
      List.of(ReverseGarlic.class.getName(), GarlicRouter.class.getName(), Log.class.getName());

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;
  private boolean sentryAllowedBefore;
  private RecordStoreRateLimiter previousLimiter;

  private ServerContext relay;
  private ServerContext firstHop;
  private Peer relayToFirstHop;

  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("ReverseGarlicDegenerateHopTestAppender", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == testThreadId) {
        events.add(event.toImmutable());
      }
    }
  }

  /**
   * Small-order and non-canonical X25519 points, copied from {@code
   * im.redpanda.golden.Fixtures.degenerateX25519Keys()} (package-private there).
   */
  private static Map<String, byte[]> degenerateX25519Keys() {
    HexFormat hex = HexFormat.of();
    Map<String, byte[]> keys = new LinkedHashMap<>();
    keys.put("zero", new byte[32]);
    keys.put(
        "one", hex.parseHex("0100000000000000000000000000000000000000000000000000000000000000"));
    keys.put(
        "order-8",
        hex.parseHex("e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800"));
    keys.put(
        "order-8-other",
        hex.parseHex("5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157"));
    keys.put(
        "p-minus-1",
        hex.parseHex("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    keys.put("p", hex.parseHex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    keys.put(
        "p-plus-1",
        hex.parseHex("eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    return keys;
  }

  static Stream<Arguments> degenerateKeyPerHop() {
    List<Arguments> cases = new ArrayList<>();
    for (Map.Entry<String, byte[]> key : degenerateX25519Keys().entrySet()) {
      for (int hop = 0; hop < HOPS; hop++) {
        cases.add(Arguments.of(key.getKey(), key.getValue(), hop));
      }
    }
    return cases.stream();
  }

  @BeforeEach
  void setUp() {
    relay = ServerContext.buildDefaultServerContext();
    firstHop = ServerContext.buildDefaultServerContext();
    relayToFirstHop = new Peer("127.0.0.1", 9602, firstHop.getNodeId());
    relayToFirstHop.setConnected(true);
    PeerTestSupport.initWriteBuffer(relayToFirstHop, 65536);
    relay.getPeerList().add(relayToFirstHop);

    // a roomy bucket: the drop under test must not be the reflection rate limit
    previousLimiter =
        ReverseGarlic.swapReflectionRateLimiterForTest(
            new RecordStoreRateLimiter(1_000, 60_000L, System.currentTimeMillis()));

    sentryAllowedBefore = Log.sentryAllowed;
    Log.sentryAllowed = false;
    testThreadId = Thread.currentThread().threadId();
    context = (LoggerContext) LogManager.getContext(false);
    appender = new CapturingAppender();
    appender.start();
    Configuration configuration = context.getConfiguration();
    for (String name : LOGGERS) {
      LoggerConfig loggerConfig = new LoggerConfig(name, Level.ALL, false);
      loggerConfig.addAppender(appender, Level.ALL, null);
      configuration.addLogger(name, loggerConfig);
    }
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    for (String name : LOGGERS) {
      context.getConfiguration().removeLogger(name);
    }
    context.updateLoggers();
    appender.stop();
    Log.sentryAllowed = sentryAllowedBefore;
    ReverseGarlic.swapReflectionRateLimiterForTest(previousLimiter);
  }

  /** Control: the same path with sound keys is built and sent to the first hop. */
  @Test
  void aSoundReturnPathIsSentToTheFirstHop() {
    ReverseGarlic.sendTaggedPayload(relay, pathWith(-1, null), payload());

    assertThat(emittedFrames()).isEqualTo(1);
    assertThat(loudEvents()).isEmpty();
  }

  @ParameterizedTest(name = "{0} in hop {2}")
  @MethodSource("degenerateKeyPerHop")
  void buildOnionRejectsTheDegenerateHopKeyAsAnInvalidKey(String name, byte[] key, int hop) {
    ReturnPath path = pathWith(hop, key);

    assertThatThrownBy(() -> ReverseGarlic.buildOnion(Protocol23Suites.onion(), path, payload()))
        .isInstanceOf(InvalidKeyException.class);
  }

  @ParameterizedTest(name = "{0} in hop {2}")
  @MethodSource("degenerateKeyPerHop")
  void aDegenerateHopKeyIsDroppedQuietlyAndNothingIsSent(String name, byte[] key, int hop) {
    ReturnPath path = pathWith(hop, key);

    assertThatCode(() -> ReverseGarlic.sendTaggedPayload(relay, path, payload()))
        .doesNotThrowAnyException();

    assertThat(emittedFrames()).as("nothing routed to the first hop").isZero();
    assertThat(loudEvents()).as("nothing may reach Log.sentry").isEmpty();
    assertThat(events)
        .extracting(event -> event.getMessage().getFormattedMessage())
        .as("dropped by the build-failure catch, not by anything else")
        .singleElement()
        .asString()
        .startsWith(QUIET_LINE_PREFIX);
  }

  /**
   * A {@value #HOPS}-hop return path whose first hop is the connected peer; hop {@code degenerate}
   * (if {@code >= 0}) carries {@code key} as its encryption key, the others real ones.
   */
  private ReturnPath pathWith(int degenerate, byte[] key) {
    List<ReturnPath.Hop> hops = new ArrayList<>();
    for (int i = 0; i < HOPS; i++) {
      NodeId node = i == 0 ? firstHop.getNodeId() : NodeId.generateWithSimpleKey();
      byte[] encryptionPub = i == degenerate ? key.clone() : node.getEncryptionPublicKeyBytes();
      hops.add(new ReturnPath.Hop(node.getKademliaId(), encryptionPub));
    }
    byte[] ohIdBytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(ohIdBytes);
    byte[] tag = new byte[FlaschenpostV2.SESSION_TAG_LEN];
    RANDOM.nextBytes(tag);
    return new ReturnPath(OhId.fromBytes(ohIdBytes), tag, hops);
  }

  private static byte[] payload() {
    return "r-ack".getBytes(StandardCharsets.UTF_8);
  }

  private List<String> loudEvents() {
    return events.stream()
        .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
        .map(event -> event.getLevel() + " " + event.getMessage().getFormattedMessage())
        .toList();
  }

  /** Counts (and drains) the FLASCHENPOST_V2 frames the relay wrote toward the first hop. */
  private int emittedFrames() {
    ByteBuffer out = PeerTestSupport.writeBuffer(relayToFirstHop);
    out.flip();
    int frames = 0;
    while (out.hasRemaining()) {
      assertThat(out.get()).isEqualTo(Command.FLASCHENPOST_V2);
      byte[] packet = new byte[out.getInt()];
      out.get(packet);
      frames++;
    }
    out.clear();
    return frames;
  }
}
