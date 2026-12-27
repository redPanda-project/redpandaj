package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Log;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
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

/**
 * A garlic packet or flaschenpost layer that does not authenticate — tampered with, or addressed to
 * us but sealed for somebody else — is remotely triggerable, so it must be dropped quietly and must
 * not reach {@link Log#sentry}: one Sentry event per misaddressed packet would drown everything
 * else. The quiet path hangs on the <em>type</em> of the exception the AEAD port throws ({@link
 * AeadAuthenticationException}); a catch clause for another type would still compile and silently
 * send every such packet down the generic {@code GeneralSecurityException} path.
 *
 * <p>Seam: {@code Log.sentry} always writes through {@code Log}'s log4j logger at WARN (Sentry
 * switched off, as in tests) or ERROR (switched on), the quiet paths write at INFO/DEBUG. The tests
 * capture that logger (and {@code GarlicRouter}'s) on the test thread.
 */
class GarlicQuietDropTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();
  private static final String LOG_LOGGER = Log.class.getName();
  private static final String ROUTER_LOGGER = GarlicRouter.class.getName();

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;
  private boolean sentryAllowedBefore;

  private ServerContext us;

  /** Only events of the test thread: other tests' leftover threads log through {@code Log} too. */
  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("GarlicQuietDropTestAppender", null, null, true, Property.EMPTY_ARRAY);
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
    us = ServerContext.buildDefaultServerContext();
    sentryAllowedBefore = Log.sentryAllowed;
    Log.sentryAllowed = false;

    testThreadId = Thread.currentThread().threadId();
    context = (LoggerContext) LogManager.getContext(false);
    appender = new CapturingAppender();
    appender.start();
    Configuration configuration = context.getConfiguration();
    for (String name : List.of(LOG_LOGGER, ROUTER_LOGGER)) {
      LoggerConfig loggerConfig = new LoggerConfig(name, Level.ALL, false);
      loggerConfig.addAppender(appender, Level.ALL, null);
      configuration.addLogger(name, loggerConfig);
    }
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    context.getConfiguration().removeLogger(LOG_LOGGER);
    context.getConfiguration().removeLogger(ROUTER_LOGGER);
    context.updateLoggers();
    appender.stop();
    Log.sentryAllowed = sentryAllowedBefore;
  }

  // ---------------------------------------------------------------- the seam itself

  @Test
  void theSeamSeesWhatReachesLogSentry() {
    Log.sentry(new GeneralSecurityException("control"));

    assertThat(loudEvents()).hasSize(1);
  }

  // ---------------------------------------------------------------- garlic message

  @Test
  void aTamperedGarlicMessageIsDroppedQuietly() {
    byte[] wire = garlicFor(us.getNodeId());
    wire[wire.length - 1] ^= 0x01;
    GarlicMessage tampered = new GarlicMessage(us, wire);

    assertThatThrownBy(tampered::decryptPayload).isInstanceOf(AeadAuthenticationException.class);
    events.clear();

    tampered.parseContent();

    assertThat(tampered.getGMContent()).isEmpty();
    assertDroppedQuietly("garlic message authentication failed, dropping packet...");
  }

  @Test
  void aGarlicMessageSealedForSomebodyElseButAddressedToUsIsDroppedQuietly() {
    // sealed for another node's key (and id), then relabelled with our id
    byte[] wire = garlicFor(NodeId.generateWithSimpleKey());
    System.arraycopy(us.getOwnNodeId().getBytes(), 0, wire, 5, KademliaId.ID_LENGTH_BYTES);
    GarlicMessage misaddressed = new GarlicMessage(us, wire);
    assertThat(misaddressed.isTargetedToUs()).isTrue();

    assertThatThrownBy(misaddressed::decryptPayload)
        .isInstanceOf(AeadAuthenticationException.class);
    events.clear();

    misaddressed.parseContent();

    assertThat(misaddressed.getGMContent()).isEmpty();
    assertDroppedQuietly("garlic message authentication failed, dropping packet...");
  }

  @Test
  void aGarlicMessageWithADegenerateEphemeralKeyIsDroppedQuietly() {
    byte[] wire = garlicFor(us.getNodeId());
    int ephemeralOffset = 1 + 4 + KademliaId.ID_LENGTH_BYTES + SUITE.aead().nonceLength();
    java.util.Arrays.fill(
        wire, ephemeralOffset, ephemeralOffset + SUITE.keyAgreement().publicKeyLength(), (byte) 0);
    GarlicMessage degenerate = new GarlicMessage(us, wire);

    assertThatThrownBy(degenerate::decryptPayload).isInstanceOf(InvalidKeyException.class);
    events.clear();

    degenerate.parseContent();

    assertThat(degenerate.getGMContent()).isEmpty();
    assertDroppedQuietly("garlic message with a degenerate ephemeral key, dropping packet...");
  }

  @Test
  void anIntactGarlicMessageIsParsedAndLogsNothingLoud() {
    GarlicMessage intact = new GarlicMessage(us, garlicFor(us.getNodeId()));

    intact.parseContent();

    assertThat(intact.getGMContent()).hasSize(1);
    assertThat(loudEvents()).isEmpty();
  }

  // ---------------------------------------------------------------- flaschenpost v2 layer

  @Test
  void aTamperedFlaschenpostLayerIsDroppedQuietly() throws Exception {
    byte[] packet = layerFor(us.getNodeId(), us.getOwnNodeId());
    packet[FlaschenpostV2.headerLength(SUITE)] ^= 0x01;

    FlaschenpostV2 parsed = FlaschenpostV2.parse(SUITE, packet);
    assertThatThrownBy(() -> parsed.decryptLayer(us.getNodeId().encryptionPrivateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
    events.clear();

    GarlicRouter.handle(us, packet);

    assertDroppedQuietly("flaschenpost v2 layer authentication failed, dropping packet");
  }

  @Test
  void aFlaschenpostLayerSealedForSomebodyElseButAddressedToUsIsDroppedQuietly() throws Exception {
    // the layer is for another relay's key; next_hop (the AAD) says it is ours
    byte[] packet = layerFor(NodeId.generateWithSimpleKey(), us.getOwnNodeId());

    FlaschenpostV2 parsed = FlaschenpostV2.parse(SUITE, packet);
    assertThatThrownBy(() -> parsed.decryptLayer(us.getNodeId().encryptionPrivateKey()))
        .isInstanceOf(AeadAuthenticationException.class);
    events.clear();

    GarlicRouter.handle(us, packet);

    assertDroppedQuietly("flaschenpost v2 layer authentication failed, dropping packet");
  }

  // ---------------------------------------------------------------- helpers

  /** Exactly the one quiet line, and nothing at WARN or above (the level of {@code Log.sentry}). */
  private void assertDroppedQuietly(String quietLine) {
    assertThat(loudEvents()).as("nothing may reach Log.sentry").isEmpty();
    assertThat(events)
        .extracting(event -> event.getMessage().getFormattedMessage())
        .containsExactly(quietLine);
  }

  private List<String> loudEvents() {
    return events.stream()
        .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
        .map(event -> event.getLevel() + " " + event.getMessage().getFormattedMessage())
        .toList();
  }

  /** A garlic message for {@code target} carrying one ack, as bytes on the wire. */
  private byte[] garlicFor(NodeId target) {
    GarlicMessage message = new GarlicMessage(us, NodeId.importPublic(target.exportPublic()));
    message.addGMContent(new GMAck(42));
    return message.getContent().clone();
  }

  /** A packet whose single deliver layer is sealed for {@code key} and addressed to {@code id}. */
  private static byte[] layerFor(NodeId key, KademliaId id) throws GeneralSecurityException {
    ByteBuffer deliver = ByteBuffer.allocate(1 + KademliaId.ID_LENGTH_BYTES + 4 + 3);
    deliver.put(FlaschenpostV2.CMD_DELIVER);
    deliver.put(new KademliaId().getBytes());
    deliver.putInt(3);
    deliver.put(new byte[] {1, 2, 3});
    // the layer is authenticated under the hop id it was built for; build it for `id` unless the
    // key belongs to somebody else, in which case the AAD is right and only the key is wrong
    byte[] body =
        FlaschenpostV2.encryptLayer(SUITE, key.encryptionPublicKey(), id, deliver.array());
    return FlaschenpostV2.buildPacket(SUITE, SecureRandoms.nextInt(), id, body);
  }
}
