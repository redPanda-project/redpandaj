package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Job;
import im.redpanda.ops.Log;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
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
 * Input validation of the decrypted garlic plaintext ({@code [4 count]} then per entry {@code [4
 * len][len bytes]}). Every packet here is a real garlic layer sealed to our own encryption key and
 * fed through {@link GMParser#parse(ServerContext, byte[])}; a malformed plaintext must be dropped
 * as a whole and quietly (one low-level log line, nothing at WARN or above, which is where {@code
 * Log.sentry} writes), and no entry of it may be processed.
 */
class GarlicNestedContentBoundsTest {

  private static final OnionSuite SUITE = Protocol23Suites.onion();
  private static final String LOG_LOGGER = Log.class.getName();

  private static final String MALFORMED_LINE =
      "garlic message with malformed nested content, dropping packet...";
  private static final String TOO_DEEP_LINE = "garlic message nested too deep, dropping packet...";

  /** Deepest garlic layer of a received packet that is still handled; see GarlicMessage. */
  private static final int NESTING_LIMIT = 4;

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;
  private boolean sentryAllowedBefore;

  private ServerContext us;

  /** Only events of the test thread: other tests' leftover threads log through {@code Log} too. */
  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("GarlicNestedContentBoundsTestAppender", null, null, true, Property.EMPTY_ARRAY);
    }

    @Override
    public void append(LogEvent event) {
      if (event.getThreadId() == testThreadId) {
        events.add(event.toImmutable());
      }
    }
  }

  /** Records the order in which acks reach their jobs. */
  private static final class RecordingJob extends PeerPerformanceTestGarlicMessageJob {
    private final List<Integer> calls;
    private final int id;

    RecordingJob(ServerContext serverContext, List<Integer> calls, int id) {
      super(serverContext);
      this.calls = calls;
      this.id = id;
    }

    @Override
    public void success() {
      calls.add(id);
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
    LoggerConfig loggerConfig = new LoggerConfig(LOG_LOGGER, Level.ALL, false);
    loggerConfig.addAppender(appender, Level.ALL, null);
    configuration.addLogger(LOG_LOGGER, loggerConfig);
    context.updateLoggers();
  }

  @AfterEach
  void tearDown() {
    context.getConfiguration().removeLogger(LOG_LOGGER);
    context.updateLoggers();
    appender.stop();
    Log.sentryAllowed = sentryAllowedBefore;
  }

  // ---------------------------------------------------------------- malformed plaintexts

  @Test
  void rejectsMalformedNestedContentWithEmptyPlaintext() throws Exception {
    assertRejected(new byte[0]);
  }

  @Test
  void rejectsMalformedNestedContentWithPlaintextShorterThanCount() throws Exception {
    assertRejected(new byte[] {0, 0, 0});
  }

  @Test
  void rejectsMalformedNestedContentWithNegativeCount() throws Exception {
    assertRejected(ByteBuffer.allocate(4).putInt(-1).array());
  }

  @Test
  void rejectsMalformedNestedContentWithCountLargerThanRemainder() throws Exception {
    // one valid entry, but the count claims two
    byte[] ack = new GMAck(7).getContent();
    assertRejected(plaintext(2, ack));
  }

  @Test
  void rejectsMalformedNestedContentWithCountMaxValue() throws Exception {
    // [count][one empty entry]: far more entries claimed than the remaining bytes could hold
    assertRejected(ByteBuffer.allocate(8).putInt(Integer.MAX_VALUE).putInt(0).array());
  }

  @Test
  void rejectsMalformedNestedContentWithCountOneMillion() throws Exception {
    assertRejected(ByteBuffer.allocate(8).putInt(1_000_000).putInt(0).array());
  }

  @Test
  void boundsNestedLengthNegative() throws Exception {
    assertRejected(ByteBuffer.allocate(8).putInt(1).putInt(-1).array());
  }

  @Test
  void rejectsMalformedNestedContentWithNegativeLengthLandingExactlyOnTheEnd() throws Exception {
    // [count 3][len 4][4][len -8]: entry 0 covers bytes 8..12, entry 1 jumps back to byte 8, entry
    // 2 reads length 4 there and ends exactly at the end, so only the negative-length check (not
    // the trailing-bytes check) catches it
    assertRejected(ByteBuffer.allocate(16).putInt(3).putInt(4).putInt(4).putInt(-8).array());
  }

  @Test
  void boundsNestedLengthMaxValue() throws Exception {
    // exactly Integer.MAX_VALUE: HotSpot refuses such an array up front without allocating
    assertRejected(ByteBuffer.allocate(8).putInt(1).putInt(Integer.MAX_VALUE).array());
  }

  @Test
  void boundsNestedLengthOneByteBeyondRemainder() throws Exception {
    byte[] ack = new GMAck(7).getContent();
    byte[] plaintext =
        ByteBuffer.allocate(4 + 4 + ack.length).putInt(1).putInt(ack.length + 1).put(ack).array();
    assertRejected(plaintext);
  }

  @Test
  void rejectsMalformedNestedContentWithTrailingBytes() throws Exception {
    byte[] ack = new GMAck(7).getContent();
    byte[] valid = plaintext(1, ack);
    byte[] plaintext = ByteBuffer.allocate(valid.length + 1).put(valid).put((byte) 0).array();
    assertRejected(plaintext);
  }

  @Test
  void rejectsMalformedNestedContentWithoutProcessingAnEarlierValidEntry() throws Exception {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 515151);
    byte[] ack = new GMAck(515151).getContent();
    // entry 0 is a valid ack for a registered job, entry 1 claims more bytes than are left
    byte[] plaintext =
        ByteBuffer.allocate(4 + 4 + ack.length + 4 + 2)
            .putInt(2)
            .putInt(ack.length)
            .put(ack)
            .putInt(3)
            .put(new byte[] {1, 2})
            .array();

    assertRejected(plaintext);
    assertThat(calls).as("no entry of a rejected packet may be processed").isEmpty();
  }

  // ---------------------------------------------------------------- valid plaintexts

  @Test
  void parsesValidNestedContentInOrder() throws Exception {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 616161);
    registerJob(new RecordingJob(us, calls, 2), 626262);
    registerJob(new RecordingJob(us, calls, 3), 636363);

    GarlicMessage inner = new GarlicMessage(us, self());
    inner.addGMContent(new GMAck(626262));
    byte[] plaintext =
        plaintext(
            3, new GMAck(616161).getContent(), inner.getContent(), new GMAck(636363).getContent());

    GMContent parsed = parseWithoutThrowing(sealedToUs(plaintext));

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    List<GMContent> nested = ((GarlicMessage) parsed).getGMContent();
    assertThat(nested).hasSize(3);
    assertThat(nested.get(0)).isInstanceOf(GMAck.class);
    assertThat(((GMAck) nested.get(0)).getAckid()).isEqualTo(616161);
    assertThat(nested.get(1)).isInstanceOf(GarlicMessage.class);
    List<GMContent> innerNested = ((GarlicMessage) nested.get(1)).getGMContent();
    assertThat(innerNested).hasSize(1);
    assertThat(((GMAck) innerNested.get(0)).getAckid()).isEqualTo(626262);
    assertThat(nested.get(2)).isInstanceOf(GMAck.class);
    assertThat(((GMAck) nested.get(2)).getAckid()).isEqualTo(636363);
    assertThat(calls).containsExactly(1, 2, 3);
    assertThat(loudEvents()).isEmpty();
  }

  @Test
  void parsesAnEmptyNestedContentList() throws Exception {
    GMContent parsed = parseWithoutThrowing(sealedToUs(ByteBuffer.allocate(4).putInt(0).array()));

    assertThat(((GarlicMessage) parsed).getGMContent()).isEmpty();
    assertThat(events).isEmpty();
  }

  // ---------------------------------------------------------------- nesting depth

  @Test
  void boundsNestingDepthParsesChainAtTheLimit() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 717171);
    byte[] wire = chainToUs(NESTING_LIMIT, 717171);

    GMContent parsed = parseWithoutThrowing(wire);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    assertThat(calls).containsExactly(1);
    assertThat(loudEvents()).isEmpty();
  }

  @Test
  void boundsNestingDepthDropsChainBeyondTheLimit() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 727272);
    byte[] wire = chainToUs(NESTING_LIMIT + 1, 727272);

    GMContent parsed = parseWithoutThrowing(wire);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    assertThat(calls).as("the innermost layer is beyond the limit").isEmpty();
    assertDroppedQuietly(TOO_DEEP_LINE);
  }

  @Test
  void boundsNestingDepthDropsAMuchDeeperChain() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 737373);
    byte[] wire = chainToUs(64, 737373);

    parseWithoutThrowing(wire);

    assertThat(calls).isEmpty();
    assertDroppedQuietly(TOO_DEEP_LINE);
  }

  @Test
  void boundsNestingDepthDoesNotStoreALayerBeyondTheLimit() {
    List<Integer> calls = new CopyOnWriteArrayList<>();
    registerJob(new RecordingJob(us, calls, 1), 747474);
    List<GarlicMessage> chain = buildChainToUs(NESTING_LIMIT + 1, 747474);
    byte[] innermost = chain.get(0).getContent().clone();

    parseWithoutThrowing(chain.get(chain.size() - 1).getContent().clone());
    assertThat(calls).isEmpty();

    // the dropped copy did not mark the layer as seen, so the same layer arriving on its own is
    // still handled
    events.clear();
    GMContent parsed = parseWithoutThrowing(innermost);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    assertThat(calls).containsExactly(1);
    assertThat(loudEvents()).isEmpty();
  }

  @Test
  void forwardsALayerForAnotherNodeNestedInALayerToUs() throws Exception {
    assertForeignLayerHandledAtDepth(2);
  }

  @Test
  void forwardsALayerForAnotherNodeNestedAtTheLimit() throws Exception {
    assertForeignLayerHandledAtDepth(NESTING_LIMIT);
  }

  @Test
  void boundsNestingDepthDropsALayerForAnotherNodeBeyondTheLimit() throws Exception {
    GarlicMessage foreign = new GarlicMessage(us, new NodeId());
    foreign.addGMContent(new GMAck(767676));
    byte[] foreignBytes = foreign.getContent().clone();

    int depth = NESTING_LIMIT + 1;
    byte[] wire = foreignBytes;
    for (int i = 1; i < depth; i++) {
      wire = sealedToUs(plaintext(1, wire));
    }

    GMContent parsed = parseWithoutThrowing(wire);

    GMContent found = parsed;
    for (int i = 1; i < NESTING_LIMIT; i++) {
      assertThat(found).isInstanceOf(GarlicMessage.class);
      assertThat(((GarlicMessage) found).isTargetedToUs()).isTrue();
      List<GMContent> nested = ((GarlicMessage) found).getGMContent();
      assertThat(nested).hasSize(1);
      found = nested.get(0);
    }
    assertThat(found).isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) found).isTargetedToUs()).isTrue();
    assertThat(((GarlicMessage) found).getGMContent())
        .as("the layer beyond the limit is not returned as nested content")
        .noneMatch(GarlicMessage.class::isInstance);
    assertThat(us.getGmStoreManager().put(new GarlicMessage(us, foreignBytes)))
        .as("the layer beyond the limit was not put into the dedup store")
        .isFalse();
    assertDroppedQuietly(TOO_DEEP_LINE);
  }

  // ---------------------------------------------------------------- helpers

  /**
   * A layer for another node at {@code depth}, inside {@code depth - 1} layers addressed to us, is
   * returned as nested content and stored in the dedup store as before.
   */
  private void assertForeignLayerHandledAtDepth(int depth) throws GeneralSecurityException {
    GarlicMessage foreign = new GarlicMessage(us, new NodeId());
    foreign.addGMContent(new GMAck(757575));
    byte[] foreignBytes = foreign.getContent().clone();

    byte[] wire = foreignBytes;
    for (int i = 1; i < depth; i++) {
      wire = sealedToUs(plaintext(1, wire));
    }

    GMContent parsed = parseWithoutThrowing(wire);

    GMContent found = parsed;
    for (int i = 1; i < depth; i++) {
      assertThat(found).isInstanceOf(GarlicMessage.class);
      assertThat(((GarlicMessage) found).isTargetedToUs()).isTrue();
      List<GMContent> nested = ((GarlicMessage) found).getGMContent();
      assertThat(nested).hasSize(1);
      found = nested.get(0);
    }
    assertThat(found).isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) found).isTargetedToUs()).isFalse();
    assertThat(((GarlicMessage) found).getDestination()).isEqualTo(foreign.getDestination());
    assertThat(us.getGmStoreManager().put(new GarlicMessage(us, foreignBytes)))
        .as("the forwarded layer is in the dedup store")
        .isTrue();
    assertThat(events)
        .extracting(event -> event.getMessage().getFormattedMessage())
        .doesNotContain(TOO_DEEP_LINE, MALFORMED_LINE);
    assertThat(loudEvents()).isEmpty();
  }

  /**
   * {@link GMParser#parse(ServerContext, byte[])}, failing the test on any {@link Throwable}.
   * Unlike {@code assertDoesNotThrow}, which rethrows {@link OutOfMemoryError} and so takes the
   * whole surefire fork down, every throwable becomes an ordinary assertion failure here.
   */
  private GMContent parseWithoutThrowing(byte[] wire) {
    try {
      return GMParser.parse(us, wire);
    } catch (Throwable t) { // NOSONAR: the point is to turn any throwable into a test failure
      throw new AssertionError("GMParser.parse threw " + t, t);
    }
  }

  private void assertRejected(byte[] plaintext) throws GeneralSecurityException {
    byte[] wire = sealedToUs(plaintext);

    GMContent parsed = parseWithoutThrowing(wire);

    assertThat(parsed).isInstanceOf(GarlicMessage.class);
    assertThat(((GarlicMessage) parsed).getGMContent()).isEmpty();
    assertDroppedQuietly(MALFORMED_LINE);
  }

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

  /** Our own node id with only the public part, as a sender would know it. */
  private NodeId self() {
    return NodeId.importPublic(us.getNodeId().exportPublic());
  }

  /** {@code [4 count]} followed by {@code [4 len][entry]} for every entry. */
  private static byte[] plaintext(int count, byte[]... entries) {
    int length = 4;
    for (byte[] entry : entries) {
      length += 4 + entry.length;
    }
    ByteBuffer buffer = ByteBuffer.allocate(length).putInt(count);
    for (byte[] entry : entries) {
      buffer.putInt(entry.length).put(entry);
    }
    return buffer.array();
  }

  /**
   * A garlic layer on the wire (layout in the {@link GarlicMessage} Javadoc), addressed to us and
   * sealed to our encryption key, carrying {@code plaintext} as is.
   */
  private byte[] sealedToUs(byte[] plaintext) throws GeneralSecurityException {
    byte[] destination = us.getOwnNodeId().getBytes();
    byte[] nonce = SecureRandoms.randomBytes(SUITE.aead().nonceLength());
    KeyPair ephemeral = SUITE.keyAgreement().generateKeyPair();
    byte[] ephemeralPublicKey = ephemeral.publicKey().bytes();
    byte[] ciphertext =
        GarlicMessage.sealLayer(
            SUITE,
            ephemeral.privateKey(),
            ephemeralPublicKey,
            us.getNodeId().encryptionPublicKey(),
            nonce,
            plaintext,
            destination);

    int afterLength =
        KademliaId.ID_LENGTH_BYTES
            + nonce.length
            + ephemeralPublicKey.length
            + 4
            + ciphertext.length;
    return ByteBuffer.allocate(1 + 4 + afterLength)
        .put(GarlicMessage.VERSION)
        .putInt(afterLength)
        .put(destination)
        .put(nonce)
        .put(ephemeralPublicKey)
        .putInt(ciphertext.length)
        .put(ciphertext)
        .array();
  }

  /** {@code layers} garlic layers, all addressed to us, the innermost carrying an ack. */
  private byte[] chainToUs(int layers, int ackId) {
    List<GarlicMessage> chain = buildChainToUs(layers, ackId);
    return chain.get(chain.size() - 1).getContent().clone();
  }

  /**
   * {@code layers} garlic layers, all addressed to us, innermost first; the innermost carries an
   * ack. Every layer's content is already computed.
   */
  private List<GarlicMessage> buildChainToUs(int layers, int ackId) {
    List<GarlicMessage> chain = new ArrayList<>();
    GarlicMessage current = new GarlicMessage(us, self());
    current.addGMContent(new GMAck(ackId));
    chain.add(current);
    for (int i = 1; i < layers; i++) {
      GarlicMessage outer = new GarlicMessage(us, self());
      outer.addGMContent(current);
      current = outer;
      chain.add(current);
    }
    // compute inside out so no layer's content is built recursively
    for (GarlicMessage layer : chain) {
      layer.getContent();
    }
    return chain;
  }

  private void registerJob(Job job, int jobId) {
    try {
      Field jobIdField = Job.class.getDeclaredField("jobId");
      jobIdField.setAccessible(true);
      jobIdField.setInt(job, jobId);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
    us.getJobRegistry().register(jobId, job);
  }
}
