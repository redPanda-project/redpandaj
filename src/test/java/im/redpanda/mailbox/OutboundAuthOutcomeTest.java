package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.provider.bc.Ed25519EdgeCases;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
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

/**
 * Pins every outcome class of the signature check in {@link OutboundAuth}: the result and the one
 * log line each class of input produces (operators tell a client bug from an attack by these
 * lines).
 *
 * <p>MS-CA phase 1 moved the check from BouncyCastle called by name to the {@code Verifier} port.
 * The expectations were recorded by running this test against the code before the move (parent
 * commit {@code 4490bfb}); they describe that behaviour, including the parts nobody designed:
 *
 * <ul>
 *   <li>the public key is decoded <em>before</em> the signature length is looked at, so a key that
 *       is no valid encoding wins over a signature of the wrong length;
 *   <li>a key that does not decode is reported as "Signature verification error", not as a failed
 *       verification; since T211 the line names the exception class and message, and those of its
 *       cause, instead of carrying the stack trace, and is throttled per exception class and cause
 *       class (see {@link #errorLine_isThrottledPerExceptionClass()});
 *   <li>a {@code null} key or {@code null} signing bytes end in the same "error" line (a {@code
 *       NullPointerException} caught by the catch-all), a {@code null} signature in the "length"
 *       line. No caller passes {@code null} from the wire, so since T211 the NPE line carries its
 *       stack trace (it can only be a programming error).
 * </ul>
 */
class OutboundAuthOutcomeTest {

  private static final String LOGGER = OutboundAuth.class.getName();

  private static final String LENGTH = "OutboundAuth: invalid Ed25519 signature length";
  private static final String FAILED = "OutboundAuth: Ed25519 signature verification failed";
  private static final String ERROR = "OutboundAuth: Signature verification error";
  private static final String KEY_LENGTH = "OutboundAuth: unsupported public key length ";

  private static final byte[] PAYLOAD = "outcome-payload".getBytes();

  private final List<LogEvent> events = new CopyOnWriteArrayList<>();
  private volatile long testThreadId;
  private LoggerContext context;
  private CapturingAppender appender;

  private NodeId client;
  private byte[] key;
  private byte[] signature;
  private OhId ohId;
  private int nonceCounter;

  private final class CapturingAppender extends AbstractAppender {
    private CapturingAppender() {
      super("OutboundAuthOutcomeTestAppender", null, null, true, Property.EMPTY_ARRAY);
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
    client = NodeId.generateWithSimpleKey();
    key = client.getVerifyKeyBytes();
    byte[] versioned = new byte[PAYLOAD.length + 1];
    versioned[0] = OutboundAuth.SIGNING_VERSION_ED25519;
    System.arraycopy(PAYLOAD, 0, versioned, 1, PAYLOAD.length);
    signature = client.sign(versioned);
    ohId = OhId.fromBytes(client.getKademliaId().getBytes());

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

  /**
   * One check with a fresh verifier and a fresh nonce; returns the result, fills {@link #events}.
   */
  private OutboundAuth.AuthResult check(byte[] publicKey, byte[] signingBytes, byte[] sig) {
    events.clear();
    byte[] nonce = ("nonce-" + nonceCounter++).getBytes();
    return new OutboundAuth()
        .verify(publicKey, signingBytes, sig, System.currentTimeMillis(), ohId, nonce);
  }

  private void assertRejectedWith(String message, boolean withThrowable) {
    assertThat(events).hasSize(1);
    LogEvent event = events.get(0);
    assertThat(event.getLevel()).isEqualTo(Level.WARN);
    assertThat(event.getMessage().getFormattedMessage()).startsWith(message);
    assertThat(event.getThrown() != null).as("throwable attached").isEqualTo(withThrowable);
  }

  /** Mutable clock for the error-line throttle. */
  private long clockMs;

  private OutboundAuth.AuthResult checkWithClock(OutboundAuth auth, String nonce) {
    events.clear();
    return auth.verify(
        null, PAYLOAD, signature, System.currentTimeMillis(), ohId, nonce.getBytes());
  }

  @Test
  void errorLine_namesTheExceptionWithoutAStackTrace() {
    assertThat(check(null, PAYLOAD, signature))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage()).contains("NullPointerException");
    assertThat(events.get(0).getThrown()).isInstanceOf(NullPointerException.class);

    byte[] malformed = hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    assertThat(check(malformed, PAYLOAD, signature))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("java.security.InvalidKeyException");
  }

  /**
   * Each exception class has its own throttle slot: a stream of one class does not hold back the
   * first line of another, and each class reports its own count of left-out lines.
   */
  @Test
  void errorLine_isThrottledPerExceptionClass() {
    clockMs = 1_000_000L;
    OutboundAuth auth = new OutboundAuth(() -> clockMs);
    byte[] malformed = hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    long now = System.currentTimeMillis();

    for (int i = 0; i < 3; i++) {
      events.clear();
      assertThat(auth.verify(malformed, PAYLOAD, signature, now, ohId, ("k" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(events).hasSize(i == 0 ? 1 : 0);
    }

    // another class: its first line is not held back by the InvalidKeyException slot
    assertThat(checkWithClock(auth, "n1")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("NullPointerException")
        .contains("0 suppressed");
    assertThat(checkWithClock(auth, "n2")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertThat(events).isEmpty();

    clockMs += OutboundAuth.ERROR_LOG_INTERVAL_MS;
    events.clear();
    assertThat(auth.verify(malformed, PAYLOAD, signature, now, ohId, "k9".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("InvalidKeyException")
        .contains("2 suppressed");
    assertThat(checkWithClock(auth, "n3")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("NullPointerException")
        .contains("1 suppressed");
  }

  /**
   * After a burst of undecodable keys, an exception of another class thrown by the verifier itself
   * is logged at once, with its class name and its stack trace (it is not one of the expected
   * input-error classes).
   */
  @Test
  void unexpectedExceptionFromTheVerifier_isLoggedAtOnceWithItsStackTrace() {
    TinyVerifier tiny = new TinyVerifier();
    OutboundAuth auth = new OutboundAuth(tiny);
    byte[] undecodable = {0x66, 0, 0, 0, 0};
    long now = System.currentTimeMillis();

    for (int i = 0; i < 5; i++) {
      events.clear();
      assertThat(auth.verify(undecodable, PAYLOAD, new byte[7], now, ohId, ("j" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    }
    assertThat(events).as("the burst is throttled").isEmpty();

    tiny.failure = new IllegalStateException("verifier broke");
    events.clear();
    assertThat(
            auth.verify(
                new byte[] {10, 0, 0, 0, 0}, PAYLOAD, new byte[7], now, ohId, "x".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("java.lang.IllegalStateException: verifier broke")
        .contains("0 suppressed");
    assertThat(events.get(0).getThrown()).isSameAs(tiny.failure);
  }

  /**
   * A key that does not decode because the library itself failed: the verifier wraps the failure in
   * an {@link InvalidKeyException}, like {@code BcEd25519.publicKey} does. The line names the
   * cause, and the pair (exception class, cause class) has its own slot, so the failure is not held
   * back by a burst of junk keys (an {@code InvalidKeyException} without a cause).
   */
  @Test
  void invalidKeyWithAnotherCause_namesTheCauseAndHasItsOwnSlot() {
    TinyVerifier tiny = new TinyVerifier();
    OutboundAuth auth = new OutboundAuth(tiny);
    long now = System.currentTimeMillis();

    for (int i = 0; i < 5; i++) {
      events.clear();
      assertThat(
              auth.verify(
                  new byte[] {0x66, 0, 0, 0, 0},
                  PAYLOAD,
                  new byte[7],
                  now,
                  ohId,
                  ("m" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(events).hasSize(i == 0 ? 1 : 0);
    }

    tiny.keyFailure =
        new InvalidKeyException(
            "not a valid key encoding", new IllegalStateException("library broke"));
    for (int i = 0; i < 3; i++) {
      events.clear();
      assertThat(
              auth.verify(
                  new byte[] {10, 0, 0, 0, 0},
                  PAYLOAD,
                  new byte[7],
                  now,
                  ohId,
                  ("w" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      if (i == 0) {
        assertRejectedWith(ERROR, false);
        assertThat(events.get(0).getMessage().getFormattedMessage())
            .contains(
                "java.security.InvalidKeyException: not a valid key encoding"
                    + " (cause: java.lang.IllegalStateException: library broke)")
            .contains("0 suppressed");
      } else {
        assertThat(events).as("same cause, same slot").isEmpty();
      }
    }

    // a third cause class: its own slot again
    tiny.keyFailure =
        new InvalidKeyException("not a valid key encoding", new ArithmeticException("overflow"));
    events.clear();
    assertThat(
            auth.verify(
                new byte[] {10, 0, 0, 0, 0}, PAYLOAD, new byte[7], now, ohId, "w9".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("(cause: java.lang.ArithmeticException: overflow)");
  }

  /**
   * At most {@link OutboundAuth#MAX_THROTTLED_ERROR_CLASSES} classes get a slot of their own; all
   * further classes share one slot.
   */
  @Test
  void errorClassesBeyondTheBound_shareOneSlot() {
    List<RuntimeException> failures =
        List.of(
            new IllegalStateException(),
            new UnsupportedOperationException(),
            new ArithmeticException(),
            new ArrayIndexOutOfBoundsException(),
            new StringIndexOutOfBoundsException(),
            new ClassCastException(),
            new IllegalArgumentException(),
            new NumberFormatException(),
            new IllegalMonitorStateException(),
            new NegativeArraySizeException(),
            new ArrayStoreException(),
            new SecurityException(),
            new java.util.NoSuchElementException(),
            new java.util.ConcurrentModificationException(),
            new java.util.EmptyStackException(),
            new java.util.MissingResourceException("m", "c", "k"),
            new java.io.UncheckedIOException(new java.io.IOException()),
            new java.time.DateTimeException("d"));
    assertThat(failures).hasSize(OutboundAuth.MAX_THROTTLED_ERROR_CLASSES + 2);

    TinyVerifier tiny = new TinyVerifier();
    OutboundAuth auth = new OutboundAuth(tiny);
    long now = System.currentTimeMillis();
    for (int i = 0; i < failures.size(); i++) {
      tiny.failure = failures.get(i);
      events.clear();
      assertThat(
              auth.verify(
                  new byte[] {10, 0, 0, 0, 0},
                  PAYLOAD,
                  new byte[7],
                  now,
                  ohId,
                  ("c" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      // the first MAX classes and the first class in the shared slot are logged, the last is not
      assertThat(events)
          .as("class %d", i)
          .hasSize(i <= OutboundAuth.MAX_THROTTLED_ERROR_CLASSES ? 1 : 0);
    }
  }

  /**
   * At most one error line per {@link OutboundAuth#ERROR_LOG_INTERVAL_MS}; the next emitted line
   * reports how many were left out. The result of every check stays INVALID_SIGNATURE.
   */
  @Test
  void errorLine_isThrottledPerInterval() {
    clockMs = 1_000_000L;
    OutboundAuth auth = new OutboundAuth(() -> clockMs);

    assertThat(checkWithClock(auth, "a1")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage()).contains("0 suppressed");

    for (int i = 0; i < 4; i++) {
      clockMs += OutboundAuth.ERROR_LOG_INTERVAL_MS / 10;
      assertThat(checkWithClock(auth, "b" + i))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertThat(events).as("suppressed check %d", i).isEmpty();
    }

    clockMs = 1_000_000L + OutboundAuth.ERROR_LOG_INTERVAL_MS;
    assertThat(checkWithClock(auth, "c1")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage()).contains("4 suppressed");

    // the count restarts after each emitted line
    clockMs += OutboundAuth.ERROR_LOG_INTERVAL_MS;
    assertThat(checkWithClock(auth, "d1")).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage()).contains("0 suppressed");
  }

  /** The throttle covers only the error line; the other rejection lines are logged every time. */
  @Test
  void otherRejectionLines_areNotThrottled() {
    clockMs = 0L;
    OutboundAuth auth = new OutboundAuth(() -> clockMs);
    long now = System.currentTimeMillis();
    for (int i = 0; i < 3; i++) {
      events.clear();
      assertThat(auth.verify(key, PAYLOAD, new byte[64], now, ohId, ("f" + i).getBytes()))
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(FAILED, false);
    }
  }

  private static byte[] hex(String hex) {
    return HexFormat.of().parseHex(hex);
  }

  @Test
  void validSignature_isAcceptedWithoutALogLine() {
    assertThat(check(key, PAYLOAD, signature)).isEqualTo(OutboundAuth.AuthResult.OK);
    assertThat(events).isEmpty();
  }

  @Test
  void wrongSignatureOfTheRightLength_isAFailedVerification() {
    byte[] flipped = signature.clone();
    flipped[17] ^= 0x04;
    assertThat(check(key, PAYLOAD, flipped)).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);

    assertThat(check(key, PAYLOAD, new byte[64]))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);

    // right signature, other message
    assertThat(check(key, "other".getBytes(), signature))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);

    // right signature, other (valid) key
    byte[] otherKey = NodeId.generateWithSimpleKey().getVerifyKeyBytes();
    assertThat(check(otherKey, PAYLOAD, signature))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);
  }

  /**
   * The malleable twin of a valid signature ({@code S + L} in place of {@code S}) satisfies the
   * verification equation but is not canonical; it is rejected as a failed verification, exactly as
   * before the check got its own injected verifier (recorded against {@code c5444e8}).
   */
  @Test
  void nonCanonicalTwinOfAValidSignature_isAFailedVerification() {
    byte[] twin = Ed25519EdgeCases.withScalarPlusGroupOrder(signature);
    assertThat(twin).isNotEqualTo(signature);

    assertThat(check(key, PAYLOAD, twin)).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);
  }

  @Test
  void signatureOfTheWrongLengthOrMissing_isReportedAsLength() {
    for (int length : new int[] {0, 1, 63, 65, 128}) {
      byte[] wrong = new byte[length];
      System.arraycopy(signature, 0, wrong, 0, Math.min(length, signature.length));
      assertThat(check(key, PAYLOAD, wrong))
          .as("signature of %d bytes", length)
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(LENGTH, false);
    }
    assertThat(check(key, PAYLOAD, null)).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(LENGTH, false);
  }

  @Test
  void publicKeyOfTheWrongLength_isReportedWithItsLength() {
    for (int length : new int[] {0, 1, 31, 33, 64, 65}) {
      byte[] wrong = new byte[length];
      System.arraycopy(key, 0, wrong, 0, Math.min(length, key.length));
      assertThat(check(wrong, PAYLOAD, signature))
          .as("key of %d bytes", length)
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(KEY_LENGTH + length + " bytes", false);
    }
  }

  /**
   * 32 bytes that are no valid Ed25519 public key encoding for BouncyCastle: a y coordinate that is
   * not reduced (y = p, y = 2^255 - 1) and a y that is on no curve point (y = 2).
   */
  @Test
  void publicKeyThatDoesNotDecode_isReportedAsErrorWithTheCause() {
    String[] malformed = {
      "edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f",
      "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
      "0200000000000000000000000000000000000000000000000000000000000000",
    };
    for (String encoded : malformed) {
      assertThat(check(hex(encoded), PAYLOAD, signature))
          .as(encoded)
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(ERROR, false);
      assertThat(events.get(0).getMessage().getFormattedMessage())
          .contains("java.security.InvalidKeyException: not a valid Ed25519 public key encoding")
          .contains("(cause: java.lang.");
    }
  }

  /** The key is decoded first: with a key that does not decode, the signature length is moot. */
  @Test
  void publicKeyThatDoesNotDecode_winsOverASignatureOfTheWrongLength() {
    byte[] malformed = hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
    assertThat(check(malformed, PAYLOAD, new byte[63]))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
    assertThat(check(malformed, PAYLOAD, null))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
  }

  /**
   * Small-order points (the neutral element, the point of order 2, the two of order 4, one of order
   * 8): how each is treated is recorded from the code before the move, see {@link
   * #SMALL_ORDER_OUTCOMES}.
   */
  @Test
  void smallOrderPublicKeys_areRejectedTheWayTheyAlwaysWere() {
    for (String[] row : SMALL_ORDER_OUTCOMES) {
      byte[] smallOrderKey = hex(row[0]);
      assertThat(check(smallOrderKey, PAYLOAD, signature))
          .as(row[0])
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(row[1], false);

      // the classic forgery against a small-order key: R = neutral element, S = 0
      byte[] forged = new byte[64];
      forged[0] = 0x01;
      assertThat(check(smallOrderKey, PAYLOAD, forged))
          .as("forgery for " + row[0])
          .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
      assertRejectedWith(row[1], false);
    }
  }

  private static final String[][] SMALL_ORDER_OUTCOMES = {
    {"0100000000000000000000000000000000000000000000000000000000000000", ERROR},
    {"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", ERROR},
    {"0000000000000000000000000000000000000000000000000000000000000000", ERROR},
    {"0000000000000000000000000000000000000000000000000000000000000080", ERROR},
    {"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05", ERROR},
  };

  @Test
  void missingPublicKeyOrSigningBytes_endInTheErrorLine() {
    assertThat(check(null, PAYLOAD, signature))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("java.lang.NullPointerException");
    assertThat(check(key, null, signature)).isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, true);
    assertThat(events.get(0).getMessage().getFormattedMessage())
        .contains("java.lang.NullPointerException");
  }

  /**
   * A verifier with 5-byte keys and 7-byte signatures; a signature is valid if every byte of it is
   * the first key byte plus the first message byte. Keys starting with 0x66 do not decode. With
   * {@code failure} set, {@code verify} throws it.
   */
  private static final class TinyVerifier implements Verifier {
    private final AlgId algId = Protocol23Suites.signature().algId();
    private byte[] lastMessage;
    private volatile RuntimeException failure;
    private volatile InvalidKeyException keyFailure;

    @Override
    public AlgId algId() {
      return algId;
    }

    @Override
    public int publicKeyLength() {
      return 5;
    }

    @Override
    public int signatureLength() {
      return 7;
    }

    @Override
    public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
      if (keyFailure != null) {
        throw keyFailure;
      }
      if (encoded[0] == 0x66) {
        throw new InvalidKeyException("tiny key does not decode");
      }
      return new PublicKey(algId, encoded);
    }

    @Override
    public boolean verify(PublicKey publicKey, byte[] message, byte[] sig) {
      if (failure != null) {
        throw failure;
      }
      lastMessage = message.clone();
      byte expected = (byte) (publicKey.bytes()[0] + message[0]);
      for (byte b : sig) {
        if (b != expected) {
          return false;
        }
      }
      return true;
    }
  }

  /**
   * Nothing in the check is tied to Ed25519's sizes: key and signature length come from the
   * verifier, and what it is asked to verify is {@code [0x02 | signing bytes]}.
   */
  @Test
  void lengthsAndTheVersionedMessageComeFromTheVerifier() {
    TinyVerifier tiny = new TinyVerifier();
    byte[] tinyKey = {10, 0, 0, 0, 0};
    byte[] tinySignature = new byte[7];
    Arrays.fill(tinySignature, (byte) 12); // 10 + version byte 0x02
    long now = System.currentTimeMillis();

    events.clear();
    assertThat(
            new OutboundAuth(tiny)
                .verify(tinyKey, PAYLOAD, tinySignature, now, ohId, "t1".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.OK);
    assertThat(events).isEmpty();
    assertThat(tiny.lastMessage[0]).isEqualTo(OutboundAuth.SIGNING_VERSION_ED25519);
    assertThat(Arrays.copyOfRange(tiny.lastMessage, 1, tiny.lastMessage.length)).isEqualTo(PAYLOAD);

    events.clear();
    assertThat(new OutboundAuth(tiny).verify(key, PAYLOAD, signature, now, ohId, "t2".getBytes()))
        .as("an Ed25519 key is not a key of this verifier")
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(KEY_LENGTH + "32 bytes", false);

    events.clear();
    assertThat(
            new OutboundAuth(tiny)
                .verify(tinyKey, PAYLOAD, new byte[64], now, ohId, "t3".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(LENGTH, false);

    events.clear();
    assertThat(
            new OutboundAuth(tiny)
                .verify(tinyKey, PAYLOAD, new byte[7], now, ohId, "t4".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(FAILED, false);

    events.clear();
    assertThat(
            new OutboundAuth(tiny)
                .verify(
                    new byte[] {0x66, 0, 0, 0, 0},
                    PAYLOAD,
                    new byte[3],
                    now,
                    ohId,
                    "t5".getBytes()))
        .isEqualTo(OutboundAuth.AuthResult.INVALID_SIGNATURE);
    assertRejectedWith(ERROR, false);
  }
}
