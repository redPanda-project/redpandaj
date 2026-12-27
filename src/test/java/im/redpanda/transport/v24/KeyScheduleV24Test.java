package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.TestSuites;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

class KeyScheduleV24Test {

  private static final NegotiatedSuite H1 =
      Negotiated.of(Protocol24Suites.registry(), SuiteId.of(0x0111));
  private static final NegotiatedSuite H2 =
      Negotiated.of(Protocol24Suites.registry(), SuiteId.of(0x0112));
  private static final NegotiatedSuite FAKE =
      Negotiated.of(TestSuites.kemRegistry(), TestSuites.FAKE_SUITE_ID);

  private static byte[] secret(NegotiatedSuite suite) {
    byte[] secret = new byte[suite.suite().kem().sharedSecretLength()];
    for (int i = 0; i < secret.length; i++) {
      secret[i] = (byte) (i + 1);
    }
    return secret;
  }

  private static byte[] hashOf(NegotiatedSuite suite, String text) {
    return suite.suite().kdf().hash(text.getBytes(StandardCharsets.US_ASCII));
  }

  private static KeyScheduleV24 schedule(NegotiatedSuite suite) {
    return new KeyScheduleV24(suite, secret(suite), hashOf(suite, "server hello"));
  }

  @Test
  void theInfoOfAnExpandStep() {
    byte[] info = KeyScheduleV24.info(new byte[] {0x01, 0x11}, "rp24 s hs", new byte[] {7, 8}, 32);

    assertThat(HexFormat.of().formatHex(info))
        .isEqualTo("0020" + "0111" + "09" + "727032342073206873" + "02" + "0708");
  }

  @Test
  void theScheduleOfLH1MatchesARecomputationWithTheJdk() throws Exception {
    recompute(H1, "SHA-512", "HmacSHA512");
  }

  @Test
  void theScheduleOfLH2MatchesARecomputationWithTheJdk() throws Exception {
    recompute(H2, "SHA-512", "HmacSHA512");
  }

  @Test
  void theScheduleFollowsTheHashLengthOfTheSuite() throws Exception {
    assertThat(FAKE.suite().kdf().hashLength()).isEqualTo(48);
    recompute(FAKE, "SHA-384", "HmacSHA384");
  }

  /** HKDF and the whole schedule written out again, without the production KDF. */
  private static void recompute(NegotiatedSuite suite, String hash, String hmac) throws Exception {
    MessageDigest digest = MessageDigest.getInstance(hash);
    Jdk jdk = new Jdk(hmac, suite.tag());
    int length = digest.getDigestLength();
    int keyLength = suite.suite().aead().keyLength();
    int ivLength = suite.suite().aead().nonceLength();
    byte[] zeros = new byte[length];
    byte[] emptyHash = digest.digest();
    byte[] serverHello = digest.digest("server hello".getBytes(StandardCharsets.US_ASCII));
    byte[] clientFinished = digest.digest("client finished".getBytes(StandardCharsets.US_ASCII));

    KeyScheduleV24 schedule = schedule(suite);
    KeyScheduleV24.Traffic traffic = schedule.traffic(clientFinished);

    byte[] early = jdk.mac(zeros, zeros);
    byte[] derivedEarly = jdk.expand(early, "rp24 derived", emptyHash, length);
    byte[] handshake = jdk.mac(derivedEarly, secret(suite));
    byte[] derivedHandshake = jdk.expand(handshake, "rp24 derived", emptyHash, length);
    byte[] master = jdk.mac(derivedHandshake, zeros);
    assertThat(schedule.early).isEqualTo(early);
    assertThat(schedule.derivedEarly).isEqualTo(derivedEarly);
    assertThat(schedule.handshakeSecret).isEqualTo(handshake);
    assertThat(schedule.derivedHandshake).isEqualTo(derivedHandshake);
    assertThat(schedule.master).isEqualTo(master);

    Object[][] keys = {
      {schedule.serverHandshake(), handshake, "rp24 s hs", serverHello},
      {schedule.clientHandshake(), handshake, "rp24 c hs", serverHello},
      {traffic.server(), master, "rp24 s ap", clientFinished},
      {traffic.client(), master, "rp24 c ap", clientFinished}
    };
    for (Object[] row : keys) {
      RecordKeyV24 recordKey = (RecordKeyV24) row[0];
      byte[] from = (byte[]) row[1];
      String label = (String) row[2];
      byte[] context = (byte[]) row[3];
      assertThat(recordKey.key()).as(label).isEqualTo(jdk.expand(from, label, context, keyLength));
      assertThat(recordKey.iv())
          .as(label + " iv")
          .isEqualTo(jdk.expand(from, label + " iv", context, ivLength));
    }

    byte[] serverFinishedKey = jdk.expand(handshake, "rp24 s fin", new byte[0], length);
    byte[] clientFinishedKey = jdk.expand(handshake, "rp24 c fin", new byte[0], length);
    assertThat(schedule.serverFinishedKey).isEqualTo(serverFinishedKey);
    assertThat(schedule.clientFinishedKey).isEqualTo(clientFinishedKey);
    assertThat(schedule.serverFinished(serverHello))
        .isEqualTo(jdk.mac(serverFinishedKey, serverHello));
    assertThat(schedule.clientFinished(serverHello))
        .isEqualTo(jdk.mac(clientFinishedKey, serverHello));
  }

  private record Jdk(String hmac, byte[] suiteTag) {

    byte[] mac(byte[] key, byte[] data) throws GeneralSecurityException {
      Mac mac = Mac.getInstance(hmac);
      mac.init(new SecretKeySpec(key, hmac));
      return mac.doFinal(data);
    }

    byte[] expand(byte[] secret, String label, byte[] context, int length)
        throws GeneralSecurityException {
      ByteArrayOutputStream info = new ByteArrayOutputStream();
      info.write(length >>> 8);
      info.write(length);
      info.writeBytes(suiteTag);
      info.write(label.length());
      info.writeBytes(label.getBytes(StandardCharsets.US_ASCII));
      info.write(context.length);
      info.writeBytes(context);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] previous = new byte[0];
      for (int block = 1; out.size() < length; block++) {
        ByteArrayOutputStream input = new ByteArrayOutputStream();
        input.writeBytes(previous);
        input.writeBytes(info.toByteArray());
        input.write(block);
        previous = mac(secret, input.toByteArray());
        out.writeBytes(previous);
      }
      return Arrays.copyOf(out.toByteArray(), length);
    }
  }

  @Test
  void theSuiteIsPartOfEveryKey() {
    // the same secret and transcript bytes under two suites
    byte[] secret = secret(H1);
    byte[] transcript = new byte[64];
    KeyScheduleV24 first = new KeyScheduleV24(H1, secret, transcript);
    KeyScheduleV24 second = new KeyScheduleV24(H2, secret, transcript);

    assertThat(second.serverHandshake().key()).isNotEqualTo(first.serverHandshake().key());
    assertThat(second.clientHandshake().iv()).isNotEqualTo(first.clientHandshake().iv());
    assertThat(second.traffic(transcript).server().key())
        .isNotEqualTo(first.traffic(transcript).server().key());
    assertThat(KeyScheduleV24.info(H1.tag(), "rp24 s hs", transcript, 32))
        .isNotEqualTo(KeyScheduleV24.info(H2.tag(), "rp24 s hs", transcript, 32));
  }

  @Test
  void theFakeSuiteRunsWithItsOwnLengths() throws Exception {
    KeyScheduleV24 sender = schedule(FAKE);
    KeyScheduleV24 receiver = schedule(FAKE);

    assertThat(sender.serverHandshake().key()).hasSize(40);
    assertThat(sender.serverHandshake().iv()).hasSize(8);
    assertThat(sender.serverFinished(hashOf(FAKE, "x"))).hasSize(48);
    byte[] wire = sender.clientHandshake().seal(FrameTypeV24.VERIFY, new byte[] {1});
    assertThat(wire).hasSize(FrameReaderV24.HEADER_LENGTH + 1 + 20);
    assertThat(
            receiver
                .clientHandshake()
                .open(new FrameReaderV24.Frame(wire[0], Arrays.copyOfRange(wire, 5, wire.length))))
        .containsExactly(1);
  }

  @Test
  void aFinishedMacIsAcceptedOnlyFromItsSideAndForItsTranscript() {
    KeyScheduleV24 schedule = schedule(H1);
    byte[] hash = hashOf(H1, "verify");
    byte[] mac = schedule.serverFinished(hash);

    assertThat(schedule.verifyServerFinished(hash, mac)).isTrue();
    assertThat(schedule.verifyClientFinished(hash, mac)).isFalse();
    assertThat(schedule.verifyClientFinished(hash, schedule.clientFinished(hash))).isTrue();
    assertThat(schedule.verifyServerFinished(hashOf(H1, "other"), mac)).isFalse();
    assertThat(schedule.verifyServerFinished(hash, Arrays.copyOf(mac, mac.length - 1))).isFalse();
    for (int i = 0; i < mac.length; i++) {
      byte[] changed = mac.clone();
      changed[i] ^= 1;
      assertThat(schedule.verifyServerFinished(hash, changed)).as("byte %d", i).isFalse();
    }
  }

  @Test
  void theTrafficKeysAreDerivedOnce() {
    KeyScheduleV24 schedule = schedule(H1);
    schedule.traffic(new byte[64]);

    assertThatThrownBy(() -> schedule.traffic(new byte[64]))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void afterErasingNothingComesOutAndTheRecordKeysHandedOutLiveOn() throws Exception {
    KeyScheduleV24 schedule = schedule(H1);
    RecordKeyV24 handedOut = schedule.serverHandshake();

    schedule.erase();

    assertThat(schedule.early).containsOnly(0);
    assertThat(schedule.derivedEarly).containsOnly(0);
    assertThat(schedule.handshakeSecret).containsOnly(0);
    assertThat(schedule.derivedHandshake).containsOnly(0);
    assertThat(schedule.master).containsOnly(0);
    assertThat(schedule.serverFinishedKey).containsOnly(0);
    assertThat(schedule.clientFinishedKey).containsOnly(0);
    assertThatThrownBy(() -> schedule.serverFinished(new byte[64]))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> schedule.verifyClientFinished(new byte[64], new byte[64]))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> schedule.traffic(new byte[64]))
        .isInstanceOf(IllegalStateException.class);
    assertThat(handedOut.seal(FrameTypeV24.PING, new byte[0])).isNotEmpty();
  }

  @Test
  void aSecretOfAnotherLengthIsRefused() {
    assertThatThrownBy(() -> new KeyScheduleV24(H1, new byte[31], new byte[64]))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aTranscriptHashOfAnotherLengthIsRefused() {
    KeyScheduleV24 schedule = schedule(H1);
    byte[] mac = schedule.serverFinished(new byte[64]);

    for (int length : new int[] {0, 32, 63, 65, 300}) {
      byte[] hash = new byte[length];
      assertRefused(() -> new KeyScheduleV24(H1, secret(H1), hash));
      assertRefused(() -> schedule.traffic(hash));
      assertRefused(() -> schedule.serverFinished(hash));
      assertRefused(() -> schedule.clientFinished(hash));
      assertRefused(() -> schedule.verifyServerFinished(hash, mac));
      assertRefused(() -> schedule.verifyClientFinished(hash, mac));
    }
    // a refused hash does not use up the one derivation of the traffic keys
    assertThat(schedule.traffic(new byte[64])).isNotNull();
  }

  private static void assertRefused(ThrowingCallable call) {
    assertThatThrownBy(call)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("transcript hash");
  }

  @Test
  void labelAndContextHaveToFitTheirLengthByte() {
    byte[] longest = new byte[255];
    byte[] tooLong = new byte[256];

    assertThat(KeyScheduleV24.info(H1.tag(), "l".repeat(255), longest, 32)).hasSize(2 + 2 + 512);
    assertThatThrownBy(() -> KeyScheduleV24.info(H1.tag(), "l".repeat(256), longest, 32))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> KeyScheduleV24.info(H1.tag(), "rp24 s hs", tooLong, 32))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
