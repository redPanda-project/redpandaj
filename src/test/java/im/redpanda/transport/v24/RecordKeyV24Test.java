package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.TestSuites;
import java.security.GeneralSecurityException;
import java.security.ProviderException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

class RecordKeyV24Test {

  private static final long LAST = 0xFFFF_FFFEL;
  private static final byte[] TAG = {0x01, 0x11};
  private static final byte[] TEXT = {10, 20, 30, 40};

  private static final List<LinkSuite> SUITES =
      List.of(
          Protocol24Suites.registry().link(SuiteId.of(0x0111)).orElseThrow(),
          Protocol24Suites.registry().link(SuiteId.of(0x0112)).orElseThrow(),
          TestSuites.fakeKemLink());

  private final Aead aead = SUITES.get(0).aead();
  private final byte[] key = filled(aead.keyLength(), 0x11);
  private final byte[] iv = HexFormat.of().parseHex("a0a1a2a3a4a5a6a7a8a9aaab");

  private RecordKeyV24 recordKey(long counter) {
    return new RecordKeyV24(aead, key, iv, TAG, counter);
  }

  private static byte[] filled(int length, int value) {
    byte[] bytes = new byte[length];
    Arrays.fill(bytes, (byte) value);
    return bytes;
  }

  /** The frame a reader would hand out for these wire bytes. */
  private static FrameReaderV24.Frame frame(byte[] wire) {
    return new FrameReaderV24.Frame(
        wire[0], Arrays.copyOfRange(wire, FrameReaderV24.HEADER_LENGTH, wire.length));
  }

  @Test
  void theNonceIsTheIvXorTheCounter() {
    RecordKeyV24 recordKey = recordKey(0);
    HexFormat hex = HexFormat.of();

    assertThat(hex.formatHex(recordKey.nonce(0))).isEqualTo("a0a1a2a3a4a5a6a7a8a9aaab");
    assertThat(hex.formatHex(recordKey.nonce(1))).isEqualTo("a0a1a2a3a4a5a6a7a8a9aaaa");
    assertThat(hex.formatHex(recordKey.nonce(LAST))).isEqualTo("a0a1a2a3a4a5a6a757565555");
  }

  @Test
  void aFrameCarriesHeaderCiphertextAndTagButNoNonce() throws Exception {
    byte[] wire = recordKey(0).seal(FrameTypeV24.VERIFY, TEXT);

    byte[] aad = HexFormat.of().parseHex("25000000140111");
    byte[] body = aead.seal(key, iv, TEXT, aad);
    assertThat(wire).isEqualTo(HandshakeCodecV24.frame(FrameTypeV24.VERIFY, body));
    assertThat(wire).hasSize(FrameReaderV24.HEADER_LENGTH + TEXT.length + aead.tagLength());
  }

  @Test
  void framesOpenInTheOrderTheyWereSealed() throws Exception {
    for (LinkSuite suite : SUITES) {
      Aead cipher = suite.aead();
      byte[] secret = filled(cipher.keyLength(), 1);
      byte[] staticIv = filled(cipher.nonceLength(), 2);
      RecordKeyV24 sender = new RecordKeyV24(cipher, secret, staticIv, TAG);
      RecordKeyV24 receiver = new RecordKeyV24(cipher, secret, staticIv, TAG);

      byte[] first = sender.seal(FrameTypeV24.PING, new byte[0]);
      byte[] second = sender.seal((byte) 0x70, TEXT);
      byte[] third = sender.seal(FrameTypeV24.PING, new byte[0]);

      assertThat(third).isNotEqualTo(first).hasSize(5 + cipher.tagLength());
      assertThat(receiver.open(frame(first))).isEmpty();
      assertThat(receiver.open(frame(second))).isEqualTo(TEXT);
      assertThat(receiver.open(frame(third))).isEmpty();
    }
  }

  @Test
  void aReorderedOrDroppedFrameKillsTheReceiver() throws Exception {
    RecordKeyV24 sender = recordKey(0);
    byte[] first = sender.seal(FrameTypeV24.PING, TEXT);
    byte[] second = sender.seal(FrameTypeV24.PING, TEXT);
    RecordKeyV24 receiver = recordKey(0);

    assertThatThrownBy(() -> receiver.open(frame(second)))
        .isInstanceOf(AeadAuthenticationException.class);

    assertDead(receiver, first);
  }

  @Test
  void aRepeatedFrameKillsTheReceiver() throws Exception {
    RecordKeyV24 sender = recordKey(0);
    byte[] first = sender.seal(FrameTypeV24.PING, TEXT);
    byte[] second = sender.seal(FrameTypeV24.PING, TEXT);
    RecordKeyV24 receiver = recordKey(0);
    receiver.open(frame(first));

    assertThatThrownBy(() -> receiver.open(frame(first)))
        .isInstanceOf(AeadAuthenticationException.class);

    assertDead(receiver, second);
  }

  @Test
  void eachPartOfTheAssociatedDataCounts() throws Exception {
    byte[] wire = recordKey(0).seal(FrameTypeV24.VERIFY, TEXT);
    assertThat(recordKey(0).open(frame(wire))).isEqualTo(TEXT);

    byte[] otherType = wire.clone();
    otherType[0] = FrameTypeV24.IDENTITY;
    assertThatThrownBy(() -> recordKey(0).open(frame(otherType)))
        .isInstanceOf(AeadAuthenticationException.class);

    // the same ciphertext length on the wire, another length under the tag
    byte[] otherLength = aead.seal(key, iv, TEXT, HexFormat.of().parseHex("25000000150111"));
    assertThatThrownBy(
            () -> recordKey(0).open(new FrameReaderV24.Frame(FrameTypeV24.VERIFY, otherLength)))
        .isInstanceOf(AeadAuthenticationException.class);

    RecordKeyV24 otherSuite = new RecordKeyV24(aead, key, iv, new byte[] {0x01, 0x12});
    assertThatThrownBy(() -> otherSuite.open(frame(wire)))
        .isInstanceOf(AeadAuthenticationException.class);
  }

  @Test
  void theSenderUsesTheLastCounterAndNoMore() throws Exception {
    RecordKeyV24 sender = recordKey(LAST);

    byte[] wire = sender.seal(FrameTypeV24.PING, TEXT);

    assertThat(recordKey(LAST).open(frame(wire))).isEqualTo(TEXT);
    assertThatThrownBy(() -> sender.seal(FrameTypeV24.PING, TEXT))
        .isInstanceOf(GeneralSecurityException.class)
        .hasMessageContaining("used up");
    assertThat(sender.key()).containsOnly(0);
    assertThatThrownBy(() -> recordKey(LAST + 1).seal(FrameTypeV24.PING, TEXT))
        .isInstanceOf(GeneralSecurityException.class);
  }

  @Test
  void theReceiverOpensTheLastCounterAndNoMore() throws Exception {
    byte[] last = recordKey(LAST).seal(FrameTypeV24.PING, TEXT);
    byte[] beyond =
        aead.seal(
            key, recordKey(0).nonce(LAST + 1), TEXT, HexFormat.of().parseHex("05000000140111"));
    RecordKeyV24 receiver = recordKey(LAST);

    assertThat(receiver.open(frame(last))).isEqualTo(TEXT);
    assertThatThrownBy(() -> receiver.open(new FrameReaderV24.Frame(FrameTypeV24.PING, beyond)))
        .isInstanceOf(GeneralSecurityException.class)
        .hasMessageContaining("used up");
    assertThat(receiver.iv()).containsOnly(0);
  }

  @Test
  void anErasedKeyIsDead() throws Exception {
    byte[] wire = recordKey(0).seal(FrameTypeV24.PING, TEXT);
    RecordKeyV24 recordKey = recordKey(0);

    recordKey.erase();

    assertThat(recordKey.key()).containsOnly(0);
    assertThat(recordKey.iv()).containsOnly(0);
    assertDead(recordKey, wire);
    assertThat(key).containsOnly(0x11);
  }

  @Test
  void aFailedSealKillsTheKey() throws Exception {
    byte[] wire = recordKey(0).seal(FrameTypeV24.PING, TEXT);
    for (Exception failure :
        List.of(new GeneralSecurityException("checked"), new ProviderException("unchecked"))) {
      RecordKeyV24 recordKey = new RecordKeyV24(new FailsOnce(aead, failure), key, iv, TAG);

      assertThatThrownBy(() -> recordKey.seal(FrameTypeV24.PING, TEXT)).isSameAs(failure);

      assertDead(recordKey, wire);
      assertThat(recordKey.key()).containsOnly(0);
      assertThat(recordKey.iv()).containsOnly(0);
    }
  }

  @Test
  void aCounterOutsideItsRangeIsRefused() {
    for (long counter : new long[] {Long.MIN_VALUE, -1, LAST + 2, Long.MAX_VALUE}) {
      assertThatThrownBy(() -> recordKey(counter)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  /** An AEAD whose first {@code seal} throws the given exception. */
  private static final class FailsOnce implements Aead {

    private final Aead delegate;
    private Exception failure;

    FailsOnce(Aead delegate, Exception failure) {
      this.delegate = delegate;
      this.failure = failure;
    }

    @Override
    public AlgId algId() {
      return delegate.algId();
    }

    @Override
    public int keyLength() {
      return delegate.keyLength();
    }

    @Override
    public int nonceLength() {
      return delegate.nonceLength();
    }

    @Override
    public int tagLength() {
      return delegate.tagLength();
    }

    @Override
    public byte[] seal(byte[] key, byte[] nonce, byte[] plaintext, byte[] aad)
        throws GeneralSecurityException {
      Exception first = failure;
      failure = null;
      if (first instanceof GeneralSecurityException checked) {
        throw checked;
      }
      if (first instanceof RuntimeException unchecked) {
        throw unchecked;
      }
      return delegate.seal(key, nonce, plaintext, aad);
    }

    @Override
    public byte[] open(byte[] key, byte[] nonce, byte[] ciphertextAndTag, byte[] aad)
        throws GeneralSecurityException {
      return delegate.open(key, nonce, ciphertextAndTag, aad);
    }
  }

  private static void assertDead(RecordKeyV24 recordKey, byte[] wire) {
    assertThatThrownBy(() -> recordKey.open(frame(wire)))
        .isInstanceOf(GeneralSecurityException.class)
        .hasMessageContaining("dead");
    assertThatThrownBy(() -> recordKey.seal(FrameTypeV24.PING, TEXT))
        .isInstanceOf(GeneralSecurityException.class)
        .hasMessageContaining("dead");
  }
}
