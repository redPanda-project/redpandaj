package im.redpanda.crypto.proto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import java.io.ByteArrayOutputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** A signed message must not contain a varint of more than 10 bytes, wherever it stands. */
class CryptoProtoVarintTest {

  private static final HexFormat HEX = HexFormat.of();

  /** Ten bytes, the tenth with the continuation bit: the start of a varint of more than 10. */
  private static final String LONG = "80".repeat(9) + "81";

  interface Codec {
    Object parse(byte[] bytes) throws MalformedCryptoMessageException;
  }

  private enum Type {
    KEY_BUNDLE(CryptoProtoCodec::parseKeyBundle, KeyBundle.parser()),
    SIGNED_KEY_BUNDLE(CryptoProtoCodec::parseSignedKeyBundle, SignedKeyBundle.parser()),
    CRYPTO_POLICY(CryptoProtoCodec::parseCryptoPolicy, CryptoPolicy.parser()),
    SIGNED_POLICY(CryptoProtoCodec::parseSignedPolicy, SignedPolicy.parser()),
    SIGNATURE_BLOCK(CryptoProtoCodec::parseSignatureBlock, SignatureBlock.parser());

    final Codec codec;
    final Parser<? extends Message> plain;

    Type(Codec codec, Parser<? extends Message> plain) {
      this.codec = codec;
      this.plain = plain;
    }
  }

  static Stream<Arguments> longVarints() {
    return Stream.of(
        // uint64 fields, also one that a later occurrence overrides
        Arguments.of(Type.KEY_BUNDLE, "18" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "20" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "18" + LONG + "1801"),
        Arguments.of(Type.CRYPTO_POLICY, "10" + LONG),
        Arguments.of(Type.CRYPTO_POLICY, "18" + LONG),
        Arguments.of(Type.CRYPTO_POLICY, "220b18" + LONG),
        // unknown fields, in every message and in a group
        Arguments.of(Type.KEY_BUNDLE, "78" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "7b08" + LONG + "7c"),
        Arguments.of(Type.KEY_BUNDLE, "2a0b18" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "320b18" + LONG),
        Arguments.of(Type.SIGNED_KEY_BUNDLE, "78" + LONG),
        Arguments.of(Type.SIGNED_KEY_BUNDLE, "120b10" + LONG),
        Arguments.of(Type.SIGNED_KEY_BUNDLE, "120d0a0b18" + LONG),
        Arguments.of(Type.CRYPTO_POLICY, "78" + LONG),
        Arguments.of(Type.CRYPTO_POLICY, "2a0b10" + LONG),
        Arguments.of(Type.SIGNED_POLICY, "78" + LONG),
        Arguments.of(Type.SIGNED_POLICY, "120b18" + LONG),
        Arguments.of(Type.SIGNATURE_BLOCK, "10" + LONG),
        Arguments.of(Type.SIGNATURE_BLOCK, "0a0b18" + LONG),
        // tags, lengths, uint32 fields and packed elements
        Arguments.of(Type.KEY_BUNDLE, "f8" + "80".repeat(8) + "8100"),
        Arguments.of(Type.KEY_BUNDLE, "0a" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "38" + LONG),
        Arguments.of(Type.KEY_BUNDLE, "3a0a" + LONG));
  }

  @ParameterizedTest
  @MethodSource("longVarints")
  void aVarintOfMoreThanTenBytesIsRefused(Type type, String wire) {
    assertThatThrownBy(() -> type.codec.parse(HEX.parseHex(wire)))
        .isInstanceOf(MalformedCryptoMessageException.class);
  }

  /** Bits above 2^64 in the tenth byte are dropped, wherever the message ends. */
  @ParameterizedTest
  @ValueSource(ints = {0x00, 0x01, 0x02, 0x03, 0x7e, 0x7f})
  void aVarintOfTenBytesKeepsItsValue(int last) throws Exception {
    long expected = Long.MAX_VALUE | ((long) (last & 1) << 63);
    String seq = "18" + "ff".repeat(9) + HEX.toHexDigits((byte) last);

    for (String behind : List.of("", "0a080000000000000000")) {
      assertThat(CryptoProtoCodec.parseKeyBundle(HEX.parseHex(seq + behind)).getSeq())
          .isEqualTo(expected);
    }
  }

  /** What is not read as a message is not looked into. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        // a bytes field
        "0a0a" + "ffffffffffffffffffff",
        // a group of the unknown field 15: its field 5 is not sig_keys
        "7b2a0a" + "ffffffffffffffffffff" + "7c",
        // an unknown length-delimited field, and fixed width values
        "7a0a" + "ffffffffffffffffffff",
        "79ffffffffffffffff7dffffffff"
      })
  void opaqueBytesAreNotRead(String wire) throws Exception {
    byte[] bytes = HEX.parseHex(wire);

    assertThat(CryptoProtoCodec.parseKeyBundle(bytes)).isEqualTo(KeyBundle.parseFrom(bytes));
  }

  /**
   * Random messages against a second reading of the rule: the codec accepts exactly what protobuf
   * accepts and has no varint of more than 10 bytes.
   */
  @Test
  void randomMessagesFollowTheRule() throws Exception {
    Random random = new Random(251);
    for (Type type : Type.values()) {
      int accepted = 0;
      int refusedByTheRule = 0;
      for (int i = 0; i < 20_000; i++) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        boolean[] tooLong = new boolean[1];
        write(random, out, type.name(), 0, false, tooLong);
        byte[] wire = out.toByteArray();
        if (random.nextInt(4) == 0 && wire.length > 0) {
          // damage a byte; what was written is then no longer known
          wire[random.nextInt(wire.length)] ^= (byte) (1 << random.nextInt(8));
          tooLong = null;
        }
        Message plain = parsedByProtobuf(type, wire);
        boolean follows;
        try {
          type.codec.parse(wire);
          follows = true;
        } catch (MalformedCryptoMessageException e) {
          follows = false;
        }
        if (tooLong != null) {
          assertThat(follows)
              .as(type + " " + HEX.formatHex(wire))
              .isEqualTo(plain != null && !tooLong[0] && translates(plain));
          accepted += follows ? 1 : 0;
          refusedByTheRule += plain != null && tooLong[0] && translates(plain) ? 1 : 0;
        } else if (follows) {
          assertThat(plain).as(type + " " + HEX.formatHex(wire)).isNotNull();
        }
      }
      assertThat(accepted).as(type.name()).isGreaterThan(1000);
      assertThat(refusedByTheRule).as(type.name()).isGreaterThan(100);
    }
  }

  /** A signature block is also checked for its ids and their order. */
  private static boolean translates(Message message) {
    try {
      if (message instanceof SignatureBlock block) {
        CryptoProtoCodec.fromProto(block);
      }
      return true;
    } catch (MalformedCryptoMessageException e) {
      return false;
    }
  }

  private static Message parsedByProtobuf(Type type, byte[] wire) {
    try {
      return type.plain.parseFrom(wire);
    } catch (InvalidProtocolBufferException e) {
      return null;
    }
  }

  /** The message fields and, as {@code ""}, the packed number fields of each message. */
  private static final Map<String, Map<Integer, String>> FIELDS =
      Map.of(
          "KEY_BUNDLE", Map.of(5, "TYPED_KEY", 6, "TYPED_KEY", 7, ""),
          "SIGNED_KEY_BUNDLE", Map.of(2, "SIGNATURE_BLOCK"),
          "CRYPTO_POLICY", Map.of(4, "SUITE_RULE", 5, "SIG_SET"),
          "SIGNED_POLICY", Map.of(2, "SIGNATURE"),
          "SIGNATURE_BLOCK", Map.of(1, "SIGNATURE"),
          "SIG_SET", Map.of(1, ""),
          "TYPED_KEY", Map.of(),
          "SUITE_RULE", Map.of(),
          "SIGNATURE", Map.of());

  /**
   * Writes some fields of {@code message}, known and unknown, and notes in {@code tooLong} whether
   * one of the varints has more than 10 bytes.
   */
  private static void write(
      Random random,
      ByteArrayOutputStream out,
      String message,
      int depth,
      boolean inGroup,
      boolean[] tooLong) {
    for (int n = random.nextInt(4); n > 0; n--) {
      int number = 1 + random.nextInt(8);
      String nested = FIELDS.get(message).get(number);
      if (nested != null) {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        // in a group the value is opaque bytes of an unknown field
        boolean[] read = inGroup ? new boolean[1] : tooLong;
        if (nested.isEmpty()) {
          varint(random, value, random.nextInt(1000), read);
        } else {
          write(random, value, nested, depth + 1, false, read);
        }
        varint(random, out, number << 3 | 2, tooLong);
        varint(random, out, value.size(), tooLong);
        out.writeBytes(value.toByteArray());
      } else if (depth < 3 && random.nextInt(8) == 0) {
        varint(random, out, 15 << 3 | 3, tooLong);
        write(random, out, message, depth + 1, true, tooLong);
        varint(random, out, 15 << 3 | 4, tooLong);
      } else if (random.nextInt(4) == 0) {
        // a bytes value with what would be an endless varint
        varint(random, out, 14 << 3 | 2, tooLong);
        varint(random, out, 11, tooLong);
        out.writeBytes(HEX.parseHex("ff".repeat(11)));
      } else {
        // a number: a known field of this number, or an unknown one
        varint(random, out, number << 3, tooLong);
        varint(random, out, random.nextLong(), tooLong);
      }
    }
  }

  /** {@code value} as a varint, sometimes padded up to 11 bytes. */
  private static void varint(
      Random random, ByteArrayOutputStream out, long value, boolean[] tooLong) {
    int length = 1;
    while (length < 10 && value >>> (7 * length) != 0) {
      length++;
    }
    if (random.nextInt(16) == 0) {
      length = 10;
    }
    boolean overlong = length == 10 && random.nextInt(3) == 0;
    for (int i = 0; i < length; i++) {
      int bits = (int) (value >>> (7 * i)) & 0x7f;
      if (i == 9) {
        // only the lowest bit of the tenth byte is part of the value
        bits = bits & 1 | (random.nextBoolean() ? 0 : random.nextInt(64) << 1);
      }
      out.write(bits | (i < length - 1 || overlong ? 0x80 : 0));
    }
    // nothing is added behind an overlong varint: the next field follows its tenth byte
    tooLong[0] |= overlong;
  }
}
