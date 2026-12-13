package im.redpanda.identity.crypt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Random;
import org.bouncycastle.util.encoders.DecoderException;
import org.bouncycastle.util.encoders.Hex;
import org.junit.jupiter.api.Test;

/**
 * T189 step 03 replaced BouncyCastle's {@code Hex.decode(String)} in {@link Sha256Hash} and {@link
 * Utils} by JDK means. This test holds the replacement against the original (BouncyCastle is still
 * on the test classpath): the same strings are accepted, with the same result, and the same strings
 * are rejected.
 *
 * <p>The type of the rejection is the same at the public API: BouncyCastle threw its {@code
 * DecoderException}, an {@code IllegalStateException}; the replacement throws a plain {@code
 * IllegalStateException} for exactly the inputs BouncyCastle rejected, {@code null} included.
 */
class HexDecodingEquivalenceTest {

  private static final String[] CURATED = {
    "",
    "00",
    "0a",
    "0A",
    "deadBEEF",
    "DEADBEEF",
    "0123456789abcdefABCDEF",
    // whitespace BouncyCastle skips: space, tab, CR, LF - leading, trailing, between digits
    " ",
    "\n",
    " \t\r\n",
    " 0a",
    "0a ",
    "0 a",
    "0a 0b\n0c\r\n0d\t0e",
    "d e a d b e e f",
    "\n\n00\n\n",
    // odd number of digits
    "0",
    "abc",
    "abc ",
    " abc",
    "a b c",
    // not hex
    "0g",
    "g0",
    "zz",
    "0x00",
    "-1",
    "+1",
    "0a,0b",
    "0a:0b",
    // whitespace BouncyCastle does not skip
    "0a\u000b0b",
    "0a\f0b",
    "0a 0b",
    "0a 0b",
    // beyond ASCII: full-width and Arabic-Indic digits, a char above the decoding table
    "０１",
    "٠١",
    "0é",
    "😀",
    "00\u0000",
  };

  @Test
  void curatedInputs_decodeOrFailExactlyLikeBouncyCastle() {
    int accepted = 0;
    int rejected = 0;
    for (String input : CURATED) {
      if (sameOutcomeAsBouncyCastle(input)) {
        accepted++;
      } else {
        rejected++;
      }
    }
    assertThat(accepted).as("both outcomes occur").isGreaterThan(10);
    assertThat(rejected).as("both outcomes occur").isGreaterThan(10);
  }

  @Test
  void randomInputs_decodeOrFailExactlyLikeBouncyCastle() {
    char[] alphabet = "0123456789abcdefABCDEF0123456789abcdef \t\r\ngG-x\u000bé".toCharArray();
    Random random = new Random(0x4845_58L);
    int accepted = 0;
    int rejected = 0;
    for (int i = 0; i < 20_000; i++) {
      // mostly digits, so that long valid strings occur as well as broken ones
      int length = random.nextInt(24);
      int noise = random.nextInt(4) == 0 ? alphabet.length : 38;
      StringBuilder input = new StringBuilder();
      for (int c = 0; c < length; c++) {
        input.append(alphabet[random.nextInt(noise)]);
      }
      if (sameOutcomeAsBouncyCastle(input.toString())) {
        accepted++;
      } else {
        rejected++;
      }
    }
    assertThat(accepted).as("both outcomes occur").isGreaterThan(1000);
    assertThat(rejected).as("both outcomes occur").isGreaterThan(1000);
  }

  @Test
  void nullInput_failsOnBothSides() {
    assertThatThrownBy(() -> Hex.decode((String) null)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> Utils.decodeHex(null)).isInstanceOf(IllegalStateException.class);
    assertThat(Utils.parseAsHexOrBase58("0g")).isNull();
  }

  /** The decoder's output re-encodes to the lower-case form {@code bytesToHexString} writes. */
  @Test
  void decodedBytes_reencodeLikeBouncyCastleToHexString() {
    byte[] bytes = new byte[256];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }
    String hex = Utils.bytesToHexString(bytes);

    assertThat(hex).isEqualTo(Hex.toHexString(bytes));
    assertThat(Utils.decodeHex(hex)).isEqualTo(bytes);
    assertThat(Utils.decodeHex(hex.toUpperCase())).isEqualTo(bytes);
  }

  @Test
  void parseAsHexOrBase58_prefersHexAndFallsBackToBase58AsBefore() {
    byte[] payload = {1, 2, 3, 4, 5};
    byte[] checksum = Utils.doubleDigest(payload);
    byte[] withChecksum = new byte[payload.length + 4];
    System.arraycopy(payload, 0, withChecksum, 0, payload.length);
    System.arraycopy(checksum, 0, withChecksum, payload.length, 4);
    String base58 = Base58.encode(withChecksum);

    assertThat(Utils.parseAsHexOrBase58("0A0b")).containsExactly(0x0a, 0x0b);
    assertThat(Utils.parseAsHexOrBase58(" 0a\n0b ")).containsExactly(0x0a, 0x0b);
    assertThat(Utils.parseAsHexOrBase58("")).isEmpty();
    assertThat(base58).matches(".*[^0-9a-fA-F].*");
    assertThat(Utils.parseAsHexOrBase58(base58)).isEqualTo(payload);
    assertThat(Utils.parseAsHexOrBase58("not hex, not base58!")).isNull();
    assertThat(Utils.parseAsHexOrBase58("abc")).isNull();
  }

  /**
   * {@code new Sha256Hash(String)} checks only the length of the string, so a 64-character string
   * with whitespace gives a shorter hash - before and after.
   */
  @Test
  void sha256HashFromString_behavesAsBefore() {
    String lower = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
    String withWhitespace = lower.substring(0, 62) + " \n";

    assertThat(new Sha256Hash(lower).getBytes()).isEqualTo(Hex.decode(lower));
    assertThat(new Sha256Hash(lower.toUpperCase()).getBytes()).isEqualTo(Hex.decode(lower));
    assertThat(new Sha256Hash(lower.toUpperCase())).isEqualTo(new Sha256Hash(lower));
    assertThat(new Sha256Hash(lower)).hasToString(lower);
    assertThat(new Sha256Hash(withWhitespace).getBytes())
        .isEqualTo(Hex.decode(withWhitespace))
        .hasSize(31);

    assertThatThrownBy(() -> new Sha256Hash(lower.substring(1)))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Sha256Hash(lower + "00"))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    String notHex = lower.substring(0, 63) + "g";
    assertThatThrownBy(() -> Hex.decode(notHex)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> new Sha256Hash(notHex)).isInstanceOf(IllegalStateException.class);
    String oddDigits = lower.substring(0, 63) + " ";
    assertThatThrownBy(() -> Hex.decode(oddDigits)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> new Sha256Hash(oddDigits)).isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> new Sha256Hash((String) null))
        .isExactlyInstanceOf(NullPointerException.class);
  }

  /**
   * Asserts that the replacement and BouncyCastle agree on the input.
   *
   * @return whether both accepted it
   */
  private static boolean sameOutcomeAsBouncyCastle(String input) {
    byte[] expected;
    try {
      expected = Hex.decode(input);
    } catch (DecoderException e) {
      assertThat(e).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> Utils.decodeHex(input))
          .as("rejected by BouncyCastle: %s", printable(input))
          .isInstanceOf(IllegalStateException.class);
      return false;
    }
    assertThat(Utils.decodeHex(input)).as(printable(input)).isEqualTo(expected);
    return true;
  }

  private static String printable(String input) {
    StringBuilder out = new StringBuilder();
    for (char c : input.toCharArray()) {
      out.append(c > 0x20 && c < 0x7f ? String.valueOf(c) : String.format("\\u%04x", (int) c));
    }
    return out.toString();
  }
}
