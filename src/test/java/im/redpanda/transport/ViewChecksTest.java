package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.transport.ViewChecks.Kind;
import im.redpanda.transport.ViewChecks.Seen;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The checks see each of the things they are there for, and nothing in clean records. */
class ViewChecksTest {

  private static final byte[] OF_A = SecureRandoms.randomBytes(20);
  private static final byte[] OF_B = SecureRandoms.randomBytes(20);
  private static final Map<String, List<byte[]>> MAILBOXES =
      Map.of("A", List.of(OF_A), "B", List.of(OF_B));

  private static Seen opened(String server, byte[] bytes) {
    return new Seen(server, Kind.OPENED, null, bytes);
  }

  private static byte[] ascii(String text) {
    return text.getBytes(StandardCharsets.US_ASCII);
  }

  @Test
  void mailboxesOfBothAtOneServerAreSeenInEveryForm() {
    byte[] inProtobuf =
        MailItem.newBuilder().setPayload(ByteString.copyFrom(OF_B)).build().toByteArray();
    // in base64, and not at the start of what is encoded
    byte[] shifted = new byte[2 + OF_B.length];
    System.arraycopy(OF_B, 0, shifted, 2, OF_B.length);
    String text = Base64.getEncoder().encodeToString(shifted);
    for (byte[] second :
        List.of(OF_B, inProtobuf, ascii("for " + HexFormat.of().formatHex(OF_B)), ascii(text))) {
      List<Seen> records = List.of(opened("s1", OF_A), new Seen("s1", Kind.LOG, null, second));
      assertThat(ViewChecks.oneSide(records, MAILBOXES)).singleElement().asString().contains("s1");
    }
    assertThat(ViewChecks.oneSide(List.of(opened("s1", OF_A), opened("s2", OF_B)), MAILBOXES))
        .isEmpty();
  }

  @Test
  void sameBytesAtServersApartAreSeen() {
    byte[] number = SecureRandoms.randomBytes(12);
    assertThat(ViewChecks.sameBytes(List.of(opened("s1", number), opened("s3", number)), List.of()))
        .singleElement()
        .asString()
        .startsWith("s1 and s3");
    // handed from one to the other, allowed by the list, padding only
    List<Seen> handed =
        List.of(new Seen("s1", Kind.OUT, "s2", number), new Seen("s2", Kind.IN, "s1", number));
    assertThat(ViewChecks.sameBytes(handed, List.of())).isEmpty();
    assertThat(
            ViewChecks.sameBytes(
                List.of(opened("s1", number), opened("s3", number)), List.of(number)))
        .isEmpty();
    assertThat(
            ViewChecks.sameBytes(
                List.of(opened("s1", new byte[40]), opened("s3", new byte[40])), List.of()))
        .isEmpty();
  }

  @Test
  void byteValuesThatDifferInTheHighBitsCountAsDifferent() {
    // six values, which are only two in their lower six bits
    byte[] number = HexFormat.of().parseHex("014181c10242014181c10242");
    assertThat(ViewChecks.sameBytes(List.of(opened("s1", number), opened("s3", number)), List.of()))
        .singleElement()
        .asString()
        .startsWith("s1 and s3");
  }

  @Test
  void bytesSentOnByAServerThatOpensAreSeen() {
    byte[] number = SecureRandoms.randomBytes(30);
    List<Seen> passed =
        List.of(
            new Seen("s2", Kind.IN, "s1", number),
            new Seen("s2", Kind.OUT, "s3", number),
            new Seen("s1", Kind.OUT, "s2", number),
            new Seen("s3", Kind.IN, "s2", number));
    assertThat(ViewChecks.sameBytes(passed, List.of()))
        .singleElement()
        .asString()
        .startsWith("s1 and s3");
    List<Seen> opens = new ArrayList<>(passed);
    opens.add(opened("s2", SecureRandoms.randomBytes(12)));
    assertThat(ViewChecks.sameBytes(opens, List.of()))
        .anyMatch(finding -> finding.startsWith("s2 sends on"));
  }

  @Test
  void aSecondItemIsSeen() {
    assertThat(ViewChecks.secondItem(Map.of("A", 1), Map.of("A", 2))).hasSize(1);
    assertThat(ViewChecks.secondItem(Map.of("A", 1), Map.of("A", 1))).isEmpty();
  }
}
