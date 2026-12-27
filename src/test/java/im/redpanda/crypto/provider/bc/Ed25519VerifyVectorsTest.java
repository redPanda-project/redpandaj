package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The reference verdicts of signature verification, shared with the app, against {@link BcEd25519}
 * (T237; origin and format: {@code crypto-vectors/README.md}). A new Bouncy Castle version must not
 * change a verdict.
 */
class Ed25519VerifyVectorsTest {

  private static final String FILE = "/crypto-vectors/ed25519-verify-bc.json";
  private static final String SHA_256 =
      "c0feb57aadc783e96af54087c6a811d77b93b524d8276c6a6fbb4088a6f17f7a";

  private static final HexFormat HEX = HexFormat.of();

  private final BcEd25519 ed25519 = new BcEd25519();

  @Test
  void theFileIsTheOneTheAppUses() throws IOException, NoSuchAlgorithmException {
    byte[] digest = MessageDigest.getInstance("SHA-256").digest(fileBytes());

    assertThat(HEX.formatHex(digest)).isEqualTo(SHA_256);
  }

  @Test
  void everyCaseHasItsReferenceVerdict() throws IOException {
    List<String> differing = new ArrayList<>();
    int accepted = 0;
    int rejected = 0;
    JsonObject file =
        JsonParser.parseString(new String(fileBytes(), StandardCharsets.UTF_8)).getAsJsonObject();
    for (JsonElement element : file.getAsJsonArray("cases")) {
      JsonObject c = element.getAsJsonObject();
      boolean valid = c.get("valid").getAsBoolean();
      if (verdict(hex(c, "pk"), hex(c, "msg"), hex(c, "sig")) != valid) {
        differing.add(
            "case " + (accepted + rejected) + " (" + c.get("kind").getAsString() + "): " + valid);
      }
      if (valid) {
        accepted++;
      } else {
        rejected++;
      }
    }

    assertThat(differing).as("cases with another verdict than the file's").isEmpty();
    assertThat(accepted).as("accepted cases").isEqualTo(1330);
    assertThat(rejected).as("rejected cases").isEqualTo(2755);
  }

  /** As in production: a key the adapter does not take verifies nothing. */
  private boolean verdict(byte[] key, byte[] message, byte[] signature) {
    try {
      return ed25519.verify(ed25519.publicKey(key), message, signature);
    } catch (InvalidKeyException e) {
      return false;
    }
  }

  private static byte[] hex(JsonObject object, String field) {
    return HEX.parseHex(object.get(field).getAsString());
  }

  private static byte[] fileBytes() throws IOException {
    try (InputStream in = Ed25519VerifyVectorsTest.class.getResourceAsStream(FILE)) {
      assertThat(in).as(FILE).isNotNull();
      return in.readAllBytes();
    }
  }
}
