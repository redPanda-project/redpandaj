package im.redpanda.testutil;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import org.bouncycastle.crypto.digests.SHAKEDigest;

/** What the generators of the files under {@code crypto-vectors} share, see the README there. */
public final class VectorInputs {

  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();

  private final String file;

  public VectorInputs(String file) {
    this.file = file;
  }

  /** {@code SHAKE256("rp-crypto-vectors-v1/<file>/<field>/<index>", length)}. */
  public byte[] derive(String field, int index, int length) {
    byte[] input =
        ("rp-crypto-vectors-v1/" + file + "/" + field + "/" + index)
            .getBytes(StandardCharsets.US_ASCII);
    SHAKEDigest shake = new SHAKEDigest(256);
    shake.update(input, 0, input.length);
    byte[] output = new byte[length];
    shake.doFinal(output, 0, length);
    return output;
  }

  /** A new top-level object with the fields every file starts with. */
  public JsonObject root() {
    JsonObject root = new JsonObject();
    root.addProperty("formatVersion", 1);
    root.addProperty(
        "derivation",
        "SHAKE256(ASCII(\"rp-crypto-vectors-v1/" + file + "/<field>/<index>\"), <length>)");
    return root;
  }

  public static String hex(byte[] bytes) {
    return HEX.formatHex(bytes);
  }

  public static byte[] hex(JsonObject object, String name) {
    return HEX.parseHex(object.get(name).getAsString());
  }

  /**
   * Fails if the committed file differs from the generated content; with {@code
   * -Dcrypto.vectors.write=true} writes it instead.
   */
  public void checkOrWrite(JsonObject generated) throws IOException {
    String text = GSON.toJson(generated) + "\n";
    if (Boolean.getBoolean("crypto.vectors.write")) {
      Files.writeString(Path.of("src", "test", "resources", "crypto-vectors", file), text);
    } else if (!text.equals(read(file))) {
      throw new AssertionError(file + " drifted from its generator; see crypto-vectors/README.md");
    }
  }

  /** The committed file and, if it is there, the one the Dart side made in the same format. */
  public List<JsonObject> committedFiles() throws IOException {
    List<JsonObject> files = new ArrayList<>();
    for (String name : new String[] {file, file.replace(".json", "-dart.json")}) {
      String text = read(name);
      if (text != null) {
        files.add(JsonParser.parseString(text).getAsJsonObject());
      } else if (name.equals(file)) {
        throw new AssertionError("missing " + file);
      }
    }
    return files;
  }

  private static String read(String name) throws IOException {
    try (InputStream in = VectorInputs.class.getResourceAsStream("/crypto-vectors/" + name)) {
      return in == null ? null : new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
