package im.redpanda.crypto.provider.bc;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;

/**
 * Reads the filtered NIST ACVP files under {@code vectors/acvp/} (see the README there) for the
 * signature adapter tests: one test group by {@code tgId}, after checking its parameter set and the
 * group properties the test relies on, so that a regenerated file with other groups fails loudly
 * instead of passing vacuously.
 */
final class AcvpVectors {

  private static final HexFormat HEX = HexFormat.of();

  private AcvpVectors() {}

  /**
   * The tests of group {@code tgId} in {@code file}; every group in the file must have {@code
   * parameterSet}, and the selected group must carry every given property with the given value.
   */
  static List<JsonObject> group(
      String file, String parameterSet, int tgId, Map<String, Object> properties) {
    JsonObject root = load("/vectors/acvp/" + file);
    List<JsonObject> tests = new ArrayList<>();
    int found = 0;
    for (JsonElement element : root.getAsJsonArray("testGroups")) {
      JsonObject group = element.getAsJsonObject();
      assertThat(group.get("parameterSet").getAsString()).as(file).isEqualTo(parameterSet);
      if (group.get("tgId").getAsInt() != tgId) {
        continue;
      }
      found++;
      for (Map.Entry<String, Object> property : properties.entrySet()) {
        JsonElement value = group.get(property.getKey());
        assertThat(value).as(file + " tgId " + tgId + " " + property.getKey()).isNotNull();
        Object actual =
            property.getValue() instanceof Boolean ? value.getAsBoolean() : value.getAsString();
        assertThat(actual)
            .as(file + " tgId " + tgId + " " + property.getKey())
            .isEqualTo(property.getValue());
      }
      group.getAsJsonArray("tests").forEach(t -> tests.add(t.getAsJsonObject()));
    }
    assertThat(found).as(file + " tgId " + tgId).isEqualTo(1);
    return tests;
  }

  static byte[] hex(JsonObject test, String name) {
    assertThat(test.has(name)).as("tcId " + tcId(test) + " has " + name).isTrue();
    return HEX.parseHex(test.get(name).getAsString());
  }

  static int tcId(JsonObject test) {
    return test.get("tcId").getAsInt();
  }

  private static JsonObject load(String resource) {
    try (InputStream in = AcvpVectors.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("missing test resource " + resource);
      }
      return JsonParser.parseReader(new InputStreamReader(in, StandardCharsets.UTF_8))
          .getAsJsonObject();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
