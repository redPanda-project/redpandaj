package im.redpanda.crypto.provider.bc;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads a Wycheproof test vector file from {@code src/test/resources/vectors/wycheproof/} (see the
 * README there for source and licence) into its test cases, each with the group it belongs to.
 */
final class WycheproofVectors {

  /** One test case and the parameters of its group. */
  record TestCase(JsonObject group, JsonObject test) {

    int tcId() {
      return test.get("tcId").getAsInt();
    }

    String result() {
      return test.get("result").getAsString();
    }

    String string(String name) {
      return test.get(name).getAsString();
    }

    @Override
    public String toString() {
      return "tcId " + tcId() + " (" + result() + ", " + test.get("comment").getAsString() + ")";
    }
  }

  private WycheproofVectors() {}

  /** All test cases of the file, in file order; checks {@code numberOfTests} against the count. */
  static List<TestCase> load(String fileName) {
    String resource = "/vectors/wycheproof/" + fileName;
    try (InputStream in = WycheproofVectors.class.getResourceAsStream(resource)) {
      if (in == null) {
        throw new IllegalStateException("missing test resource " + resource);
      }
      JsonObject root =
          JsonParser.parseReader(new InputStreamReader(in, StandardCharsets.UTF_8))
              .getAsJsonObject();
      List<TestCase> cases = new ArrayList<>();
      for (var group : root.getAsJsonArray("testGroups")) {
        for (var test : group.getAsJsonObject().getAsJsonArray("tests")) {
          cases.add(new TestCase(group.getAsJsonObject(), test.getAsJsonObject()));
        }
      }
      int declared = root.get("numberOfTests").getAsInt();
      if (cases.size() != declared) {
        throw new IllegalStateException(
            resource + " declares " + declared + " tests but has " + cases.size());
      }
      return cases;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
