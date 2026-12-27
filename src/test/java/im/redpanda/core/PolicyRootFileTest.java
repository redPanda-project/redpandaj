package im.redpanda.core;

import static im.redpanda.core.PolicyTestSupport.rootJson;
import static im.redpanda.core.PolicyTestSupport.write;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.TestPolicies;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PolicyRootFileTest {

  private static final byte[] BASELINE = {7, 8, 9};

  @TempDir File directory;

  private static JsonObject good() {
    return rootJson(TestRoots.TESTNET, 3, BASELINE);
  }

  private TrustedRoot read(JsonObject json) throws IOException {
    return PolicyRootFile.read(TestPolicies.SUITES, write(new File(directory, "root"), json));
  }

  @Test
  void aRootFileIsReadAsItsRoot() throws Exception {
    TrustedRoot root = read(good());

    assertThat(root.profile().id()).isEqualTo(0x8001);
    assertThat(root.minPolicyEpoch()).isEqualTo(3);
    assertThat(root.signedBaseline()).isEqualTo(BASELINE);
  }

  @Test
  void everyDefectIsRefused() {
    List<Consumer<JsonObject>> defects =
        List.of(
            j -> j.addProperty("format", "redpanda-crypto-policy"),
            j -> j.addProperty("version", 2),
            j -> j.remove("rootProfile"),
            j -> j.addProperty("rootProfile", 2),
            j -> j.addProperty("rootProfile", 0x1_0000_8001L),
            j -> j.addProperty("rootProfile", "testnet"),
            j -> j.remove("minPolicyEpoch"),
            j -> j.addProperty("minPolicyEpoch", 0),
            j -> j.remove("publicKeys"),
            j -> j.addProperty("publicKeys", "AQ=="),
            j -> j.add("publicKeys", new JsonArray()),
            j -> j.getAsJsonArray("publicKeys").remove(1),
            j -> j.getAsJsonArray("publicKeys").add("AQ=="),
            j -> j.getAsJsonArray("publicKeys").set(0, JsonNull.INSTANCE),
            j -> j.getAsJsonArray("publicKeys").set(1, new JsonObject()),
            j -> {
              JsonArray keys = j.getAsJsonArray("publicKeys");
              keys.add(keys.remove(0));
            },
            j -> j.remove("signedBaseline"),
            j -> j.addProperty("signedBaseline", ""),
            j -> j.addProperty("signedBaseline", "not base64!"));
    for (int i = 0; i < defects.size(); i++) {
      JsonObject json = good();
      defects.get(i).accept(json);
      assertThatThrownBy(() -> read(json)).as("defect %d", i).isInstanceOf(IOException.class);
    }
  }

  @Test
  void aMissingOrForeignFileIsRefused() throws Exception {
    File missing = new File(directory, "missing");
    assertThatThrownBy(() -> PolicyRootFile.read(TestPolicies.SUITES, missing))
        .isInstanceOf(IOException.class);
    File garbage = new File(directory, "garbage");
    Files.writeString(garbage.toPath(), "not json");
    assertThatThrownBy(() -> PolicyRootFile.read(TestPolicies.SUITES, garbage))
        .isInstanceOf(IOException.class);
  }

  @Test
  void aPipeInPlaceOfTheFileIsRefusedAndDoesNotBlock() throws Exception {
    File pipe = new File(directory, "pipe");
    assumeThat(new ProcessBuilder("mkfifo", pipe.getPath()).start().waitFor()).isZero();
    assertTimeoutPreemptively(
        Duration.ofSeconds(5),
        () ->
            assertThatThrownBy(() -> PolicyRootFile.read(TestPolicies.SUITES, pipe))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a regular file"));
  }

  @Test
  void theResourceIsEmptyIfAbsentAndAnErrorIfBroken() {
    assertThat(PolicyRootFile.resource(TestPolicies.SUITES, "/no-such-root.json")).isEmpty();
    assertThatThrownBy(() -> PolicyRootFile.resource(TestPolicies.SUITES, "/log4j2.xml"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("/log4j2.xml");
  }
}
