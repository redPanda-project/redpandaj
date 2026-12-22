package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.suite.Protocol24Suites;
import java.io.File;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HexFormat;
import java.util.Objects;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The test testnet root of the vectors starts a node's policy, as {@code redpanda.testRoot}. */
class PolicyRootVectorTest {

  @TempDir File directory;
  @TempDir File rootDirectory;

  @Test
  void theTestRootFileStartsTheNodePolicyWithTheBaselineOfTheVectors() throws Exception {
    File file = new File(rootDirectory, "policy-root-testnet.json");
    try (InputStream in = resource("policy-root-testnet.json")) {
      Files.copy(in, file.toPath());
    }
    ServerContext context = new ServerContext();
    context.setPort(4712);
    context.setProtocol24(true);

    PolicyStartup.start(
        context, directory, Protocol24Suites::registry, file::getPath, false, EmbeddedRoot::choose);

    JsonObject baseline;
    try (InputStreamReader in =
        new InputStreamReader(resource("policy.json"), StandardCharsets.UTF_8)) {
      baseline =
          JsonParser.parseReader(in)
              .getAsJsonObject()
              .getAsJsonArray("policies")
              .get(0)
              .getAsJsonObject();
    }
    NodePolicy policy = context.getNodePolicy();
    assertThat(policy.signedPolicy())
        .isEqualTo(HexFormat.of().parseHex(baseline.get("signedPolicy").getAsString()));
    assertThat(policy.view().epoch()).isEqualTo(1);
    assertThat(policy.view().testnetRoot()).isTrue();
    assertThat(policy.view().preferenceOrder(Layer.LINK))
        .containsExactly(SuiteId.of(0x0111), SuiteId.of(0x0112));
    assertThat(policy.view().unusableLayers()).isEmpty();
  }

  private static InputStream resource(String name) {
    return Objects.requireNonNull(
        PolicyRootVectorTest.class.getResourceAsStream("/crypto-vectors/" + name), name);
  }
}
