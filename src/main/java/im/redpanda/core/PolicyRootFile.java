package im.redpanda.core;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Reads a trusted root, public data only:
 *
 * <pre>
 * {"format":"redpanda-policy-root","version":1,"rootProfile":32769,"minPolicyEpoch":1,
 *  "publicKeys":["..."],"signedBaseline":"..."}
 * </pre>
 *
 * <p>The keys are Base64, one per algorithm of the profile, ascending by algorithm; the baseline is
 * the Base64 of a {@code SignedPolicy}. It comes from the file of a test root or from the resource
 * a release embeds.
 */
public final class PolicyRootFile {

  static final String FORMAT = "redpanda-policy-root";
  static final int VERSION = 1;

  static final String EMBEDDED_RESOURCE = "/policy-root.json";

  /**
   * Room for a baseline of {@link PolicyStore#MAX_STORED_BYTES} as Base64 in JSON, and the keys.
   */
  private static final int MAX_FILE_BYTES = 2 * PolicyStore.MAX_STORED_BYTES;

  private PolicyRootFile() {}

  /**
   * @throws IOException if the file cannot be read or does not describe a root
   */
  static TrustedRoot read(SuiteRegistry registry, File file) throws IOException {
    // reading a pipe would never return
    if (!Files.isRegularFile(file.toPath())) {
      throw new IOException(file + " is not a regular file");
    }
    if (Files.size(file.toPath()) > MAX_FILE_BYTES) {
      throw new IOException(file + " is too large to describe a root");
    }
    return parse(registry, Files.readAllBytes(file.toPath()));
  }

  /**
   * The root this build embeds, empty if it has none.
   *
   * @throws IllegalStateException if the embedded resource does not describe a root
   */
  static Optional<TrustedRoot> embedded(SuiteRegistry registry) {
    return resource(registry, EMBEDDED_RESOURCE);
  }

  static Optional<TrustedRoot> resource(SuiteRegistry registry, String name) {
    try (InputStream in = PolicyRootFile.class.getResourceAsStream(name)) {
      if (in == null) {
        return Optional.empty();
      }
      return Optional.of(parse(registry, in.readAllBytes()));
    } catch (IOException e) {
      throw new IllegalStateException("broken root resource " + name + ": " + e.getMessage(), e);
    }
  }

  private static TrustedRoot parse(SuiteRegistry registry, byte[] content) throws IOException {
    JsonObject json = StateFormat.parse(content, FORMAT, VERSION);
    int profile = StateFormat.optInt(json, "rootProfile", -1);
    requireWhole(json, "rootProfile");
    long minPolicyEpoch = StateFormat.optLong(json, "minPolicyEpoch", -1);
    requireWhole(json, "minPolicyEpoch");
    List<byte[]> publicKeys = publicKeys(json);
    byte[] baseline = StateFormat.optBase64(json, "signedBaseline");
    if (baseline == null) {
      throw new IOException("missing member 'signedBaseline'");
    }
    try {
      return new TrustedRoot(
          RootProfile.of(registry, profile, publicKeys), minPolicyEpoch, baseline);
    } catch (IllegalArgumentException | InvalidKeyException e) {
      throw new IOException(e.getMessage(), e);
    }
  }

  /** The number readers of {@link StateFormat} cut off a fraction. */
  private static void requireWhole(JsonObject json, String member) throws IOException {
    JsonElement element = json.get(member);
    if (element == null || element.isJsonNull()) {
      return;
    }
    try {
      element.getAsBigDecimal().longValueExact();
    } catch (ArithmeticException | NumberFormatException e) {
      throw new IOException("member '" + member + "' is not a whole number", e);
    }
  }

  private static List<byte[]> publicKeys(JsonObject json) throws IOException {
    JsonElement element = json.get("publicKeys");
    if (element == null || !element.isJsonArray()) {
      throw new IOException("missing array member 'publicKeys'");
    }
    List<byte[]> keys = new ArrayList<>();
    for (JsonElement key : element.getAsJsonArray()) {
      JsonObject holder = new JsonObject();
      holder.add("publicKeys", key);
      byte[] bytes = StateFormat.optBase64(holder, "publicKeys");
      if (bytes == null) {
        throw new IOException("missing value in 'publicKeys'");
      }
      keys.add(bytes);
    }
    return keys;
  }
}
