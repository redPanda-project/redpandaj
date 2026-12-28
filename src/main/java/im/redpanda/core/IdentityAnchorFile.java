package im.redpanda.core;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.StoreException;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The node's own identity anchor, keys and bundle as {@code identityAnchor<port>.json}. An
 * unreadable file is reported and left as it is: replacing it would replace the identity. A
 * symbolic link in its place counts as unreadable, whether or not its target exists.
 */
public final class IdentityAnchorFile implements IdentityStore {

  static final String FORMAT = "redpanda-identity-anchor";
  static final int VERSION = 1;

  private final File file;

  public IdentityAnchorFile(File directory, int port) {
    this.file = new File(directory, "identityAnchor" + port + ".json");
  }

  File file() {
    return file;
  }

  @Override
  public Optional<IdentityState> load() throws StoreException {
    // notExists, not !exists: a file that cannot even be looked at is not an absent one
    if (Files.notExists(file.toPath(), LinkOption.NOFOLLOW_LINKS)) {
      return Optional.empty();
    }
    if (Files.isSymbolicLink(file.toPath())) {
      throw new StoreException(file + " is a symbolic link; it is kept and not followed");
    }
    try {
      JsonObject json = StateFormat.parse(Files.readAllBytes(file.toPath()), FORMAT, VERSION);
      return Optional.of(
          new IdentityState(
              keys(json, "anchorKeys"),
              required(StateFormat.optBase64(json, "powNonce")),
              StateFormat.optLong(json, "seq", -1),
              keys(json, "sigKeys"),
              keys(json, "kemKeys"),
              StateFormat.optBase64(json, "signedBundle"),
              StateFormat.optLong(json, "hopKeyNotAfter", 0),
              retired(json)));
    } catch (IOException | RuntimeException e) {
      // the cause is not attached: a parser message may quote the content, which holds keys
      throw new StoreException(
          "cannot read " + file + " (" + e.getClass().getSimpleName() + "); the file is kept");
    }
  }

  @Override
  public void save(IdentityState state) throws StoreException {
    JsonObject json = StateFormat.document(FORMAT, VERSION);
    json.addProperty("seq", state.seq());
    json.addProperty("powNonce", StateFormat.base64(state.powNonce()));
    json.add("anchorKeys", array(state.anchorKeys()));
    json.add("sigKeys", array(state.sigKeys()));
    json.add("kemKeys", array(state.kemKeys()));
    json.addProperty("signedBundle", StateFormat.base64(state.signedBundle()));
    json.addProperty("hopKeyNotAfter", state.hopKeyNotAfter());
    JsonArray retired = new JsonArray();
    for (IdentityState.RetiredKey old : state.retiredKemKeys()) {
      JsonObject entry = new JsonObject();
      entry.addProperty("key", StateFormat.base64(old.key()));
      entry.addProperty("keepUntil", old.keepUntil());
      retired.add(entry);
    }
    json.add("retiredKemKeys", retired);
    try {
      Files.createDirectories(Objects.requireNonNull(file.toPath().toAbsolutePath().getParent()));
      StateFormat.writeOwnerOnly(file, new Gson().toJson(json).getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new StoreException("cannot write " + file, e);
    }
  }

  private static JsonArray array(List<byte[]> keys) {
    JsonArray array = new JsonArray();
    keys.forEach(key -> array.add(StateFormat.base64(key)));
    return array;
  }

  private static List<byte[]> keys(JsonObject json, String member) throws IOException {
    JsonElement element = json.get(member);
    if (element == null || !element.isJsonArray()) {
      throw new IOException("missing array member '" + member + "'");
    }
    List<byte[]> keys = new ArrayList<>();
    for (JsonElement key : element.getAsJsonArray()) {
      JsonObject holder = new JsonObject();
      holder.add(member, key);
      keys.add(required(StateFormat.optBase64(holder, member)));
    }
    return keys;
  }

  /** Empty for a file written before keys were replaced. */
  private static List<IdentityState.RetiredKey> retired(JsonObject json) throws IOException {
    JsonElement element = json.get("retiredKemKeys");
    List<IdentityState.RetiredKey> retired = new ArrayList<>();
    if (element == null) {
      return retired;
    }
    for (JsonElement item : element.getAsJsonArray()) {
      JsonObject entry = item.getAsJsonObject();
      long keepUntil = StateFormat.optLong(entry, "keepUntil", -1);
      if (keepUntil < 0) {
        throw new IOException("missing value");
      }
      retired.add(
          new IdentityState.RetiredKey(required(StateFormat.optBase64(entry, "key")), keepUntil));
    }
    return retired;
  }

  private static byte[] required(byte[] value) throws IOException {
    if (value == null) {
      throw new IOException("missing value");
    }
    return value;
  }
}
