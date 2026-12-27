package im.redpanda.core;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.crypto.identity.BundleCacheSnapshot;
import im.redpanda.crypto.identity.BundleCacheStore;
import im.redpanda.crypto.identity.StoreException;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;

/**
 * The verified bundles of other nodes as {@code keyBundleCache<port>.json}. A cache: what cannot be
 * read is dropped and fetched again.
 */
@Slf4j
public final class KeyBundleCacheFile implements BundleCacheStore {

  static final String FORMAT = "redpanda-key-bundle-cache";
  static final int VERSION = 1;

  /** A larger file is not read; a full cache takes less than half of it. */
  static final long MAX_FILE_BYTES = 64L * 1024 * 1024;

  private final File file;

  public KeyBundleCacheFile(File directory, int port) {
    this.file = new File(directory, "keyBundleCache" + port + ".json");
  }

  File file() {
    return file;
  }

  @Override
  public BundleCacheSnapshot load() {
    List<BundleCacheSnapshot.Entry> entries = new ArrayList<>();
    if (!file.exists()) {
      return new BundleCacheSnapshot(entries);
    }
    try {
      long size = Files.size(file.toPath());
      if (size > MAX_FILE_BYTES) {
        log.warn("{} has {} bytes, too many; starting with an empty bundle cache", file, size);
        return new BundleCacheSnapshot(entries);
      }
      JsonObject json = StateFormat.parse(Files.readAllBytes(file.toPath()), FORMAT, VERSION);
      int skipped = 0;
      for (JsonElement element : json.getAsJsonArray("entries")) {
        try {
          entries.add(entry(element.getAsJsonObject()));
        } catch (IOException | RuntimeException e) {
          skipped++;
        }
      }
      if (skipped > 0) {
        log.warn("skipped {} unreadable entries of {}", skipped, file);
      }
    } catch (IOException | RuntimeException e) {
      log.warn("could not read {} ({}), starting with an empty bundle cache", file, e.toString());
    }
    return new BundleCacheSnapshot(entries);
  }

  private static BundleCacheSnapshot.Entry entry(JsonObject json) throws IOException {
    return new BundleCacheSnapshot.Entry(
        StateFormat.optBase64(json, "fingerprint"),
        StateFormat.optLong(json, "seq", -1),
        StateFormat.optBase64(json, "bundleHash"),
        StateFormat.optLong(json, "keepUntil", -1),
        StateFormat.optBase64(json, "signedBundle"));
  }

  @Override
  public void save(BundleCacheSnapshot snapshot) throws StoreException {
    JsonObject json = StateFormat.document(FORMAT, VERSION);
    JsonArray entries = new JsonArray();
    for (BundleCacheSnapshot.Entry entry : snapshot.entries()) {
      JsonObject object = new JsonObject();
      object.addProperty("fingerprint", StateFormat.base64(entry.fingerprint()));
      object.addProperty("seq", entry.seq());
      object.addProperty("bundleHash", StateFormat.base64(entry.bundleHash()));
      object.addProperty("keepUntil", entry.keepUntil());
      object.addProperty("signedBundle", StateFormat.base64(entry.signedBundle()));
      entries.add(object);
    }
    json.add("entries", entries);
    try {
      Files.createDirectories(Objects.requireNonNull(file.toPath().toAbsolutePath().getParent()));
      StateFormat.writeOwnerOnly(file, new Gson().toJson(json).getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new StoreException("cannot write " + file, e);
    }
  }
}
