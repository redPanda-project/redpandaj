package im.redpanda.core;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.util.Objects;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * The newest applied crypto policy as {@code cryptoPolicy<port>.json}. A file whose content cannot
 * be understood counts as nothing stored and is left as it is until a newer policy is saved. A file
 * that cannot be read at all, or a symbolic link in its place, is an error: what is stored is then
 * unknown.
 */
@Slf4j
public final class PolicyFile implements PolicyStore {

  static final String FORMAT = "redpanda-crypto-policy";
  static final int VERSION = 1;

  private final File file;

  public PolicyFile(File directory, int port) {
    this.file = new File(directory, "cryptoPolicy" + port + ".json");
  }

  File file() {
    return file;
  }

  @Override
  public Optional<byte[]> load() throws PolicyStoreException {
    // notExists, not !exists: a file that cannot even be looked at is not an absent one
    if (Files.notExists(file.toPath(), LinkOption.NOFOLLOW_LINKS)) {
      return Optional.empty();
    }
    if (Files.isSymbolicLink(file.toPath())) {
      throw new PolicyStoreException(file + " is a symbolic link; it is kept and not followed");
    }
    byte[] content;
    try {
      content = Files.readAllBytes(file.toPath());
    } catch (IOException e) {
      throw new PolicyStoreException("cannot read " + file, e);
    }
    try {
      JsonObject json = StateFormat.parse(content, FORMAT, VERSION);
      byte[] signedPolicy = StateFormat.optBase64(json, "signedPolicy");
      if (signedPolicy == null) {
        throw new IOException("missing member 'signedPolicy'");
      }
      return Optional.of(signedPolicy);
    } catch (IOException | RuntimeException e) {
      log.warn(
          "cannot understand {} ({}), ignoring it; the file is kept",
          file,
          e.getClass().getSimpleName());
      return Optional.empty();
    }
  }

  @Override
  public void save(byte[] signedPolicy) throws PolicyStoreException {
    JsonObject json = StateFormat.document(FORMAT, VERSION);
    json.addProperty("signedPolicy", StateFormat.base64(signedPolicy));
    try {
      Files.createDirectories(Objects.requireNonNull(file.toPath().toAbsolutePath().getParent()));
      StateFormat.writeOwnerOnly(file, new Gson().toJson(json).getBytes(StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new PolicyStoreException("cannot write " + file, e);
    }
  }
}
