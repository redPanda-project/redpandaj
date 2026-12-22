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
 * The newest applied crypto policy as {@code cryptoPolicy<port>.json}. The member {@code
 * signedPolicy} is read whatever {@code version} the file states, so every later version has to
 * keep it with this meaning, as a Base64 string at the top level of a file no larger than twice
 * {@link PolicyStore#MAX_STORED_BYTES}: going back to an older build must not forget what a newer
 * one stored, and the signatures of the root decide, not the header.
 *
 * <p>The file belongs to the port, not to the root: a build with another root that saves a policy
 * of its own replaces what the former root had signed, and that epoch is then forgotten.
 *
 * <p>A file that holds no readable policy is handed over as no bytes and left as it is until a
 * newer policy is saved. A file that cannot be read at all, or anything but a regular file in its
 * place, is an error: what is stored is then unknown.
 */
@Slf4j
public final class PolicyFile implements PolicyStore {

  static final String FORMAT = "redpanda-crypto-policy";
  static final int VERSION = 1;

  /** Room for a policy of {@link PolicyStore#MAX_STORED_BYTES} as Base64 in JSON. */
  private static final long MAX_FILE_BYTES = 2L * MAX_STORED_BYTES;

  private final File file;

  private static final byte[] NO_POLICY = {};

  // guarded by this: one warning per cause until that cause is gone
  private boolean readFailureLogged;
  private boolean contentLogged;
  private boolean writeFailureLogged;

  public PolicyFile(File directory, int port) {
    this.file = new File(directory, "cryptoPolicy" + port + ".json");
  }

  File file() {
    return file;
  }

  @Override
  public synchronized Optional<byte[]> load() throws PolicyStoreException {
    try {
      Optional<byte[]> loaded = read();
      readFailureLogged = false;
      return loaded;
    } catch (PolicyStoreException e) {
      if (!readFailureLogged) {
        readFailureLogged = true;
        warn(e);
      }
      throw e;
    }
  }

  private Optional<byte[]> read() throws PolicyStoreException {
    // notExists, not !exists: a file that cannot even be looked at is not an absent one
    if (Files.notExists(file.toPath(), LinkOption.NOFOLLOW_LINKS)) {
      contentLogged = false;
      return Optional.empty();
    }
    if (Files.isSymbolicLink(file.toPath())) {
      throw new PolicyStoreException(file + " is a symbolic link; it is kept and not followed");
    }
    // reading a pipe would never return
    if (!Files.isRegularFile(file.toPath(), LinkOption.NOFOLLOW_LINKS)) {
      throw new PolicyStoreException(file + " is not a regular file; it is kept");
    }
    byte[] content;
    try {
      if (Files.size(file.toPath()) > MAX_FILE_BYTES) {
        return noPolicy("too large");
      }
      content = Files.readAllBytes(file.toPath());
    } catch (IOException e) {
      throw new PolicyStoreException("cannot read " + file, e);
    }
    try {
      byte[] signedPolicy =
          StateFormat.optBase64(StateFormat.parseAnyVersion(content, FORMAT), "signedPolicy");
      if (signedPolicy == null) {
        throw new IOException("missing member 'signedPolicy'");
      }
      contentLogged = false;
      return Optional.of(signedPolicy);
    } catch (IOException | RuntimeException e) {
      return noPolicy(e.getClass().getSimpleName());
    }
  }

  private Optional<byte[]> noPolicy(String reason) {
    if (!contentLogged) {
      contentLogged = true;
      log.warn("{} holds no readable policy ({}); the file is kept", file, reason);
    }
    return Optional.of(NO_POLICY.clone());
  }

  @Override
  public synchronized void save(byte[] signedPolicy) throws PolicyStoreException {
    try {
      write(signedPolicy);
      writeFailureLogged = false;
    } catch (PolicyStoreException e) {
      if (!writeFailureLogged) {
        writeFailureLogged = true;
        warn(e);
      }
      throw e;
    }
  }

  private static void warn(PolicyStoreException failure) {
    Throwable cause = failure.getCause();
    log.warn(
        "crypto policy store: {}{}", failure.getMessage(), cause == null ? "" : " (" + cause + ")");
  }

  private void write(byte[] signedPolicy) throws PolicyStoreException {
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
