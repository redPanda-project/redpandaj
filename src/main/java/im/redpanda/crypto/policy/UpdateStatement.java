package im.redpanda.crypto.policy;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;

/**
 * What a root signs for a software update: which artifact, under which root profile, its timestamp
 * and the digest of its file. Immutable.
 */
public final class UpdateStatement {

  public static final int DIGEST_LENGTH = 64;

  /** The largest update file that is signed, sent or taken. */
  public static final int MAX_FILE_BYTES = 39 * 1024 * 1024;

  /** What an update replaces. */
  public enum Artifact {
    NODE_JAR(1),
    APK(2);

    private final int code;

    Artifact(int code) {
      this.code = code;
    }

    /** The byte that names it on the wire and in the signed message. */
    public int code() {
      return code;
    }

    /** Empty for a byte that names no artifact. */
    public static Optional<Artifact> of(int code) {
      for (Artifact artifact : values()) {
        if (artifact.code == code) {
          return Optional.of(artifact);
        }
      }
      return Optional.empty();
    }
  }

  private final Artifact artifact;
  private final int rootProfile;
  private final long timestamp;
  private final byte[] digest;

  /**
   * @throws IllegalArgumentException if a file of this length is no update: empty, or above {@link
   *     #MAX_FILE_BYTES}
   */
  public static void checkFileLength(long length) {
    if (length <= 0 || length > MAX_FILE_BYTES) {
      throw new IllegalArgumentException(
          "update file of " + length + " bytes, it has to be 1 to " + MAX_FILE_BYTES + " bytes");
    }
  }

  /**
   * @param rootProfile 1..0xFFFF
   * @param timestamp Unix milliseconds, an unsigned 64-bit value in the message
   * @param digest {@link #DIGEST_LENGTH} bytes, see {@link UpdateVerifier#digest}
   * @throws IllegalArgumentException if the profile id or the digest length is out of range
   */
  public UpdateStatement(Artifact artifact, int rootProfile, long timestamp, byte[] digest) {
    this.artifact = Objects.requireNonNull(artifact, "artifact");
    if (rootProfile <= 0 || rootProfile > 0xFFFF) {
      throw new IllegalArgumentException("root profile id out of range: " + rootProfile);
    }
    if (digest.length != DIGEST_LENGTH) {
      throw new IllegalArgumentException("not an update digest: " + digest.length + " bytes");
    }
    this.rootProfile = rootProfile;
    this.timestamp = timestamp;
    this.digest = digest.clone();
  }

  public Artifact artifact() {
    return artifact;
  }

  public int rootProfile() {
    return rootProfile;
  }

  public long timestamp() {
    return timestamp;
  }

  /** A copy. */
  public byte[] digest() {
    return digest.clone();
  }

  /**
   * {@code u8(artifact) ‖ u16(rootProfile) ‖ u64(timestamp) ‖ digest}, big-endian: the message
   * signed for {@link im.redpanda.crypto.suite.RootPurpose#UPDATE}, which adds the prefix.
   */
  public byte[] message() {
    return ByteBuffer.allocate(Byte.BYTES + Short.BYTES + Long.BYTES + DIGEST_LENGTH)
        .put((byte) artifact.code)
        .putShort((short) rootProfile)
        .putLong(timestamp)
        .put(digest)
        .array();
  }

  @Override
  public String toString() {
    return "UpdateStatement[" + artifact + ", profile " + rootProfile + ", " + timestamp + "]";
  }
}
