package im.redpanda.identity.crypt;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 6): a top-level class named like a nested class of the digest home {@code Utils} that makes a
 * {@code MessageDigest} (MD5, which ArchUnit cannot read). Test source only, never run.
 */
public final class Utils$DollarFixture {

  private Utils$DollarFixture() {}

  public static MessageDigest md5() throws NoSuchAlgorithmException {
    return MessageDigest.getInstance("MD5");
  }
}
