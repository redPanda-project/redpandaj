package im.redpanda.routing;

import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.LinkSuite;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 8): a protocol class that fills an AEAD nonce from {@code ThreadLocalRandom} and a private key
 * from {@code new Random(42)}, plus a shuffle and {@code Math.random}. Test source only, never run.
 */
public final class RoutingWeakNonceFixture {

  private RoutingWeakNonceFixture() {}

  public static byte[] seal(LinkSuite suite, byte[] key, byte[] plaintext)
      throws GeneralSecurityException {
    byte[] nonce = new byte[suite.aead().nonceLength()];
    ThreadLocalRandom.current().nextBytes(nonce);
    return suite.aead().seal(key, nonce, new byte[0], plaintext);
  }

  public static KeyPair key(LinkSuite suite) throws GeneralSecurityException {
    byte[] secret = new byte[32];
    new Random(42).nextBytes(secret);
    return suite.keyAgreement().keyPairFromPrivate(secret);
  }

  public static double order(List<String> hops) {
    List<String> copy = new ArrayList<>(hops);
    Collections.shuffle(copy);
    return Math.random();
  }
}
