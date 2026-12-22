package im.redpanda.routing;

import im.redpanda.identity.crypt.SecureRandoms;
import java.util.Collections;
import java.util.List;

/**
 * In-place Fisher–Yates shuffle whose indices come from {@link SecureRandoms}, for orders that pick
 * a route, peer or entry point. {@link Collections#shuffle(List)} draws from a hidden,
 * non-cryptographic {@link java.util.Random} instead.
 */
final class SecureShuffle {

  private SecureShuffle() {}

  /** Shuffles {@code list} in place with indices from {@link SecureRandoms#nextInt(int)}. */
  static void shuffle(List<?> list) {
    for (int i = list.size() - 1; i > 0; i--) {
      Collections.swap(list, i, SecureRandoms.nextInt(i + 1));
    }
  }
}
