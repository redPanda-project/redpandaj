package im.redpanda.crypto.provider.bc;

import java.security.SecureRandom;

/** The one source of randomness of the adapters ({@link SecureRandom} is thread-safe). */
final class BcSecureRandom {

  static final SecureRandom INSTANCE = new SecureRandom();

  private BcSecureRandom() {}
}
