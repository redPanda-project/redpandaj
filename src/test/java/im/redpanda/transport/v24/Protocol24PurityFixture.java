package im.redpanda.transport.v24;

import im.redpanda.core.Command;
import java.net.Socket;
import java.security.SecureRandom;
import java.util.stream.Stream;

/**
 * What the protocol package must not do, one method each, for the negative test of the architecture
 * rule. Never called.
 */
public final class Protocol24PurityFixture {

  Socket socket() {
    return new Socket();
  }

  void thread() {
    new Thread().start();
  }

  long clock() {
    return System.nanoTime();
  }

  byte[] randomness() {
    byte[] bytes = new byte[32];
    new SecureRandom().nextBytes(bytes);
    return bytes;
  }

  /** A member that is not allowed of a class that is. */
  double mathRandom() {
    return Math.random();
  }

  /** A member that is not allowed of a class that is. */
  Stream<String> parallel(Stream<String> stream) {
    return stream.parallel();
  }

  Class<?> core() {
    return Command.class;
  }
}
