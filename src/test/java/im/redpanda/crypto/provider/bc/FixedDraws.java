package im.redpanda.crypto.provider.bc;

import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * A {@link SecureRandom} for known-answer tests: hands out the given byte strings, one per {@code
 * nextBytes} call, and fails a draw of another size, so the test also proves how the adapter draws.
 */
final class FixedDraws extends SecureRandom {

  private static final long serialVersionUID = 1L;

  private final transient Deque<byte[]> draws = new ArrayDeque<>();

  FixedDraws(byte[]... draws) {
    for (byte[] draw : draws) {
      this.draws.add(draw.clone());
    }
  }

  @Override
  public synchronized void nextBytes(byte[] bytes) {
    byte[] next = draws.poll();
    if (next == null || next.length != bytes.length) {
      throw new AssertionError(
          "unexpected draw of "
              + bytes.length
              + " bytes, expected "
              + (next == null ? "none" : next.length));
    }
    System.arraycopy(next, 0, bytes, 0, next.length);
  }

  synchronized boolean exhausted() {
    return draws.isEmpty();
  }
}
