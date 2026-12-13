package im.redpanda.crypto.provider.bc;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;

/**
 * A {@link SecureRandom} for tests: returns a fixed counter stream and records the size of every
 * draw, so that two code paths can be compared for "same bytes drawn, in the same portions".
 */
final class RecordingRandom extends SecureRandom {

  private static final long serialVersionUID = 1L;

  private final transient List<Integer> draws = new ArrayList<>();
  private int counter;

  @Override
  public synchronized void nextBytes(byte[] bytes) {
    draws.add(bytes.length);
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) (counter++ * 37 + 11);
    }
  }

  /** The sizes of all {@link #nextBytes} calls so far, in order. */
  synchronized List<Integer> draws() {
    return List.copyOf(draws);
  }
}
