package im.redpanda.updater;

import java.time.Duration;
import java.util.Optional;

/**
 * The time limits of one transfer of a file, the same for the node that sends and the one that
 * receives; see {@link UpdateExchangeV24}.
 */
final class TransferPace {

  static final Duration STALL = Duration.ofSeconds(30);
  static final Duration TOTAL = Duration.ofHours(1);
  static final Duration WINDOW = Duration.ofMinutes(1);

  /** 16 KiB/s over {@link #WINDOW}. */
  static final long WINDOW_BYTES = 16 * 1024 * WINDOW.toSeconds();

  private final long startedNanos;
  private long progressNanos;
  private long bytes;
  private long windowNanos;
  private long windowStartBytes;

  TransferPace(long now) {
    startedNanos = now;
    progressNanos = now;
    windowNanos = now;
  }

  /** So many bytes of the file are through. */
  void progress(long now, long total) {
    progressNanos = now;
    bytes = total;
  }

  /**
   * To be asked often: the minimum rate counts only over a minute in which others waited all along.
   *
   * @param stalls whether {@link #STALL} without progress ends the transfer
   * @return why the transfer is over; empty while it may go on
   */
  Optional<String> expired(long now, boolean othersWait, boolean stalls) {
    if (now - startedNanos >= TOTAL.toNanos()) {
      return Optional.of("not done within an hour");
    }
    if (stalls && now - progressNanos >= STALL.toNanos()) {
      return Optional.of("no part for 30 s");
    }
    if (!othersWait || now - windowNanos >= WINDOW.toNanos()) {
      if (othersWait && bytes - windowStartBytes < WINDOW_BYTES) {
        return Optional.of("below the minimum rate");
      }
      windowNanos = now;
      windowStartBytes = bytes;
    }
    return Optional.empty();
  }
}
