package im.redpanda.routing;

import im.redpanda.core.ServerContext;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import lombok.extern.slf4j.Slf4j;

/**
 * What a node with protocol 24 drops for want of a way or of room on it, counted since start. The
 * counts are kept per node in its {@link RoutingState}; they are in the console status and, with
 * the next drop after the interval, in one log line.
 */
@Slf4j
public enum RoutingDrops {
  FORWARD_NO_ROUTE("deposit without next hop"),
  FORWARD_HOP_LIMIT("deposit at hop limit"),
  ONION_NO_ROUTE("onion without next hop"),
  FORWARD_NOT_QUEUED("deposit not queued"),
  ONION_NOT_QUEUED("onion not queued"),
  FORWARD_HOST_UNKNOWN("deposit host not found");

  private static final long LOG_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(10);

  private final String label;

  RoutingDrops(String label) {
    this.label = label;
  }

  /** Counts one drop; protocol 23 is not counted. */
  void record(ServerContext serverContext) {
    if (!serverContext.isProtocol24()) {
      return;
    }
    RoutingState state = serverContext.getRoutingState();
    state.getDrops().incrementAndGet(ordinal());
    AtomicLong nextLogNanos = state.getNextDropLogNanos();
    long now = System.nanoTime();
    long next = nextLogNanos.get();
    if (now - next >= 0 && nextLogNanos.compareAndSet(next, now + LOG_INTERVAL_NANOS)) {
      log.info("dropped since start: {}", summary(serverContext));
    }
  }

  public long count(ServerContext serverContext) {
    return serverContext.getRoutingState().getDrops().get(ordinal());
  }

  public static String summary(ServerContext serverContext) {
    return Stream.of(values())
        .map(drop -> drop.label + " " + drop.count(serverContext))
        .collect(Collectors.joining(", "));
  }
}
