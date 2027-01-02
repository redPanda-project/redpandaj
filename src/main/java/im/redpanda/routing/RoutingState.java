package im.redpanda.routing;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.Setter;

/** What routing of one node limits and counts; each {@code ServerContext} has its own. */
@Getter
public final class RoutingState {

  /**
   * Rate limit for inbound channel-rendezvous record stores (T43). Stores arrive garlic-wrapped
   * with no attributable source, so a single cap per node bounds the DHT-write amplification a
   * flood can trigger on it.
   */
  private final RecordStoreRateLimiter recordStoreRateLimiter = newBucket();

  /**
   * Own bucket for inbound channel-rendezvous record lookups (T46). A lookup triggers a Kademlia
   * search plus a reverse-garlic answer, so an unbounded flood of lookups is its own DHT-query
   * amplification vector, independent of the store path above — hence a separate bucket. Settable
   * for tests.
   */
  @Setter(AccessLevel.PACKAGE)
  private volatile RecordStoreRateLimiter recordLookupRateLimiter = newBucket();

  /**
   * Rate limit for hop-carrying reverse-garlic emission (L1, bug hunt 2026-07-26), used by {@link
   * ReverseGarlic} and {@link ReverseGarlicV24}.
   *
   * <p>The return-path hop descriptors are chosen entirely by the sender and never validated
   * against the relays' real keys, so a deposit with a crafted return path makes the node emit an
   * onion packet at an address of the attacker's choosing — bounded reflection. Amplification is
   * already low (at most {@link im.redpanda.mailbox.ReturnPath#MAX_HOPS} hops, one ack-sized packet
   * per deposit, fire-and-forget), but nothing capped the *rate* of attacker-driven emission. One
   * bucket per node bounds it: an unattributable garlic-wrapped path gets a node-wide cap, not a
   * per-source one.
   *
   * <p>Only the hop-carrying path is limited. With {@code hop_count = 0} this node is the final
   * station itself — a local mailbox deposit or a normal MS02b forward toward the ack OH host, no
   * sender-chosen destination and therefore no reflection — so the common direct-deposit R-ACK is
   * never dropped by this. Settable for tests.
   */
  @Setter(AccessLevel.PACKAGE)
  private volatile RecordStoreRateLimiter reflectionRateLimiter = newBucket();

  /**
   * Timestamp of the last size-mismatch WARN. {@link Long#MIN_VALUE} = never warned yet (kept as an
   * explicit sentinel so the interval subtraction cannot overflow).
   */
  private final AtomicLong lastSizeMismatchWarnMs = new AtomicLong(Long.MIN_VALUE);

  /** Number of currently parked deposits of {@link OhForwarder}. */
  private final AtomicInteger pendingRetries = new AtomicInteger();

  /** Path tests of {@link PeerPerformanceTestGarlicMessageJob} that came back, and that did not. */
  private final AtomicInteger countSuccess = new AtomicInteger();

  private final AtomicInteger countFailed = new AtomicInteger();

  /** One count per {@link RoutingDrops}, by ordinal. */
  private final AtomicLongArray drops = new AtomicLongArray(RoutingDrops.values().length);

  private final AtomicLong nextDropLogNanos = new AtomicLong(System.nanoTime());

  private static RecordStoreRateLimiter newBucket() {
    return new RecordStoreRateLimiter(
        RecordStoreRateLimiter.DEFAULT_CAPACITY,
        RecordStoreRateLimiter.DEFAULT_REFILL_INTERVAL_MS,
        System.currentTimeMillis());
  }
}
