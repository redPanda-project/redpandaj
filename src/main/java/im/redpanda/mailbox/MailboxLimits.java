package im.redpanda.mailbox;

/**
 * Every limit {@link OutboundService} puts on mailbox requests, in one place (T211).
 *
 * <p>A <em>source</em> is the remote address of the connection a request arrived on, grouped the
 * way {@link im.redpanda.ops.SourceRateLimiter} groups it (IPv4 /32, IPv6 /64). Several clients
 * share one source when they sit behind one address: in the lab every client connects from
 * 127.0.0.1, and a carrier NAT puts many phones behind one public IPv4 address. The per-source
 * numbers below are therefore sized for <em>several</em> clients, not one; the measured demand they
 * are compared with is quoted next to each value.
 *
 * <p>Every limit answers an exceeded request with {@code Status.RATE_LIMIT} in the response of that
 * request type and keeps the connection open. The light client treats {@code RATE_LIMIT} as "try
 * again later" and retries on its normal poll cadence (5 s while active, 30 s when idle), so a
 * refusal never turns into a tight retry loop.
 */
final class MailboxLimits {

  private MailboxLimits() {}

  // --- register (command 150) ---

  /**
   * Registers one connection may send within {@link #REGISTER_WINDOW_MS} (MS02b, sliding window per
   * connection, checked before the per-source bucket). Unchanged by T211.
   */
  static final int REGISTER_LIMIT_PER_WINDOW = 5;

  /** Length of the per-connection register window, see {@link #REGISTER_LIMIT_PER_WINDOW}. */
  static final long REGISTER_WINDOW_MS = 60_000;

  /**
   * Registers one source may send at once, in addition to the per-connection window. Unlike the
   * per-connection window this budget survives a reconnect, because it is keyed by address.
   *
   * <p>Every register counts, a renewal of a mailbox this node already hosts included: the bucket
   * is checked before the signature, and at that point a renewal cannot be told apart from a
   * request that only names an existing oh_id.
   *
   * <p>Demand: a device holds about 3 mailboxes per 1:1 channel and 1 per group. When a node loses
   * its mailboxes, the device re-registers all of them there at once, and every fetch answered
   * {@code NOT_FOUND} triggers one more register on the next poll tick. One connection is held to 5
   * per minute by the per-connection window anyway, so 30 lets six connections behind one address
   * spend their full per-connection window at once. In the lab 2 to 5 clients register 3 mailboxes
   * each from 127.0.0.1 (6 to 15 registers).
   */
  static final int REGISTER_PER_SOURCE_BURST = 30;

  /**
   * Registers per minute a source gets back, see {@link #REGISTER_PER_SOURCE_BURST}. 20 per minute
   * lets four connections behind one address register at their per-connection maximum (5 per
   * minute) indefinitely; a client refused here retries on its poll cadence and gets through within
   * a few ticks.
   */
  static final double REGISTER_PER_SOURCE_REFILL_PER_MINUTE = 20;

  /**
   * Upper bound on the number of mailboxes (handles) this node hosts. Only a register that would
   * create a <em>new</em> handle is refused once the bound is reached (answer {@code RATE_LIMIT},
   * so the light client gives up on this node and falls back instead of looping via {@code
   * NOT_FOUND}); renewing a handle the node already holds is always allowed. Expired handles count
   * until the cleanup job removes them (every 10 minutes).
   *
   * <p>Why 100 000: the lab runs 6 mailboxes, a device holds about 3 per 1:1 channel, so this is
   * room for tens of thousands of devices. It bounds the storage a node can be made to hold: every
   * mailbox is capped at {@link OutboundMailboxStore#MAX_MAILBOX_BYTES} (4 MiB) and {@link
   * OutboundMailboxStore#MAX_ITEMS_PER_MAILBOX} (500 items), so the honest worst case is 100 000 x
   * 4 MiB = about 391 GiB of mailbox items plus some tens of MB of handle records. That figure is a
   * bound, not an expectation: the real footprint is the sum of what is actually deposited into
   * existing mailboxes, each one capped at its quota, and items are deleted when the owner acks
   * them or the handle expires.
   */
  static final int MAX_MAILBOXES = 100_000;

  // --- fetch (command 152) ---

  /**
   * Server-side maximum for {@code FetchRequest.limit}. A larger requested limit is clamped to this
   * value after the signature check (the signature covers the client's original limit, the signed
   * byte layout is unchanged); a limit of 0 or below is passed through unchanged and yields no
   * items.
   *
   * <p>Why 250: the light client asks for 50 items per fetch (fixed in {@code
   * RedPandaLightClient.fetchMessages}), so 250 is five times its request and never affects it. It
   * is half of {@link OutboundMailboxStore#MAX_ITEMS_PER_MAILBOX} (500), so a full mailbox is still
   * delivered in two fetches by a client that follows {@code next_cursor}; {@code next_cursor} is
   * the last returned item, so a clamped fetch continues seamlessly on the next request.
   */
  static final int MAX_FETCH_LIMIT = 250;

  /**
   * Fetches one source may send at once. Demand measured in the lab with 2 clients on 127.0.0.1: at
   * most 12 fetches within 1 s, 36 within 10 s, 61 within 60 s. 200 leaves room for many more
   * clients behind one address.
   */
  static final int FETCH_PER_SOURCE_BURST = 200;

  /**
   * Fetches per second a source gets back. The measured lab rate is about 1 per second per source
   * (61 per minute), so 50 per second is about 50 times that.
   */
  static final double FETCH_PER_SOURCE_REFILL_PER_SECOND = 50;

  // --- ack (command 156) ---

  /**
   * Acks one source may send at once. A client acks after a fetch that returned items; measured in
   * the lab: at most 11 within 1 s per source.
   */
  static final int ACK_PER_SOURCE_BURST = 200;

  /** Acks per second a source gets back; at most one ack follows each fetch, so as for fetch. */
  static final double ACK_PER_SOURCE_REFILL_PER_SECOND = 50;

  // --- subscribe (command 159) ---

  /**
   * Subscribes one source may send at once. A client sends one subscribe per mailbox each time it
   * (re)connects, so a burst of 100 covers a reconnect of many devices with all their mailboxes.
   */
  static final int SUBSCRIBE_PER_SOURCE_BURST = 100;

  /**
   * Subscribes per second a source gets back. Subscribes only follow a (re)connect, so 5 per second
   * refills a full burst within 20 s.
   */
  static final double SUBSCRIBE_PER_SOURCE_REFILL_PER_SECOND = 5;

  // --- bookkeeping ---

  /**
   * Sources each per-source limiter keeps a bucket for (the same bound as the inbound handshake
   * limit). Bounds the memory of each limiter; see {@link im.redpanda.ops.SourceRateLimiter} for
   * which bucket is dropped when the table is full.
   */
  static final int MAX_TRACKED_SOURCES = 4096;

  /**
   * At most one log line per limit kind within this interval: the first refusal is logged right
   * away, later ones are counted and reported with the next refusal after the interval.
   */
  static final long LIMIT_HIT_LOG_INTERVAL_MS = 60_000;
}
