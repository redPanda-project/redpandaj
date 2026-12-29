package im.redpanda.mailbox;

/**
 * Every limit {@link OutboundService} puts on mailbox requests, in one place (T211).
 *
 * <p>Two scopes are used. A <em>connection</em> is one {@link im.redpanda.transport.Peer} object
 * (one connected peer identity): fetch, ack and subscribe are limited per connection, so a
 * connection can only use up its own budget, never that of another client behind the same address.
 * A <em>source</em> is the remote address of the connection a request arrived on, grouped the way
 * {@link im.redpanda.ops.SourceRateLimiter} groups it (IPv4 /32, IPv6 /64): register and the share
 * of the mailbox cap are limited per source, because a register carries its own key and cannot be
 * checked against anything the node already stores. Several clients share one source when they sit
 * behind one address: in the lab every client connects from 127.0.0.1, and a carrier NAT puts many
 * phones behind one public IPv4 address. The per-source numbers below are therefore sized for
 * <em>several</em> clients, not one; the measured demand they are compared with is quoted next to
 * each value.
 *
 * <p>The per-connection limits also bound what one source can send in total: the number of
 * connections a source can open is bounded by the inbound handshake limit per source (burst 64, 2
 * per second, plus a per-/48 aggregate for IPv6, see {@code ConnectionHandler}) and by the global
 * inbound connection budget ({@code Settings.MAX_INBOUND_CONNECTIONS}), so the request volume per
 * source stays bounded transitively.
 *
 * <p>Every limit answers an exceeded request with {@code Status.RATE_LIMIT} in the response of that
 * request type and keeps the connection open. For fetch, ack, subscribe and the re-register of a
 * mailbox the node lost, the light client treats {@code RATE_LIMIT} as "try again later" and
 * retries on its normal poll cadence (5 s while active, 30 s when idle), so a refusal never turns
 * into a tight retry loop. A refused register of a <em>new</em> mailbox is not retried at all: the
 * app falls back instead (see {@link #MAX_MAILBOXES}).
 */
final class MailboxLimits {

  private MailboxLimits() {}

  // --- register (command 150) ---

  /**
   * Registers one connection may send within {@link #REGISTER_WINDOW_MS} (MS02b, sliding window per
   * connection, checked before the per-source bucket). The number is unchanged by T211; since T211
   * a register refused by the per-source bucket does not take a place in the window.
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
   * minute) indefinitely. A re-register of a lost mailbox refused here is retried on the poll
   * cadence and gets through within a few ticks; a refused new mailbox is not retried (the app
   * falls back, see {@link #MAX_MAILBOXES}).
   */
  static final double REGISTER_PER_SOURCE_REFILL_PER_MINUTE = 20;

  /**
   * Upper bound on the number of mailboxes (handles) this node hosts. Only a register that would
   * create a <em>new</em> handle is refused once the bound is reached (answer {@code RATE_LIMIT});
   * renewing a handle the node already holds is always allowed. Expired handles count until the
   * cleanup job removes them (every 10 minutes); they are not removed on the register path, because
   * finding them means walking the whole persisted handle map under the store lock.
   *
   * <p>For a light client the two paths that create a handle react differently to a refusal. A new
   * mailbox ({@code registerOutboundHandle}) fails with a {@code RateLimitException}; the app does
   * not retry it but falls back (it shares a v1 QR code instead of a mailbox), and failover and
   * redundancy only try again in their next cycle. A mailbox this node lost (a fetch or subscribe
   * answered {@code NOT_FOUND}) is registered again through a renewal with the same oh_id, and only
   * that re-register is retried on the next poll tick, so those retries are paced by the poll
   * cadence (5 s while active, 30 s when idle) and by the register limits above, never a tight
   * loop.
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

  /**
   * Share of {@link #MAX_MAILBOXES} one source may hold: a register that would create a new handle
   * is refused with {@code RATE_LIMIT} while the handles attributed to that source (IPv4 /32, IPv6
   * /64, see {@link im.redpanda.ops.SourceRateLimiter#sourceOf}) number this many. A handle is
   * attributed to the source that created it. Renewing an existing handle is never refused, and the
   * share of a source shrinks again when one of its handles is revoked, expires or its creation is
   * rolled back. Within one run of the node a single source can therefore hold at most this share
   * of new mailboxes; because the attribution is kept in memory only (see below), the share bounds
   * a source per run, not across restarts.
   *
   * <p>Why 5 000: the lab creates 6 mailboxes per run, a device holds about 3 per 1:1 channel and 1
   * per group, so a heavy device holds a few dozen; 5 000 is room for several hundred devices
   * behind one carrier NAT address.
   *
   * <p>The attribution is kept in memory only ({@link OutboundHandleStore}): it is not part of the
   * persisted handle record, so the stored format is unchanged, and it is empty after a restart. To
   * keep a restart from handing every source a fresh share, a renewal of a handle that has no
   * attribution attributes it to the renewing source, also when that fills or overfills the share
   * of that source; the renewal itself is still never refused. A handle that is kept alive is
   * renewed within its TTL, so within one TTL after a restart the share of a source again counts
   * every handle it keeps alive, and from then on it is refused new handles once that count reaches
   * this value. Until a handle is renewed it counts against {@link #MAX_MAILBOXES} only.
   */
  static final int MAX_MAILBOXES_PER_SOURCE = 5_000;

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
   * Fetches of one connection that may wait for the file at the same time; more are answered
   * RATE_LIMIT. The demand measured per connection is at most 6 fetches within 1 s.
   */
  static final int MAX_OPEN_FETCHES = 32;

  /**
   * Fetches of the whole node whose answer is held in memory: those waiting for the file, and those
   * queued behind one of them. More are answered RATE_LIMIT.
   *
   * <p>One such fetch holds at most the items read (128 KiB and one item of 64 KiB) and its
   * response (128 KiB), 320 KiB; 96 of them are 30 MiB.
   */
  static final int MAX_HELD_FETCHES = 96;

  /** As {@link #MAX_HELD_FETCHES}, for the fetches of one mailbox. */
  static final int MAX_HELD_FETCHES_PER_MAILBOX = 32;

  /**
   * Fetches one connection may send at once. Checked before the store lookup and the signature
   * check, so unauthenticated fetches count too, but only against the connection that sent them.
   *
   * <p>Demand measured in the lab per connection: at most 6 fetches within 1 s, 18 within 10 s, 31
   * within 60 s. 100 is more than five times the 10-second peak.
   */
  static final int FETCH_PER_CONNECTION_BURST = 100;

  /**
   * Fetches per second a connection gets back, see {@link #FETCH_PER_CONNECTION_BURST}. The
   * measured sustained rate is about one fetch every 2 s per connection (31 per minute), so 20 per
   * second is about 40 times that; a client that fetches each of a few dozen mailboxes on every 5 s
   * poll tick stays well inside it.
   */
  static final double FETCH_PER_CONNECTION_REFILL_PER_SECOND = 20;

  // --- ack (command 156) ---

  /**
   * Acks one connection may send at once. A client acks after a fetch that returned items; measured
   * in the lab per connection: at most 6 within 1 s, 16 within 10 s.
   */
  static final int ACK_PER_CONNECTION_BURST = 100;

  /**
   * Acks per second a connection gets back; at most one ack follows each fetch, so as for fetch.
   */
  static final double ACK_PER_CONNECTION_REFILL_PER_SECOND = 20;

  // --- subscribe (command 159) ---

  /**
   * Subscribes one connection may send at once. A client sends one subscribe per mailbox it holds
   * on this node each time it (re)connects, and a heavy user holds a few dozen mailboxes, so 100
   * covers a reconnect with all of them.
   */
  static final int SUBSCRIBE_PER_CONNECTION_BURST = 100;

  /**
   * Subscribes per second a connection gets back. Subscribes only follow a (re)connect, so 5 per
   * second refills a full burst within 20 s.
   */
  static final double SUBSCRIBE_PER_CONNECTION_REFILL_PER_SECOND = 5;

  // --- bookkeeping ---

  /**
   * Sources the per-source register limiter keeps a bucket for (the same bound as the inbound
   * handshake limit). Bounds the memory of the limiter; see {@link
   * im.redpanda.ops.SourceRateLimiter} for which bucket is dropped when the table is full.
   */
  static final int MAX_TRACKED_SOURCES = 4096;

  /**
   * At most one log line per limit kind within this interval: the first refusal is logged right
   * away, later ones are counted and reported with the next refusal after the interval.
   */
  static final long LIMIT_HIT_LOG_INTERVAL_MS = 60_000;
}
