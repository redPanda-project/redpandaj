package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.OutboundAuth.AuthResult;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundHandleStore.PutOutcome;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.FlaschenpostPutResponse;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.Notify;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.RevokeOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.outbound.v1.SubscribeResponse;
import im.redpanda.transport.Peer;
import java.lang.ref.WeakReference;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongSupplier;

public class OutboundService {

  private static final org.slf4j.Logger logger =
      org.slf4j.LoggerFactory.getLogger(OutboundService.class);

  /** Result of a deposit attempt (MS02b: callers must distinguish rejection from "not local"). */
  public enum DepositResult {
    /** Stored in a locally registered OH mailbox. */
    DEPOSITED,
    /** The oh_id is not registered here (or expired) — candidate for forwarding. */
    NOT_FOUND,
    /** Mailbox full (item cap or byte quota); deposit rejected, nothing displaced. */
    QUOTA_EXCEEDED,
    /** Item exceeds the per-item size limit. */
    BAD_REQUEST,
    /** Too much is waiting to be written; the sender has to come again. */
    BUSY
  }

  /**
   * Length in bytes of the per-item {@code message_id}: a raw RFC-4122 UUIDv4 ("16 bytes UUID raw",
   * see outbound.proto).
   */
  private static final int MESSAGE_ID_BYTES = 16;

  /** Required length of a non-empty MS05 reverse-garlic session tag. */
  public static final int SESSION_TAG_BYTES = 16;

  private static final byte[] EMPTY_SESSION_TAG = new byte[0];

  private final OutboundStore store;
  private final OutboundHandleStore handleStore;
  private final OutboundMailboxStore mailboxStore;
  private final OutboundAuth auth;

  /** What of a signed request differs between the protocols. */
  private final MailboxRequests requests;

  /** Only mailboxes registered on the running protocol count as registered. */
  private final boolean protocol24;

  private final AnswerOrder answers = new AnswerOrder();

  /**
   * MS02b: invoked with the oh_id after every successful register, so the host node can announce
   * the OH → node mapping to the DHT promptly (wired up in App, no-op by default and in tests).
   */
  private volatile java.util.function.Consumer<OhId> ohRegisteredListener = ohId -> {};

  // Configuration (could be in LocalSettings)
  private static final long MAX_TTL_MS = 7L * 24 * 60 * 60 * 1000; // 7 days
  private static final long MIN_TTL_MS = 10L * 60 * 1000; // 10 minutes

  // Input validation bounds (defense-in-depth against oversized fields)
  private static final int MIN_NONCE_BYTES = 8;
  private static final int MAX_NONCE_BYTES = 64;

  // T211: every request limit (per connection, per source, the mailbox cap and its share per
  // source, the fetch limit clamp) is defined with its rationale in MailboxLimits.

  /**
   * The source a request is counted against when its connection has no remote address (see {@link
   * #sourceAddressOf(Peer)}): all such requests share this one bucket, so lacking an address never
   * means escaping the limit.
   */
  static final InetAddress UNKNOWN_SOURCE = unspecifiedIpv4();

  private final Function<Peer, InetAddress> sourceAddress;

  /** Clock of the register windows and of all rate limiters (monotonic, nanoseconds). */
  private final LongSupplier nanoClock;

  private final SourceRateLimiter registerBySource;

  /**
   * T211: fetch, ack and subscribe are limited per connection, not per source: they are charged
   * before the store lookup and the signature check, and a per-source budget charged there could be
   * used up by any other client behind the same address. Per connection, a client can only use up
   * its own budget; the number of connections per source is bounded by the inbound handshake limit,
   * see {@link MailboxLimits}.
   */
  private final ConnectionRateLimiter fetchByConnection;

  private final ConnectionRateLimiter ackByConnection;
  private final ConnectionRateLimiter subscribeByConnection;

  private final LimitHitLog registerSourceHits;
  private final LimitHitLog mailboxCapHits;
  private final LimitHitLog mailboxShareHits;
  private final LimitHitLog fetchConnectionHits;
  private final LimitHitLog ackConnectionHits;
  private final LimitHitLog subscribeConnectionHits;
  private final LimitHitLog heldFetchHits;

  /** Fetches whose answer is held, per mailbox; guards {@code heldFetchCount} too. */
  private final Map<OhId, Integer> heldFetches = new HashMap<>();

  private int heldFetchCount;

  /**
   * Register timestamps per connection. WeakHashMap so entries vanish with the Peer object after
   * disconnect; all access goes through the synchronized wrapper plus per-deque synchronization.
   */
  private final Map<Peer, Deque<Long>> registerHistory =
      Collections.synchronizedMap(new WeakHashMap<>());

  /**
   * Connection-Notify (T38) subscription registry: oh_id → the peer connection that proved
   * ownership via a signed {@link SubscribeRequest}. A binding holds the owner keys it was proven
   * with and is only served while the stored handle has those keys. The peer is held by a {@link
   * WeakReference} so a disconnected peer's binding vanishes with the {@code Peer} object (same
   * self-cleaning rationale as {@link #registerHistory}) — no persisted subscription state, no
   * dead-peer leak. The deposit side additionally prunes any binding whose peer is gone or no
   * longer connected, so a Notify is never sent to a disconnected client. Re-subscribe is
   * idempotent (overwrites the same key); multiple OHs may map to the same peer, and an oh_id is
   * bound to at most one connection (last-writer-wins — the OH owner controls this via its signing
   * key).
   */
  private final ConcurrentHashMap<OhId, Subscription> subscriptions = new ConcurrentHashMap<>();

  /** A connection bound to a mailbox, with the keys its ownership proof was checked against. */
  private static final class Subscription {
    private final WeakReference<Peer> peer;
    private final byte[] ownerKeys;

    private Subscription(Peer peer, byte[] ownerKeys) {
      this.peer = new WeakReference<>(peer);
      this.ownerKeys = ownerKeys.clone();
    }
  }

  /**
   * The service of protocol 23.
   *
   * @param store T109: the single transactional owner of the handle registry and the mailboxes.
   *     Both facades come from it, so a revoke removes the handle and its mailbox in one commit.
   * @param ownNodeId the id of this node, which the owner signature of a register has to name
   */
  public OutboundService(OutboundStore store, KademliaId ownNodeId) {
    this(store, ownNodeId, System::nanoTime, OutboundService::sourceAddressOf);
  }

  /** The service of a node, for the protocol that node runs. */
  public OutboundService(OutboundStore store, ServerContext serverContext) {
    this(
        store,
        serverContext.isProtocol24() ? null : serverContext.getOwnNodeId(),
        System::nanoTime,
        OutboundService::sourceAddressOf,
        serverContext);
  }

  /**
   * @param nanoClock monotonic clock of the rate limiters and of the limit log throttle
   * @param sourceAddress the remote address a request of a connection is counted against
   */
  OutboundService(
      OutboundStore store,
      KademliaId ownNodeId,
      LongSupplier nanoClock,
      Function<Peer, InetAddress> sourceAddress) {
    this(store, ownNodeId, nanoClock, sourceAddress, null);
  }

  /**
   * @param ownNodeId of this node on protocol 23, unused on protocol 24
   * @param serverContext of the node, or {@code null} for protocol 23
   */
  private OutboundService(
      OutboundStore store,
      KademliaId ownNodeId,
      LongSupplier nanoClock,
      Function<Peer, InetAddress> sourceAddress,
      ServerContext serverContext) {
    this.store = store;
    this.handleStore = store.handles();
    this.mailboxStore = store.mailbox();
    this.auth = new OutboundAuth();
    this.protocol24 = serverContext != null && serverContext.isProtocol24();
    this.requests =
        protocol24
            ? new MailboxRequestsV24(serverContext)
            : new MailboxRequestsV23(auth, ownNodeId);
    this.sourceAddress = sourceAddress;
    this.nanoClock = nanoClock;
    this.registerBySource =
        new SourceRateLimiter(
            MailboxLimits.REGISTER_PER_SOURCE_BURST,
            MailboxLimits.REGISTER_PER_SOURCE_REFILL_PER_MINUTE / 60.0,
            MailboxLimits.MAX_TRACKED_SOURCES,
            nanoClock);
    this.fetchByConnection =
        new ConnectionRateLimiter(
            MailboxLimits.FETCH_PER_CONNECTION_BURST,
            MailboxLimits.FETCH_PER_CONNECTION_REFILL_PER_SECOND,
            nanoClock);
    this.ackByConnection =
        new ConnectionRateLimiter(
            MailboxLimits.ACK_PER_CONNECTION_BURST,
            MailboxLimits.ACK_PER_CONNECTION_REFILL_PER_SECOND,
            nanoClock);
    this.subscribeByConnection =
        new ConnectionRateLimiter(
            MailboxLimits.SUBSCRIBE_PER_CONNECTION_BURST,
            MailboxLimits.SUBSCRIBE_PER_CONNECTION_REFILL_PER_SECOND,
            nanoClock);
    this.registerSourceHits = new LimitHitLog("register per source", nanoClock);
    this.mailboxCapHits = new LimitHitLog("mailbox cap (new mailbox)", nanoClock);
    this.mailboxShareHits = new LimitHitLog("mailbox share per source (new mailbox)", nanoClock);
    this.fetchConnectionHits = new LimitHitLog("fetch per connection", nanoClock);
    this.ackConnectionHits = new LimitHitLog("ack per connection", nanoClock);
    this.subscribeConnectionHits = new LimitHitLog("subscribe per connection", nanoClock);
    this.heldFetchHits = new LimitHitLog("held fetches", nanoClock);
  }

  /**
   * T211: the address requests of {@code peer} are counted against — the remote address of its
   * socket, the same address the inbound handshake limit uses. A connection without one (no socket,
   * or not connected any more) is counted against {@link #UNKNOWN_SOURCE}.
   */
  static InetAddress sourceAddressOf(Peer peer) {
    SocketChannel channel = peer.getSocketChannel();
    if (channel != null) {
      InetAddress remote = channel.socket().getInetAddress();
      if (remote != null) {
        return remote;
      }
    }
    return UNKNOWN_SOURCE;
  }

  private static InetAddress unspecifiedIpv4() {
    try {
      return InetAddress.getByAddress(new byte[4]);
    } catch (UnknownHostException e) {
      throw new IllegalStateException("a 4-byte address is always valid", e);
    }
  }

  public void handleRegister(Peer peer, RegisterOhRequest req) {
    long now = System.currentTimeMillis();

    OhId ohId = OhId.fromByteStringOrNull(req.getOhId());
    byte[] nonce = req.getNonce().toByteArray();
    long timestamp = req.getTimestampMs();
    long requestedExpires = req.getRequestedExpiresAt();

    // Input validation: reject oversized or empty fields (oh_id length rules live in OhId)
    if (ohId == null || outOfRange(nonce.length, MIN_NONCE_BYTES, MAX_NONCE_BYTES)) {
      sendRegisterResponse(peer, Status.BAD_REQUEST, 0);
      return;
    }

    // MS02b: rate-limit registers per connection before the (expensive) signature check; T211:
    // and per source address, which a new connection does not reset. Renewals count too: before
    // the signature check a renewal cannot be told apart from a request naming an oh_id.
    InetAddress source = sourceAddress.apply(peer);
    switch (admitRegister(peer, nanoClock.getAsLong() / 1_000_000L, source)) {
      case CONNECTION_WINDOW_FULL -> {
        sendRegisterResponse(peer, Status.RATE_LIMIT, 0);
        return;
      }
      case SOURCE_LIMITED -> {
        registerSourceHits.record(source);
        sendRegisterResponse(peer, Status.RATE_LIMIT, 0);
        return;
      }
      case ADMITTED -> {
        // go on with the signature check
      }
    }

    long validExpiresAt = clampExpiresAt(now, requestedExpires);
    MailboxRequests.Registration registration = requests.register(ohId, req, now, validExpiresAt);
    Status status = check(registration.check(), timestamp, ohId, nonce);
    if (status != Status.OK) {
      sendRegisterResponse(peer, status, 0);
      return;
    }

    // 2. Logic
    HandleRecord handleRecord = registration.record();

    // T211: a new mailbox only while the node hosts fewer than MAX_MAILBOXES and fewer than
    // MAX_MAILBOXES_PER_SOURCE are attributed to this source; a renewal always (and attributes an
    // unattributed handle to this source, so the share survives a restart).
    CompletableFuture<PutOutcome> put =
        handleStore.putWithinCapLater(
            ohId,
            handleRecord,
            MailboxLimits.MAX_MAILBOXES,
            SourceRateLimiter.sourceOf(source),
            MailboxLimits.MAX_MAILBOXES_PER_SOURCE);
    // whether the handle is stored is certain only once the change is durable
    answerWhenDone(
        answers.open(peer, Command.OUTBOUND_REGISTER_OH_RES),
        put,
        (answer, outcome) -> {
          if (outcome == PutOutcome.REFUSED_BUSY) {
            sendRegisterResponse(answer, Status.RATE_LIMIT, 0);
            return;
          }
          if (outcome == PutOutcome.REFUSED_CAP) {
            mailboxCapHits.record(source);
            sendRegisterResponse(answer, Status.RATE_LIMIT, 0);
            return;
          }
          if (outcome == PutOutcome.REFUSED_SOURCE_SHARE) {
            mailboxShareHits.record(source);
            sendRegisterResponse(answer, Status.RATE_LIMIT, 0);
            return;
          }
          // MS02b: make the fresh handle resolvable via the DHT announce. Best-effort — a failing
          // announce hook must never break the register flow (the handle is already stored).
          try {
            ohRegisteredListener.accept(ohId);
          } catch (RuntimeException e) {
            logger.warn("OH announce hook failed after register", e);
          }

          // 3. Response
          sendRegisterResponse(answer, Status.OK, validExpiresAt);
        });
  }

  /** Sets the MS02b post-register hook (DHT announce trigger). */
  public void setOhRegisteredListener(java.util.function.Consumer<OhId> listener) {
    this.ohRegisteredListener = listener != null ? listener : ohId -> {};
  }

  public void handleFetch(Peer peer, FetchRequest req) {
    long now = System.currentTimeMillis();
    OhId ohId = OhId.fromByteStringOrNull(req.getOhId());
    byte[] nonce = req.getNonce().toByteArray();
    long timestamp = req.getTimestampMs();

    // Input validation
    if (ohId == null || outOfRange(nonce.length, MIN_NONCE_BYTES, MAX_NONCE_BYTES)) {
      sendFetchResponse(peer, Status.BAD_REQUEST, 0, List.of(), false);
      return;
    }

    // T211: per-connection limit before the store lookup and the signature check
    if (!fetchByConnection.tryAcquire(peer)) {
      fetchConnectionHits.record(sourceAddress.apply(peer));
      sendFetchResponse(peer, Status.RATE_LIMIT, 0, List.of(), false);
      return;
    }

    // fetches that wait for the file are bounded per connection
    if (answers.openAnswers(peer, Command.OUTBOUND_FETCH_RES) >= MailboxLimits.MAX_OPEN_FETCHES) {
      sendFetchResponse(peer, Status.RATE_LIMIT, 0, List.of(), false);
      return;
    }

    HandleRecord handle = registered(ohId);
    if (handle == null) {
      sendFetchResponse(peer, Status.NOT_FOUND, 0, List.of(), false);
      return;
    }

    if (handle.getExpiresAtMs() < now) {
      // Should have been cleaned up, but explicitly reject
      sendFetchResponse(peer, Status.NOT_FOUND, 0, List.of(), false);
      return;
    }

    if (requests.lacksOwnerSignature(ohId, handle)) {
      sendFetchResponse(peer, Status.NOT_FOUND, 0, List.of(), false);
      return;
    }

    Status status = check(requests.fetch(ohId, handle, req), timestamp, ohId, nonce);
    if (status != Status.OK) {
      sendFetchResponse(peer, status, 0, List.of(), false);
      return;
    }

    // T40 stale-cursor heal: the signature above covers the client's original cursor (do not touch
    // the signed byte layout). After verification, guard against a cursor higher than any sequence
    // ever assigned for this OH — the fingerprint of a pre-persistence node restart that rewound
    // the mailbox sequence. No deposit can then satisfy seq > cursor, so fetch stays stuck
    // returning 0 items forever. Reset to 0 and redeliver whatever survives; the light client
    // deduplicates by message_id and blindly adopts next_cursor, so broken channels self-heal
    // without an app update. A negative cursor is equally out of range (it would leak "-" into the
    // composite item keys) and clamps to 0 the same way.
    long cursor = req.getCursor();
    long lastAssigned = mailboxStore.lastAssignedSeq(ohId);
    if (cursor < 0 || cursor > lastAssigned) {
      cursor = 0;
    }

    // T211: clamp the limit to the server maximum, also only after verification (the signature
    // covers the client's original limit). next_cursor below is the last returned item, so a
    // clamped client simply continues on its next fetch. A limit <= 0 passes through unchanged
    // and returns no items.
    int limit = Math.min(req.getLimit(), MailboxLimits.MAX_FETCH_LIMIT);

    // Fetch logic — cursor is now afterSequence (the effective, possibly healed, cursor)
    int maxBytes = peer.maxFetchResponseBytes();
    long afterSequence = cursor;
    // an answer that waits for the file, or behind one that does, is held in memory
    Runnable release = () -> {};
    if (answers.openAnswers(peer, Command.OUTBOUND_FETCH_RES) > 0
        || mailboxStore.needsRead(ohId, afterSequence)) {
      release = holdFetch(ohId);
      if (release == null) {
        heldFetchHits.record(sourceAddress.apply(peer));
        sendFetchResponse(peer, Status.RATE_LIMIT, 0, List.of(), false);
        return;
      }
    }
    AnswerOrder.Answer place = answers.open(peer, Command.OUTBOUND_FETCH_RES);
    place.whenGone(release);
    CompletableFuture<List<MailItem>> read;
    try {
      read =
          mailboxStore.fetchMessagesLater(ohId, limit, afterSequence, maxBytes, place::abandoned);
    } catch (RuntimeException | Error e) {
      place.fail();
      throw e;
    }
    boolean waits = !read.isDone();
    answerWhenDone(
        place,
        read,
        (answer, found) -> {
          if (found == OutboundMailboxStore.ABANDONED || waits && answer.abandoned()) {
            return;
          }
          if (found == OutboundMailboxStore.REMOVED) {
            sendFetchResponse(answer, Status.NOT_FOUND, 0, List.of(), false);
            return;
          }
          // cut by length like by a smaller limit, so before next_cursor is taken
          List<MailItem> items = fitting(found, maxBytes);
          // next_cursor = highest sequence_id returned, or the EFFECTIVE cursor if no items (never
          // the raw request cursor — echoing the stale high value would defeat the heal above).
          long nextCursor =
              items.isEmpty() ? afterSequence : items.get(items.size() - 1).getSequenceId();
          boolean overflow = mailboxStore.checkAndClearOverflow(ohId);
          sendFetchResponse(answer, Status.OK, nextCursor, items, overflow);
        });
  }

  /**
   * Takes a place among the fetches whose answer is held, see {@link
   * MailboxLimits#MAX_HELD_FETCHES}.
   *
   * @return gives the place back, or {@code null} if there is none
   */
  private Runnable holdFetch(OhId ohId) {
    synchronized (heldFetches) {
      int ofMailbox = heldFetches.getOrDefault(ohId, 0);
      if (heldFetchCount >= MailboxLimits.MAX_HELD_FETCHES
          || ofMailbox >= MailboxLimits.MAX_HELD_FETCHES_PER_MAILBOX) {
        return null;
      }
      heldFetches.put(ohId, ofMailbox + 1);
      heldFetchCount++;
    }
    return () -> {
      synchronized (heldFetches) {
        heldFetches.computeIfPresent(ohId, (id, count) -> count > 1 ? count - 1 : null);
        heldFetchCount--;
      }
    };
  }

  /**
   * The first items that fit into a FetchResponse of at most {@code maxBytes}, at least one if
   * there is one.
   */
  private static List<MailItem> fitting(List<MailItem> items, int maxBytes) {
    if (maxBytes == Integer.MAX_VALUE || items.isEmpty()) {
      return items;
    }
    // every other field at its longest
    long size =
        FetchResponse.newBuilder()
            .setStatus(Status.OK)
            .setServerTimeMs(Long.MAX_VALUE)
            .setNextCursor(Long.MAX_VALUE)
            .setMailboxOverflow(true)
            .build()
            .getSerializedSize();
    int count = 0;
    for (MailItem item : items) {
      size += CodedOutputStream.computeMessageSize(FetchResponse.ITEMS_FIELD_NUMBER, item);
      if (size > maxBytes && count > 0) {
        break;
      }
      count++;
    }
    return items.subList(0, count);
  }

  public void handleRevoke(Peer peer, RevokeOhRequest req) {
    OhId ohId = OhId.fromByteStringOrNull(req.getOhId());
    byte[] nonce = req.getNonce().toByteArray();
    long timestamp = req.getTimestampMs();

    // Input validation
    if (ohId == null || outOfRange(nonce.length, MIN_NONCE_BYTES, MAX_NONCE_BYTES)) {
      sendRevokeResponse(peer, Status.BAD_REQUEST);
      return;
    }

    HandleRecord handle = registered(ohId);
    if (handle == null) {
      sendRevokeResponse(peer, Status.NOT_FOUND);
      return;
    }

    Status status = check(requests.revoke(ohId, handle, req), timestamp, ohId, nonce);
    if (status != Status.OK) {
      sendRevokeResponse(peer, status);
      return;
    }

    // T109: one transaction — handle and mailbox are removed together or not at all.
    OutboundStore.Committed<Boolean> removed = store.removeHandleLater(ohId);
    // not removed: the node is shutting down, or the stored record is not yet replaced
    answerWhenDone(
        answers.open(peer, Command.OUTBOUND_REVOKE_OH_RES),
        removed.durable(),
        (answer, done) ->
            sendRevokeResponse(answer, removed.value() ? Status.OK : Status.RATE_LIMIT));
  }

  /**
   * Connection-Notify (T38): handles a Subscribe request. Verifies OH ownership exactly like {@link
   * #handleFetch} (signature against the stored OH key, same timestamp/replay handling), then binds
   * {@code oh_id → this peer connection} so future deposits into that mailbox trigger a one-way
   * {@link Notify}. The binding is in-memory only and ends when the peer disconnects; a repeated
   * subscribe is idempotent.
   */
  public void handleSubscribe(Peer peer, SubscribeRequest req) {
    long now = System.currentTimeMillis();
    OhId ohId = OhId.fromByteStringOrNull(req.getOhId());
    byte[] nonce = req.getNonce().toByteArray();
    long timestamp = req.getTimestampMs();

    // Input validation
    if (ohId == null || outOfRange(nonce.length, MIN_NONCE_BYTES, MAX_NONCE_BYTES)) {
      sendSubscribeResponse(peer, Status.BAD_REQUEST);
      return;
    }

    // T211: per-connection limit before the store lookup and the signature check
    if (!subscribeByConnection.tryAcquire(peer)) {
      subscribeConnectionHits.record(sourceAddress.apply(peer));
      sendSubscribeResponse(peer, Status.RATE_LIMIT);
      return;
    }

    HandleRecord handle = registered(ohId);
    if (handle == null
        || handle.getExpiresAtMs() < now
        || requests.lacksOwnerSignature(ohId, handle)) {
      sendSubscribeResponse(peer, Status.NOT_FOUND);
      return;
    }

    Status status = check(requests.subscribe(ohId, handle, req), timestamp, ohId, nonce);
    if (status != Status.OK) {
      sendSubscribeResponse(peer, status);
      return;
    }

    // Bind oh_id → this connection (idempotent overwrite; last-writer-wins across connections).
    subscriptions.put(ohId, new Subscription(peer, handle.ownerKeys()));
    sendSubscribeResponse(peer, Status.OK);
  }

  /**
   * Connection-Notify (T38): fire-and-forget one-way {@link Notify} to the connection subscribed
   * for {@code ohId}, if any. Called after every successful deposit (all deposit paths funnel
   * through {@link #depositMessage}). Strictly opt-in: only a peer that sent a valid {@link
   * SubscribeRequest} is in the registry, so existing clients never receive command 161. Any send
   * failure is swallowed — a deposit must never be affected by notification delivery. Prunes the
   * binding if its peer has been garbage-collected or is no longer connected, or if the stored
   * handle no longer has the keys the binding was proven with.
   */
  private void notifySubscriber(OhId ohId) {
    try {
      Subscription subscription = subscriptions.get(ohId);
      if (subscription == null) {
        return;
      }
      Peer peer = subscription.peer.get();
      HandleRecord handle = handleStore.get(ohId);
      if (peer == null
          || !peer.isConnected()
          || handle == null
          || !Arrays.equals(handle.ownerKeys(), subscription.ownerKeys)) {
        // Conditional remove: only drop the exact stale entry we inspected, so a concurrent
        // re-subscribe that already replaced the binding for this oh_id is not clobbered (ABA).
        subscriptions.remove(ohId, subscription);
        return;
      }
      Notify notify = Notify.newBuilder().setOhId(ohId.toByteString()).build();
      writeResponse(peer, Command.OUTBOUND_NOTIFY, notify.toByteArray());
    } catch (RuntimeException e) {
      logger.warn("Connection-Notify: failed to notify subscriber", e);
    }
  }

  /**
   * Handles an AckFetch request: verifies the signature, deletes all mailbox items with sequence_id
   * &lt;= acked_sequence_id, and responds with OK.
   */
  public void handleAckFetch(Peer peer, AckFetchRequest req) {
    long now = System.currentTimeMillis();
    OhId ohId = OhId.fromByteStringOrNull(req.getOhId());
    byte[] nonce = req.getNonce().toByteArray();
    long timestamp = req.getTimestampMs();

    // Input validation
    if (ohId == null || outOfRange(nonce.length, MIN_NONCE_BYTES, MAX_NONCE_BYTES)) {
      sendAckFetchResponse(peer, Status.BAD_REQUEST);
      return;
    }

    // T211: per-connection limit before the store lookup and the signature check
    if (!ackByConnection.tryAcquire(peer)) {
      ackConnectionHits.record(sourceAddress.apply(peer));
      sendAckFetchResponse(peer, Status.RATE_LIMIT);
      return;
    }

    HandleRecord handle = registered(ohId);
    if (handle == null) {
      sendAckFetchResponse(peer, Status.NOT_FOUND);
      return;
    }

    if (handle.getExpiresAtMs() < now) {
      sendAckFetchResponse(peer, Status.NOT_FOUND);
      return;
    }

    long ackedSeqId = req.getAckedSequenceId();
    Status status = check(requests.ack(ohId, handle, req), timestamp, ohId, nonce);
    if (status != Status.OK) {
      sendAckFetchResponse(peer, status);
      return;
    }

    CompletableFuture<Boolean> deleted = mailboxStore.deleteUpToLater(ohId, ackedSeqId);
    // not deleted: the node is shutting down
    answerWhenDone(
        answers.open(peer, Command.OUTBOUND_ACK_FETCH_RES),
        deleted,
        (answer, done) -> sendAckFetchResponse(answer, done ? Status.OK : Status.RATE_LIMIT));
  }

  /**
   * Deposits a message into the mailbox for the given OH, if it exists and is not expired.
   *
   * <p>A fresh {@code message_id} (raw RFC-4122 UUIDv4, generated from cryptographically random
   * bytes) is assigned here, at deposit time, before the item is serialized into the mailbox store.
   * This guarantees the id is persisted with the item and stays stable across re-fetches of the
   * same un-acked item. The frontend uses hex(message_id) as its deduplication key, so an
   * unset/empty id would collapse every message to the same key and cause the receiver to drop
   * everything after the first.
   *
   * @param ohId the outbound handle identifier
   * @param payload the raw message payload to deposit
   * @return {@link DepositResult#DEPOSITED} on success, {@link DepositResult#NOT_FOUND} if the OH
   *     is not registered here or expired, or the MS02b rejection reason
   */
  public DepositResult depositMessage(OhId ohId, byte[] payload) {
    return depositMessage(ohId, payload, EMPTY_SESSION_TAG);
  }

  /**
   * Deposits a message with an MS05 reverse-garlic session tag (see {@link #depositMessage(OhId,
   * byte[])} for the deposit semantics). The tag is stored on the {@code MailItem} and returned to
   * the fetching client, which uses it to correlate the reply with a conversation.
   *
   * @param sessionTag 16-byte session tag, or empty/{@code null} for untagged messages; any other
   *     length is rejected with {@link DepositResult#BAD_REQUEST}
   */
  public DepositResult depositMessage(OhId ohId, byte[] payload, byte[] sessionTag) {
    CompletableFuture<DepositResult> decided = new CompletableFuture<>();
    DepositResult result =
        depositLater(
            ohId,
            payload,
            sessionTag,
            (stored, failure) -> {
              if (failure == null) {
                decided.complete(stored);
              } else {
                decided.completeExceptionally(failure);
              }
            });
    return result == DepositResult.NOT_FOUND ? result : OutboundStore.join(decided);
  }

  /**
   * As {@link #depositMessage(OhId, byte[], byte[])} without the wait for the disk, for a thread
   * that serves a connection. {@code then} is given the result, at once for a refusal and for
   * {@link DepositResult#DEPOSITED} once the item is durable; if it could not be written, the
   * failure instead. It is not called for {@link DepositResult#NOT_FOUND}. The subscriber is told
   * as soon as the item can be fetched, which may be before it is durable.
   *
   * @return the result as decided now
   */
  public DepositResult depositLater(
      OhId ohId, byte[] payload, byte[] sessionTag, BiConsumer<DepositResult, Throwable> then) {
    if (sessionTag == null) {
      sessionTag = EMPTY_SESSION_TAG;
    }
    if (sessionTag.length != 0 && sessionTag.length != SESSION_TAG_BYTES) {
      then.accept(DepositResult.BAD_REQUEST, null);
      return DepositResult.BAD_REQUEST;
    }
    if (store.unusable()) {
      then.accept(DepositResult.BUSY, null);
      return DepositResult.BUSY;
    }
    long now = System.currentTimeMillis();
    MailItem item =
        MailItem.newBuilder()
            .setMessageId(ByteString.copyFrom(newMessageId()))
            .setReceivedAtMs(now)
            .setPayload(ByteString.copyFrom(payload))
            .setSessionTag(ByteString.copyFrom(sessionTag))
            .build();
    // T109: the handle check and the item write are ONE transaction. Split into two (as before
    // T109), a revoke or expiry cleanup landing between them would commit the removal and let this
    // deposit write an item into a mailbox whose handle is already gone — an orphan that no cleanup
    // path can ever find again, because they all iterate the handles.
    boolean[] early = {false};
    OutboundStore.Committed<DepositResult> deposit =
        store.txLater(
            () -> {
              HandleRecord handle = registered(ohId);
              if (handle == null || handle.getExpiresAtMs() < now) {
                return DepositResult.NOT_FOUND;
              }
              return switch (mailboxStore.addMessage(ohId, item)) {
                case ADDED -> {
                  early[0] = mailboxStore.newestVisible(ohId);
                  yield DepositResult.DEPOSITED;
                }
                case REJECTED_ITEM_TOO_LARGE -> DepositResult.BAD_REQUEST;
                case REJECTED_MAILBOX_FULL, REJECTED_BYTE_QUOTA -> DepositResult.QUOTA_EXCEEDED;
                case REJECTED_BUSY -> DepositResult.BUSY;
              };
            });
    DepositResult result = deposit.value();
    if (result == DepositResult.DEPOSITED) {
      // Connection-Notify (T38): signal the subscribed connection (if any) that new mail arrived.
      // Only on an actual deposit — a rejected deposit stores nothing.
      if (early[0]) {
        notifySubscriber(ohId);
      }
      store.whenDone(
          deposit.durable(),
          (done, failure) -> {
            if (failure != null) {
              then.accept(null, failure);
              return;
            }
            if (!early[0]) {
              notifySubscriber(ohId);
            }
            then.accept(DepositResult.DEPOSITED, null);
          });
    } else if (result != DepositResult.NOT_FOUND) {
      then.accept(result, null);
    }
    return result;
  }

  /**
   * Sends a {@link FlaschenpostPutResponse} for a deposit attempt. Only called for directly
   * connected light clients that set {@code want_response} (full nodes and legacy clients must
   * never receive command 158 — unknown commands desync their read loop).
   */
  public void sendFlaschenpostPutResponse(Peer peer, Status status) {
    sendFlaschenpostPutResponse(answers.open(peer, Command.FLASCHENPOST_PUT_RES), status);
  }

  /** The place of the answer to a deposit whose result is not known yet. */
  AnswerOrder.Answer openPutResponse(Peer peer) {
    return answers.open(peer, Command.FLASCHENPOST_PUT_RES);
  }

  void sendFlaschenpostPutResponse(AnswerOrder.Answer answer, Status status) {
    FlaschenpostPutResponse res =
        FlaschenpostPutResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .build();
    answer.send(res.toByteArray());
  }

  /** Maps a {@link DepositResult} to the wire status for FlaschenpostPutResponse. */
  public static Status depositResultToStatus(DepositResult result) {
    return switch (result) {
      case DEPOSITED -> Status.OK;
      case NOT_FOUND -> Status.NOT_FOUND;
      case QUOTA_EXCEEDED -> Status.QUOTA_EXCEEDED;
      case BAD_REQUEST -> Status.BAD_REQUEST;
      case BUSY -> Status.RATE_LIMIT;
    };
  }

  /** Lanes of answers that are still open, for tests. */
  int openAnswerLanes() {
    return answers.lanes();
  }

  /** Sends the answer once {@code future} is done; a failure of either fails the request. */
  private <T> void answerWhenDone(
      AnswerOrder.Answer answer,
      CompletableFuture<T> future,
      BiConsumer<AnswerOrder.Answer, T> send) {
    store.whenDone(
        future,
        (value, failure) -> {
          if (failure != null) {
            // a failed commit or read is logged once by the store
            logger.debug("mailbox request failed", failure);
            answer.fail();
            return;
          }
          boolean sent = false;
          try {
            send.accept(answer, value);
            sent = true;
          } finally {
            // nothing may stay open: the answers behind it would never go out
            if (sent) {
              answer.skip();
            } else {
              answer.fail();
            }
          }
        });
  }

  /** Outcome of {@link #admitRegister}. */
  private enum RegisterAdmission {
    ADMITTED,
    CONNECTION_WINDOW_FULL,
    SOURCE_LIMITED
  }

  /**
   * Register admission before the signature check: first the sliding window per connection (at most
   * {@link MailboxLimits#REGISTER_LIMIT_PER_WINDOW} registers within {@link
   * MailboxLimits#REGISTER_WINDOW_MS}), then the bucket of the source. A timestamp is recorded in
   * the window only for a register that both admit (T211), so a register refused by the source does
   * not take a place in the window of its connection, and one refused by the window does not take a
   * token of the source. {@code nowMs} is read from the monotonic clock (T211; it used to be the
   * wall clock), so a wall-clock jump neither opens nor closes the window early.
   *
   * <p>Bounded: at most {@link MailboxLimits#REGISTER_LIMIT_PER_WINDOW} timestamps per connection,
   * and the entry of a connection goes away with its {@code Peer} object (weak key), not on
   * disconnect.
   */
  private RegisterAdmission admitRegister(Peer peer, long nowMs, InetAddress source) {
    Deque<Long> history;
    // computeIfAbsent is not covered by the synchronizedMap wrapper — do get-or-create atomically
    synchronized (registerHistory) {
      history = registerHistory.computeIfAbsent(peer, p -> new ArrayDeque<>());
    }
    // The source check runs under the lock of the window, so concurrent registers on one
    // connection cannot both pass a window with one place left.
    synchronized (history) {
      while (!history.isEmpty() && nowMs - history.peekFirst() > MailboxLimits.REGISTER_WINDOW_MS) {
        history.pollFirst();
      }
      if (history.size() >= MailboxLimits.REGISTER_LIMIT_PER_WINDOW) {
        return RegisterAdmission.CONNECTION_WINDOW_FULL;
      }
      if (!registerBySource.tryAcquire(source)) {
        return RegisterAdmission.SOURCE_LIMITED;
      }
      history.addLast(nowMs);
      return RegisterAdmission.ADMITTED;
    }
  }

  /**
   * T211: counts refusals of one limit kind and logs them as one summary line at most once per
   * {@link MailboxLimits#LIMIT_HIT_LOG_INTERVAL_MS}: the first refusal right away, later ones with
   * the next refusal after the interval. No stack trace, no per-request line.
   */
  static final class LimitHitLog {
    private final String kind;
    private final LongSupplier nanoClock;

    /** Guarded by {@code this}. */
    private long unreported;

    private long lastLogNanos;
    private boolean logged;

    LimitHitLog(String kind, LongSupplier nanoClock) {
      this.kind = kind;
      this.nanoClock = nanoClock;
    }

    /**
     * Counts one refusal for {@code source}.
     *
     * @return whether this call wrote the summary line
     */
    synchronized boolean record(InetAddress source) {
      unreported++;
      long now = nanoClock.getAsLong();
      if (logged && now - lastLogNanos < MailboxLimits.LIMIT_HIT_LOG_INTERVAL_MS * 1_000_000L) {
        return false;
      }
      logger.warn(
          "mailbox limit '{}': refused {} request(s) with RATE_LIMIT since the last report"
              + " (latest source {})",
          kind,
          unreported,
          SourceRateLimiter.sourceOf(source));
      unreported = 0;
      lastLogNanos = now;
      logged = true;
      return true;
    }
  }

  // --- Helpers ---

  /** The handle of this oh_id registered on the running protocol, or {@code null}. */
  private HandleRecord registered(OhId ohId) {
    HandleRecord handle = handleStore.get(ohId);
    return handle != null && handle.isOfProtocol24() == protocol24 ? handle : null;
  }

  /** Time window, replay cache and signature of a request, in this order. */
  private Status check(MailboxRequests.Check check, long timestampMs, OhId ohId, byte[] nonce) {
    if (check.refusal() != null) {
      return check.refusal();
    }
    return mapAuthToStatus(auth.verify(check.signed(), timestampMs, ohId, nonce));
  }

  /**
   * Generates a raw RFC-4122 UUIDv4 (random bytes with version nibble 4 and IETF variant bits) so
   * the wire value matches the "16 bytes UUID raw" contract documented in outbound.proto.
   */
  private byte[] newMessageId() {
    byte[] id = new byte[MESSAGE_ID_BYTES];
    SecureRandoms.nextBytes(id);
    id[6] = (byte) ((id[6] & 0x0F) | 0x40); // version 4
    id[8] = (byte) ((id[8] & 0x3F) | 0x80); // IETF variant
    return id;
  }

  /** Returns true if the field length is outside the allowed range (inclusive). */
  private static boolean outOfRange(int length, int min, int max) {
    return length < min || length > max;
  }

  private long clampExpiresAt(long now, long requested) {
    long max = now + MAX_TTL_MS;
    long min = now + MIN_TTL_MS;
    if (requested > max) return max;
    if (requested < min) return min;
    return requested;
  }

  private static Status mapAuthToStatus(AuthResult result) {
    return switch (result) {
      case OK -> Status.OK;
      case INVALID_SIGNATURE -> Status.INVALID_SIGNATURE;
      case INVALID_TIMESTAMP -> Status.INVALID_TIMESTAMP;
      case REPLAY -> Status.REPLAY;
      default -> Status.STATUS_UNSPECIFIED;
    };
  }

  private void sendRegisterResponse(Peer peer, Status status, long expiresAt) {
    sendRegisterResponse(answers.open(peer, Command.OUTBOUND_REGISTER_OH_RES), status, expiresAt);
  }

  private void sendRegisterResponse(AnswerOrder.Answer answer, Status status, long expiresAt) {
    RegisterOhResponse res =
        RegisterOhResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .setExpiresAtMs(expiresAt)
            .build();

    answer.send(res.toByteArray());
  }

  private void sendFetchResponse(
      Peer peer, Status status, long nextCursor, List<MailItem> items, boolean overflow) {
    sendFetchResponse(
        answers.open(peer, Command.OUTBOUND_FETCH_RES), status, nextCursor, items, overflow);
  }

  private void sendFetchResponse(
      AnswerOrder.Answer answer,
      Status status,
      long nextCursor,
      List<MailItem> items,
      boolean overflow) {
    FetchResponse res =
        FetchResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .setNextCursor(nextCursor)
            .addAllItems(items)
            .setMailboxOverflow(overflow)
            .build();
    answer.send(res.toByteArray());
  }

  private void sendRevokeResponse(Peer peer, Status status) {
    sendRevokeResponse(answers.open(peer, Command.OUTBOUND_REVOKE_OH_RES), status);
  }

  private void sendRevokeResponse(AnswerOrder.Answer answer, Status status) {
    RevokeOhResponse res =
        RevokeOhResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .build();
    answer.send(res.toByteArray());
  }

  private void sendSubscribeResponse(Peer peer, Status status) {
    sendSubscribeResponse(answers.open(peer, Command.OUTBOUND_SUBSCRIBE_RES), status);
  }

  private void sendSubscribeResponse(AnswerOrder.Answer answer, Status status) {
    SubscribeResponse res =
        SubscribeResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .build();
    answer.send(res.toByteArray());
  }

  private void sendAckFetchResponse(Peer peer, Status status) {
    sendAckFetchResponse(answers.open(peer, Command.OUTBOUND_ACK_FETCH_RES), status);
  }

  private void sendAckFetchResponse(AnswerOrder.Answer answer, Status status) {
    AckFetchResponse res =
        AckFetchResponse.newBuilder()
            .setStatus(status)
            .setServerTimeMs(System.currentTimeMillis())
            .build();
    answer.send(res.toByteArray());
  }

  // Helper to write [cmd][len][payload] of what answers no request. Peer owns the write-buffer
  // locking (T115).
  private void writeResponse(Peer peer, byte command, byte[] payload) {
    if (!peer.enqueueFrame(command, payload)) {
      logger.debug(
          "could not queue the response for {}: client disconnected or its write buffer is full",
          peer);
    }
  }
}
