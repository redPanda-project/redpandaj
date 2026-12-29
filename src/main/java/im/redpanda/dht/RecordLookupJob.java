package im.redpanda.dht;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.mailbox.AckPath;
import im.redpanda.mailbox.OhResolveJob;
import im.redpanda.ops.Job;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.ReverseGarlic;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * T43: resolves a channel-rendezvous record on behalf of a DHT-fremd light client and returns it
 * via the client-chosen {@link AckPath} (reverse garlic). Mirrors {@link OhResolveJob}: the local
 * KadStore is checked first (no delay, a local read leaks nothing), otherwise a randomized delayed
 * DHT search is issued. Whatever the outcome, exactly one reverse-garlic answer is sent so the
 * client never waits out a timeout for a record that simply does not exist yet.
 *
 * <p>The answer payload is framed as {@code [1 status][KademliaStore proto if found]}: {@code
 * status = 1} carries the newest valid record ({@link ChannelDht#extractNewest}) so the client can
 * re-verify it self-certifyingly and decrypt it; {@code status = 0} means "no record", nothing
 * follows.
 *
 * <p>On protocol 24 a lookup names location and signer id, and the {@link KademliaStore} of the
 * answer holds the {@code record} field only.
 */
public class RecordLookupJob extends KademliaSearchJob {

  private static final Logger logger = LogManager.getLogger();

  /** Answer status byte: no valid record found for the key. */
  public static final byte RESPONSE_NOT_FOUND = 0x00;

  /** Answer status byte: a valid record follows as a serialized {@link KademliaStore}. */
  public static final byte RESPONSE_FOUND = 0x01;

  /** Upper bound for the randomized delay before the DHT search is issued (anti-profiling). */
  static final long LOOKUP_DELAY_JITTER_MS = Duration.ofMillis(1500).toMillis();

  private final KademliaId searchedKey;
  private final byte[] signerId;
  private final List<AckPath> returnPaths;
  private boolean answered = false;

  /** One search for {@code searchedKey}, answering every return path in {@code returnPaths}. */
  RecordLookupJob(ServerContext serverContext, KademliaId searchedKey, List<AckPath> returnPaths) {
    this(serverContext, searchedKey, null, returnPaths);
  }

  private RecordLookupJob(
      ServerContext serverContext,
      KademliaId searchedKey,
      byte[] signerId,
      List<AckPath> returnPaths) {
    super(serverContext, searchedKey, signerId);
    this.searchedKey = searchedKey;
    this.signerId = signerId;
    this.returnPaths = List.copyOf(returnPaths);
  }

  /**
   * Resolves the rendezvous record for {@code searchedKey}: local KadStore first (no delay), then a
   * randomized delayed DHT search — shared with other lookups for the same key that arrive before
   * that search starts (T162/N5, see {@link RecordLookupCoalescer}). Exactly one reverse-garlic
   * answer is sent per lookup.
   */
  public static void lookup(
      ServerContext serverContext, KademliaId searchedKey, AckPath returnPath) {
    lookup(serverContext, searchedKey, null, returnPath);
  }

  /** Like {@link #lookup(ServerContext, KademliaId, AckPath)}, on protocol 24 with the signer. */
  public static void lookup(
      ServerContext serverContext, KademliaId searchedKey, byte[] signerId, AckPath returnPath) {
    long now = System.currentTimeMillis();
    StoredRecord local =
        signerId == null
            ? serverContext.getKadStoreManager().get(searchedKey)
            : serverContext.getKadStoreManager().get(searchedKey, signerId);
    if (local != null && servable(local, searchedKey, now) != null) {
      respond(serverContext, searchedKey, returnPath, local);
      return;
    }
    RecordLookupCoalescer coalescer = serverContext.getRecordLookupCoalescer();
    // lookups of two signers at one location are two searches
    KademliaId pair = pairKey(searchedKey, signerId);
    RecordLookupCoalescer.Window window = coalescer.join(pair, returnPath, now);
    if (window == null) {
      return; // attached to the search already scheduled for this key
    }
    try {
      new DelayedSearchJob(serverContext, searchedKey, signerId, window).start();
    } catch (RuntimeException e) {
      // scheduling failed (executor shutting down): close the window so later lookups open a new
      // one; the attached lookups get no answer, as before when the job could not be scheduled
      coalescer.close(pair, window);
      logger.debug("could not schedule channel record lookup: {}", e.getMessage());
    }
  }

  @Override
  protected ArrayList<KadContent> success() {
    ArrayList<KadContent> contents = super.success();
    StoredRecord record =
        signerId == null
            ? ChannelDht.extractNewest(contents, searchedKey, System.currentTimeMillis())
            : found().orElse(null);
    fireAnswer(record);
    return contents;
  }

  @Override
  protected void fail() {
    fireAnswer(null);
  }

  /**
   * T162/N5: this lookup is the node's own search for a client, never part of a search loop between
   * nodes (those run as {@link KademliaSearchJobAnswerPeer} and stay blacklisted). Before, a second
   * lookup for the same key within 30 s — the two parties of a channel, a joiner's dense lookup
   * schedule, the today/yesterday keys of a repeated recovery — was failed in {@code init()}
   * without asking anyone and answered {@code RESPONSE_NOT_FOUND}: a false "no record" that made
   * the client believe its counterpart absent. The key is still blacklisted.
   */
  @Override
  protected boolean rejectsBlacklistedKey() {
    return false;
  }

  private synchronized void fireAnswer(StoredRecord record) {
    if (!answered) {
      answered = true;
      for (AckPath returnPath : returnPaths) {
        // review K4: a failure for one return path must not cost the other lookups their answer
        try {
          respond(serverContext, searchedKey, returnPath, record);
        } catch (RuntimeException e) {
          logger.debug("could not answer a channel record lookup: {}", e.getMessage());
        }
      }
    }
  }

  /** Frames the answer and sends it back through the return path. {@code record} may be null. */
  static void respond(
      ServerContext serverContext,
      KademliaId searchedKey,
      AckPath returnPath,
      StoredRecord record) {
    StoredRecord valid =
        record == null ? null : servable(record, searchedKey, System.currentTimeMillis());
    ReverseGarlic.answer(serverContext, returnPath, answer(valid));
    logger.debug("answered channel record lookup, found={}", valid != null);
  }

  /** The payload of an answer; {@code null} for "no record". */
  public static byte[] answer(StoredRecord record) {
    if (record == null) {
      return new byte[] {RESPONSE_NOT_FOUND};
    }
    KademliaStore.Builder message = KademliaStore.newBuilder();
    record.writeTo(message);
    byte[] store = message.build().toByteArray();
    return ByteBuffer.allocate(1 + store.length).put(RESPONSE_FOUND).put(store).array();
  }

  /** The record if it may be handed out as the channel record at this key, else {@code null}. */
  private static StoredRecord servable(StoredRecord record, KademliaId searchedKey, long now) {
    if (record instanceof KadContent content) {
      return ChannelDht.extractNewest(List.of(content), searchedKey, now);
    }
    return ChannelDht.isServable(record, now) ? record : null;
  }

  /** One-shot job adding the randomized anti-profiling delay before the actual DHT search. */
  static class DelayedSearchJob extends Job {

    private final KademliaId searchedKey;
    private final byte[] signerId;
    private final RecordLookupCoalescer.Window window;

    DelayedSearchJob(
        ServerContext serverContext,
        KademliaId searchedKey,
        byte[] signerId,
        RecordLookupCoalescer.Window window) {
      super(serverContext, SecureRandoms.nextLong(LOOKUP_DELAY_JITTER_MS + 1), false, true);
      this.searchedKey = searchedKey;
      this.signerId = signerId;
      this.window = window;
    }

    @Override
    public void init() {
      // no setup needed
    }

    @Override
    public void work() {
      try {
        // the window closes now: lookups arriving from here on get their own, newer search
        List<AckPath> returnPaths =
            serverContext.getRecordLookupCoalescer().close(pairKey(searchedKey, signerId), window);
        if (returnPaths.isEmpty()) {
          return; // taken over by a newer window
        }
        new RecordLookupJob(serverContext, searchedKey, signerId, returnPaths).start();
        logger.debug(
            "started delayed channel record lookup search for {} lookup(s)", returnPaths.size());
      } finally {
        done();
      }
    }
  }
}
