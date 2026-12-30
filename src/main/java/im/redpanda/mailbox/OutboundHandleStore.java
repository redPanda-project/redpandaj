package im.redpanda.mailbox;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import im.redpanda.core.StateFormat;
import im.redpanda.identity.KademliaId;
import im.redpanda.ops.SourceRateLimiter.Source;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handle registry facade of the mailbox context: oh_id → {@link HandleRecord} (the lease of a
 * client on a mailbox of this node).
 *
 * <p>T109: this class no longer owns a database. It is one of the two facades over the single
 * {@link OutboundStore} database; all writes go through the owner's transaction so they commit
 * together with the mailbox writes of the same operation. Removing a handle is deliberately
 * <b>not</b> part of this API — a handle and its mailbox are removed together via {@link
 * OutboundStore#removeHandle(OhId)} / {@link OutboundStore#cleanupExpiredHandles(long)}.
 *
 * <p>T113: the map key is {@link OhId#toHex()}. The hex encoding is the persisted key format, so
 * the conversion lives in {@link OhId} and nowhere else.
 */
public class OutboundHandleStore {

  private static final Logger logger = LoggerFactory.getLogger(OutboundHandleStore.class);

  private final OutboundStore owner;

  /** The persisted handles. Written by the writer of the store only. */
  private final Map<String, HandleRecord> persisted;

  /**
   * All handles, the ones not yet written included; everything is answered from here. Guarded by
   * the store lock.
   */
  private final Map<String, HandleRecord> handles = new HashMap<>();

  /**
   * Keys whose record in the file cannot be read, for example one written by a newer version. Such
   * a record is never deleted. Until a registration replaces it, the handle is not in {@link
   * #handles}. Guarded by the store lock.
   */
  private final Set<String> unreadableKeys = new HashSet<>();

  /**
   * Of {@link #unreadableKeys}, those whose record was replaced since the last {@link #reload()}:
   * from then on a failure to write it is a real one. Used by the writer of the store.
   */
  private final Set<String> replacedKeys = ConcurrentHashMap.newKeySet();

  /** What the serializer of the handle records returns for bytes it cannot read. */
  static final HandleRecord UNREADABLE = new HandleRecord(new byte[0], 0L, 0L);

  /**
   * T211: the source each handle is attributed to (persisted key → source). {@link #putWithinCap}
   * attributes a handle it creates to the creating source, and a handle that has no attribution yet
   * to the first source that renews it through {@link #putWithinCap}. Handles that already existed
   * on open, or that {@link #put} stored, have no entry until such a renewal. In memory only, so
   * the stored handle record is unchanged and the attribution starts empty after a restart; because
   * a client renews its handles well within their TTL, the renewals re-attribute every handle that
   * is kept alive within one TTL after a restart, so a restart does not hand a source a fresh share
   * for long. An existing attribution is never changed by a renewal. An entry is removed together
   * with its handle ({@link #remove}) and dropped by {@link #reload()} when a failed commit lost
   * the creation, so the map never holds more entries than there are handles: at most the cap
   * passed to {@link #putWithinCap}. Guarded by the store lock.
   */
  private final Map<String, Source> creatorByKey = new HashMap<>();

  /**
   * T211: number of entries per source in {@link #creatorByKey}; a source whose count drops to zero
   * is removed. Guarded by the store lock.
   */
  private final Map<Source, Integer> createdBySource = new HashMap<>();

  /** Outcome of {@link #putWithinCap}. */
  public enum PutOutcome {
    /** The oh_id had no handle; a new one was stored. */
    CREATED,
    /** The oh_id already had a handle (expired or not); it was overwritten. */
    RENEWED,
    /** Too much is waiting to be written, or the store is closing; nothing was stored. */
    REFUSED_BUSY,
    /** The oh_id had no handle and the store already holds the maximum; nothing was stored. */
    REFUSED_CAP,
    /**
     * The oh_id had no handle and the creating source already holds its maximum share of handles;
     * nothing was stored.
     */
    REFUSED_SOURCE_SHARE
  }

  /**
   * The lease a client holds on a mailbox of this node.
   *
   * <p>T117 (TD111): persisted as explicit JSON, not with MapDB's {@code Serializer.JAVA}. That
   * serializer pinned this class's fully qualified name into {@code data/outbound_*.mapdb}, so the
   * package moves of T118 would have left every node unable to read its own handle registry (DDD
   * review §5). The map holding these records is named {@code handlesV2}, which is where the format
   * version lives — the records themselves carry no header.
   */
  public static class HandleRecord {
    /** The raw key of protocol 23; {@code null} in a record of protocol 24. */
    private final byte[] ohAuthPublicKey;

    /** The tlv of the typed key set of protocol 24; {@code null} in a record of protocol 23. */
    private final byte[] authKeys;

    private final long createdAtMs;
    private final long expiresAtMs;
    private final byte[] ownerSignature;
    private final long ownerSignatureExpiresAtMs;
    private final byte[] ownerSignatureNodeId;

    /** A handle without owner signature. */
    public HandleRecord(byte[] ohAuthPublicKey, long createdAtMs, long expiresAtMs) {
      this(ohAuthPublicKey, createdAtMs, expiresAtMs, null, 0L, null);
    }

    /**
     * A record of protocol 23.
     *
     * @param ownerSignature the signature of the owner for the hosting node, {@code null} for none
     * @param ownerSignatureExpiresAtMs the expiry that signature covers
     * @param ownerSignatureNodeId the node id that signature covers
     */
    public HandleRecord(
        byte[] ohAuthPublicKey,
        long createdAtMs,
        long expiresAtMs,
        byte[] ownerSignature,
        long ownerSignatureExpiresAtMs,
        byte[] ownerSignatureNodeId) {
      this(
          ohAuthPublicKey,
          null,
          createdAtMs,
          expiresAtMs,
          ownerSignature,
          ownerSignatureExpiresAtMs,
          ownerSignatureNodeId);
    }

    private HandleRecord(
        byte[] ohAuthPublicKey,
        byte[] authKeys,
        long createdAtMs,
        long expiresAtMs,
        byte[] ownerSignature,
        long ownerSignatureExpiresAtMs,
        byte[] ownerSignatureNodeId) {
      this.ohAuthPublicKey = ohAuthPublicKey;
      this.authKeys = authKeys;
      this.createdAtMs = createdAtMs;
      this.expiresAtMs = expiresAtMs;
      this.ownerSignature = ownerSignature;
      this.ownerSignatureExpiresAtMs = ownerSignatureExpiresAtMs;
      this.ownerSignatureNodeId = ownerSignatureNodeId;
    }

    /** A record of protocol 24, see {@code DirectIdentity#tlv}. */
    public static HandleRecord ofKeySet(byte[] tlv, long createdAtMs, long expiresAtMs) {
      return new HandleRecord(null, tlv, createdAtMs, expiresAtMs, null, 0L, null);
    }

    public byte[] getOhAuthPublicKey() {
      return ohAuthPublicKey;
    }

    byte[] getAuthKeys() {
      return authKeys;
    }

    /** The keys of the owner, in the form of the protocol of this record. */
    byte[] ownerKeys() {
      return authKeys != null ? authKeys : ohAuthPublicKey;
    }

    boolean isOfProtocol24() {
      return authKeys != null;
    }

    public long getCreatedAtMs() {
      return createdAtMs;
    }

    public long getExpiresAtMs() {
      return expiresAtMs;
    }

    /** {@code null} if the handle has no owner signature. */
    public byte[] getOwnerSignature() {
      return ownerSignature;
    }

    public long getOwnerSignatureExpiresAtMs() {
      return ownerSignatureExpiresAtMs;
    }

    /**
     * Whether the handle carries an owner signature that names {@code nodeId}. The signature was
     * verified when it was stored, so only the node id is compared here.
     */
    boolean isSignedFor(KademliaId nodeId) {
      return ownerSignature != null && Arrays.equals(ownerSignatureNodeId, nodeId.getBytes());
    }

    /**
     * Whether the node {@code nodeId} may announce this handle: the lease is running and the handle
     * carries an owner signature for that node that has not expired.
     */
    boolean isAnnounceable(long now, KademliaId nodeId) {
      return expiresAtMs >= now && isSignedFor(nodeId) && ownerSignatureExpiresAtMs >= now;
    }

    byte[] toJsonBytes() {
      JsonObject json = new JsonObject();
      if (authKeys != null) {
        json.addProperty("authKeys", StateFormat.base64(authKeys));
      } else {
        json.addProperty("ohAuthPublicKey", StateFormat.base64(ohAuthPublicKey));
      }
      json.addProperty("createdAtMs", createdAtMs);
      json.addProperty("expiresAtMs", expiresAtMs);
      if (ownerSignature != null) {
        json.addProperty("ownerSignature", StateFormat.base64(ownerSignature));
        json.addProperty("ownerSignatureExpiresAtMs", ownerSignatureExpiresAtMs);
        if (ownerSignatureNodeId != null) {
          json.addProperty("ownerSignatureNodeId", StateFormat.base64(ownerSignatureNodeId));
        }
      }
      return new Gson().toJson(json).getBytes(StandardCharsets.UTF_8);
    }

    static HandleRecord fromJsonBytes(byte[] bytes) throws IOException {
      final JsonObject json;
      try {
        json = JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8)).getAsJsonObject();
      } catch (RuntimeException e) {
        throw new IOException("handle record is not a JSON object", e);
      }
      // Every field but those of the owner signature, which are optional, is required.
      // Defaulting them would turn a corrupt record into a lease that looks valid: a null auth key
      // NPEs in OutboundAuth.verifySignature, and a defaulted expiresAtMs silently shortens or
      // extends the lease.
      byte[] authKey = StateFormat.optBase64(json, "ohAuthPublicKey");
      // one string; Gson would also take a list of one for it
      if (json.has("authKeys") && !json.get("authKeys").isJsonPrimitive()) {
        throw new IOException("handle record with authKeys of another form");
      }
      byte[] keySet = StateFormat.optBase64(json, "authKeys");
      if ((authKey == null) == (keySet == null)) {
        throw new IOException("handle record without exactly one of ohAuthPublicKey and authKeys");
      }
      if (!json.has("createdAtMs") || !json.has("expiresAtMs")) {
        throw new IOException("handle record without its timestamps");
      }
      byte[] ownerSignature = StateFormat.optBase64(json, "ownerSignature");
      if (ownerSignature != null && !json.has("ownerSignatureExpiresAtMs")) {
        throw new IOException("handle record with an owner signature but without its expiry");
      }
      return new HandleRecord(
          authKey,
          keySet,
          StateFormat.optLong(json, "createdAtMs", 0L),
          StateFormat.optLong(json, "expiresAtMs", 0L),
          ownerSignature,
          StateFormat.optLong(json, "ownerSignatureExpiresAtMs", 0L),
          StateFormat.optBase64(json, "ownerSignatureNodeId"));
    }
  }

  OutboundHandleStore(OutboundStore owner, Map<String, HandleRecord> persisted) {
    this.owner = owner;
    this.persisted = persisted;
    reload();
  }

  /** Registers (or renews — idempotent overwrite) the handle for an oh_id. */
  public void put(OhId ohId, HandleRecord record) {
    String handleKey = ohId.toHex();
    owner.tx(
        () -> {
          if (!owner.closed()) {
            store(handleKey, record, new AtomicBoolean());
          }
        });
  }

  /**
   * @param notStored is set, before the change counts as done, if an unreadable record could not be
   *     replaced
   */
  private void store(String handleKey, HandleRecord record, AtomicBoolean notStored) {
    HandleRecord before = handles.put(handleKey, record);
    if (!unreadableKeys.contains(handleKey)) {
      owner.change(
          () -> restore(handleKey, before), () -> persisted.put(handleKey, record), () -> {}, 0);
      return;
    }
    // MapDB reads the old value first, which may fail: that must not fail the whole batch
    owner.change(
        () -> restore(handleKey, before),
        () -> {
          try {
            persisted.put(handleKey, record);
            replacedKeys.add(handleKey);
          } catch (Throwable t) {
            if (replacedKeys.contains(handleKey)) {
              throw t;
            }
            logger.error("Could not replace an unreadable handle record", t);
            notStored.set(true);
          }
        },
        () -> {
          // Another registration of this id, with its own outcome, may be in the same batch or
          // waiting, and may have been revoked since: only this record is taken back here.
          if (!notStored.get()) {
            unreadableKeys.remove(handleKey);
          } else if (unreadableKeys.contains(handleKey) && handles.get(handleKey) == record) {
            handles.remove(handleKey);
            forgetCreator(handleKey);
          }
        },
        0);
  }

  private void restore(String handleKey, HandleRecord before) {
    if (before == null) {
      handles.remove(handleKey);
      forgetCreator(handleKey);
    } else {
      handles.put(handleKey, before);
    }
  }

  /**
   * T211: like {@link #put}, but a handle for an oh_id that has none yet is only created while
   * fewer than {@code maxHandles} handles are stored. Renewing an existing handle is never refused.
   * Check and write are one transaction, so concurrent registers cannot overshoot the bound. The
   * new handle is not attributed to any source.
   */
  public PutOutcome putWithinCap(OhId ohId, HandleRecord record, int maxHandles) {
    return putWithinCap(ohId, record, maxHandles, null, Integer.MAX_VALUE);
  }

  /**
   * T211: like {@link #putWithinCap(OhId, HandleRecord, int)}, and a new handle is in addition only
   * created while fewer than {@code maxPerCreator} handles are attributed to {@code creator}; the
   * new handle is then attributed to {@code creator} until it is removed.
   *
   * <p>While too much waits to be written, or once the store is closing, every call is answered
   * {@link PutOutcome#REFUSED_BUSY}, renewals included.
   *
   * <p>An oh_id whose stored record cannot be read has no handle: it is created like a new one, and
   * answered {@link PutOutcome#REFUSED_BUSY} if the record cannot be replaced.
   *
   * <p>Renewing an existing handle is otherwise never refused, neither by {@code maxHandles} nor by
   * {@code maxPerCreator}. A renewal does not change an existing attribution; a handle that has
   * none (it existed before the store was opened, or {@link #put} stored it) is attributed to
   * {@code creator} by the renewal, even when that takes {@code creator} to or past {@code
   * maxPerCreator}. So after a restart a source that keeps its handles alive gets its share back
   * through its renewals and is then refused new handles again; only its renewals keep succeeding.
   *
   * @param creator the source the register came from, or {@code null} for no attribution
   */
  public PutOutcome putWithinCap(
      OhId ohId, HandleRecord record, int maxHandles, Source creator, int maxPerCreator) {
    return OutboundStore.join(putWithinCapLater(ohId, record, maxHandles, creator, maxPerCreator));
  }

  /**
   * As {@link #putWithinCap(OhId, HandleRecord, int, Source, int)} without the wait: the future
   * gives the outcome once the change is durable. It may be completed by the writer thread.
   */
  CompletableFuture<PutOutcome> putWithinCapLater(
      OhId ohId, HandleRecord record, int maxHandles, Source creator, int maxPerCreator) {
    String handleKey = ohId.toHex();
    AtomicBoolean notStored = new AtomicBoolean();
    OutboundStore.Committed<PutOutcome> put =
        owner.txLater(
            () -> {
              if (owner.refusesWrites()) {
                return PutOutcome.REFUSED_BUSY;
              }
              if (handles.containsKey(handleKey)) {
                store(handleKey, record, notStored);
                if (creator != null && !creatorByKey.containsKey(handleKey)) {
                  attribute(handleKey, creator);
                }
                return PutOutcome.RENEWED;
              }
              if (handles.size() >= maxHandles) {
                return PutOutcome.REFUSED_CAP;
              }
              if (creator != null && createdBy(creator) >= maxPerCreator) {
                return PutOutcome.REFUSED_SOURCE_SHARE;
              }
              store(handleKey, record, notStored);
              if (creator != null) {
                attribute(handleKey, creator);
              }
              return PutOutcome.CREATED;
            });
    return put.durable().thenApply(done -> notStored.get() ? PutOutcome.REFUSED_BUSY : put.value());
  }

  /**
   * T211: number of stored handles attributed to {@code source} (created by it, or renewed by it
   * while unattributed), see {@link #creatorByKey}.
   */
  public int createdBy(Source source) {
    return owner.read(() -> createdBySource.getOrDefault(source, 0));
  }

  /**
   * T211: number of stored handles, expired ones that the cleanup has not removed yet included.
   * O(1).
   */
  public int count() {
    return owner.read(handles::size);
  }

  /**
   * Reads the handles from the file, on open and after a failed commit, and drops the attribution
   * of every handle that is gone. A handle that is back (a removal that was lost) stays without
   * attribution, so the share of its source is lower than it could be. If the lost changes also
   * registered the oh_id anew for another source, the handle that is back stays attributed to that
   * one.
   *
   * <p>A record that cannot be read, whatever fails, is left in the file and remembered. Only a
   * failure to walk the keys is thrown.
   */
  void reload() {
    Map<String, HandleRecord> loaded = new HashMap<>();
    Set<String> unreadable = new HashSet<>();
    for (String key : persisted.keySet()) {
      HandleRecord record;
      try {
        record = persisted.get(key);
      } catch (Throwable t) {
        record = UNREADABLE;
      }
      // null for a key that the walk found is unreadable too
      if (record == null || record == UNREADABLE) {
        unreadable.add(key);
      } else {
        loaded.put(key, record);
      }
    }
    handles.clear();
    handles.putAll(loaded);
    unreadableKeys.clear();
    unreadableKeys.addAll(unreadable);
    replacedKeys.clear();
    creatorByKey.keySet().removeIf(key -> !handles.containsKey(key));
    createdBySource.clear();
    for (Source creator : creatorByKey.values()) {
      createdBySource.merge(creator, 1, Integer::sum);
    }
  }

  /** Reports the records that cannot be read, once after opening. */
  void reportUnreadable() {
    if (!unreadableKeys.isEmpty()) {
      logger.error("{} handle record(s) cannot be read; they are kept", unreadableKeys.size());
    }
  }

  /** Records in the file that cannot be read, for tests. */
  int unreadableCount() {
    return owner.read(unreadableKeys::size);
  }

  /** Whether the record of this key in the file cannot be read and so must not be removed. */
  boolean keptUnreadable(String handleKey) {
    return owner.read(() -> unreadableKeys.contains(handleKey));
  }

  public HandleRecord get(OhId ohId) {
    String handleKey = ohId.toHex();
    return owner.read(() -> handles.get(handleKey));
  }

  /**
   * Returns the oh_ids of all non-expired handles registered on the running protocol (MS02b: used
   * by the periodic DHT announce job); on protocol 23 only those the node may announce, see {@link
   * HandleRecord#isAnnounceable(long, KademliaId)}.
   *
   * <p>T129: a persisted key that is not a valid {@link OhId} any more (a pre-T129 handle whose
   * oh_id was not 20 bytes) is left out with one WARN per call instead of aborting the announce for
   * every handle. Such a handle is still removed on expiry, see {@link #expiredKeysBefore(long)}.
   */
  public List<OhId> listActiveOhIds(long now, boolean protocol24, KademliaId nodeId) {
    List<String> activeKeys =
        owner.read(
            () -> {
              List<String> result = new ArrayList<>();
              for (Map.Entry<String, HandleRecord> entry : handles.entrySet()) {
                HandleRecord record = entry.getValue();
                if (record != null
                    && record.isOfProtocol24() == protocol24
                    && (protocol24
                        ? record.getExpiresAtMs() >= now
                        : record.isAnnounceable(now, nodeId))) {
                  result.add(entry.getKey());
                }
              }
              return result;
            });
    // Decoded outside the store lock, so the WARN below never holds up deposits and fetches.
    List<OhId> result = new ArrayList<>(activeKeys.size());
    int skipped = 0;
    for (String key : activeKeys) {
      try {
        result.add(OhId.fromHex(key));
      } catch (IllegalArgumentException e) {
        skipped++;
      }
    }
    if (skipped > 0) {
      logger.warn("Not announcing {} legacy handle(s) with a non-20-byte oh_id (T129)", skipped);
    }
    return result;
  }

  /**
   * The persisted keys ({@link OhId#toHex()}) of all handles that expired before {@code now} —
   * snapshot, safe to remove while iterating it. Raw keys rather than {@link OhId}s on purpose
   * (T129): a pre-T129 handle with a non-20-byte oh_id cannot be decoded any more, but must still
   * expire together with its mailbox instead of staying in the store forever.
   */
  List<String> expiredKeysBefore(long now) {
    return owner.read(
        () -> {
          List<String> result = new ArrayList<>();
          for (Map.Entry<String, HandleRecord> entry : handles.entrySet()) {
            HandleRecord record = entry.getValue();
            if (record != null && record.getExpiresAtMs() < now) {
              result.add(entry.getKey());
            }
          }
          return result;
        });
  }

  /**
   * Removes the handle only. Package-private on purpose: the mailbox of that handle must be deleted
   * in the same transaction, which is what {@link OutboundStore#removeHandle(OhId)} does. Takes the
   * persisted key ({@link OhId#toHex()}) so the expiry sweep can remove a pre-T129 handle, see
   * {@link #expiredKeysBefore(long)}.
   */
  void remove(String handleKey) {
    owner.tx(
        () -> {
          HandleRecord before = handles.remove(handleKey);
          if (before != null) {
            Source creator = forgetCreator(handleKey);
            owner.change(
                () -> {
                  handles.put(handleKey, before);
                  if (creator != null) {
                    attribute(handleKey, creator);
                  }
                },
                () -> persisted.remove(handleKey),
                () -> {},
                0);
          }
        });
  }

  /**
   * Attributes a handle that has no attribution yet to {@code creator}, see {@link #creatorByKey}.
   */
  private void attribute(String handleKey, Source creator) {
    creatorByKey.put(handleKey, creator);
    createdBySource.merge(creator, 1, Integer::sum);
  }

  /** Drops the attribution of a removed handle, see {@link #creatorByKey}. */
  private Source forgetCreator(String handleKey) {
    Source creator = creatorByKey.remove(handleKey);
    if (creator != null) {
      createdBySource.computeIfPresent(creator, (source, n) -> n > 1 ? n - 1 : null);
    }
    return creator;
  }
}
