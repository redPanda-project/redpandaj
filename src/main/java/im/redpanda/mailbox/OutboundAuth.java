package im.redpanda.mailbox;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Utils;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public final class OutboundAuth {

  private static final Logger logger = LogManager.getLogger();

  /**
   * Signing-byte format version (MS03, master spec §8): every Ed25519 signature covers {@code
   * [SIGNING_VERSION_ED25519 | CMD_BYTE | command-specific fields | timestamp | nonce]}. The
   * pre-MS03 v1 format (legacy brainpool ECDSA) carries no version byte: {@code [CMD_BYTE | ...]}.
   * Future algorithm changes bump this byte, so commands can be verified dual-version during a
   * transition instead of a big-bang cutover.
   */
  public static final byte SIGNING_VERSION_ED25519 = 0x02;

  /**
   * Validity window for signed outbound commands (timestamps up to this far in the past OR future
   * are accepted — clock-skew tolerance); also the replay-cache retention time. The cache is not
   * persisted across restarts (accepted residual risk: replay of a command captured within the
   * window during the seconds of a node restart — see sdd02 decision 3). Package-private for tests.
   */
  static final long TIME_WINDOW_MS = 5L * 60L * 1000L;

  /** How often at most {@link #cleanupCache(long)} runs (time-based, not size-triggered). */
  private static final long CLEANUP_INTERVAL_MS = 60_000L;

  /**
   * Maximum replay-cache entries per source (oh_id) within the retention window. When reached,
   * further commands from that source are rejected — never evicted, so flooding one source can
   * neither displace other sources' entries nor reopen the replay window for its own.
   * Package-private for tests.
   */
  static final int MAX_ENTRIES_PER_SOURCE = 1_000;

  /** Safety valve only (forces an early cleanup); not reached in normal operation. */
  private static final int GLOBAL_SAFETY_LIMIT = 100_000;

  /**
   * Minimum time between two "Signature verification error" lines of the same exception class and
   * cause class (T211). Checks of that pair that end in the catch-all in between are counted, and
   * the next emitted line of that pair reports the count. Package-private for tests.
   */
  static final long ERROR_LOG_INTERVAL_MS = 10_000L;

  /**
   * Number of (exception class, cause class) pairs that get a throttle slot of their own; all
   * further pairs share one slot, so the bookkeeping stays bounded. Package-private for tests.
   */
  static final int MAX_THROTTLED_ERROR_CLASSES = 16;

  /** The clock the timestamps of requests are compared with; a test of fixed requests sets it. */
  LongSupplier wallClockMs = System::currentTimeMillis;

  /** Monotonic millisecond clock of the error-line throttle; injectable for tests. */
  private final LongSupplier throttleClockMs;

  /**
   * Throttle slots by (exception class, cause class); at most {@link #MAX_THROTTLED_ERROR_CLASSES}
   * entries. Guarded by {@link #errorThrottlesLock}.
   */
  private final Map<String, ErrorLineThrottle> errorThrottles = new HashMap<>();

  private final Object errorThrottlesLock = new Object();

  /** The slot of every exception class beyond {@link #MAX_THROTTLED_ERROR_CLASSES}. */
  private final ErrorLineThrottle sharedErrorThrottle;

  /** One throttle slot: time of its last emitted line and the lines left out since then. */
  private static final class ErrorLineThrottle {
    private final AtomicLong lastLogMs;
    private final AtomicInteger suppressed = new AtomicInteger();

    private ErrorLineThrottle(long nowMs) {
      // the first line of a slot is never held back
      this.lastLogMs = new AtomicLong(nowMs - ERROR_LOG_INTERVAL_MS);
    }
  }

  // Replay cache: (ohIdHex + "_" + nonceHex) -> command timestamp
  private final ConcurrentHashMap<String, Long> replayCache = new ConcurrentHashMap<>();

  /**
   * Entries per source (key = ohIdHex); rebuilt from scratch on every cleanup. Counters may be off
   * by a few under concurrent verifies — acceptable, the cap is a flood limit, not an exact quota.
   */
  private final ConcurrentHashMap<String, AtomicInteger> entriesPerSource =
      new ConcurrentHashMap<>();

  private final AtomicLong lastCleanupMs = new AtomicLong(0);

  /**
   * Verifies the signatures of the v2 signing-byte format; key and signature lengths are read from
   * it.
   */
  private final Verifier verifier;

  /** Checks with the signature scheme of protocol 23 (Ed25519). */
  public OutboundAuth() {
    this(Protocol23Suites.signature().verifier());
  }

  /** For tests that run the check over another verifier. */
  OutboundAuth(Verifier verifier) {
    this(verifier, () -> System.nanoTime() / 1_000_000L);
  }

  /** For tests that drive the error-line throttle with their own clock (milliseconds). */
  OutboundAuth(LongSupplier throttleClockMs) {
    this(Protocol23Suites.signature().verifier(), throttleClockMs);
  }

  private OutboundAuth(Verifier verifier, LongSupplier throttleClockMs) {
    this.verifier = Objects.requireNonNull(verifier, "verifier");
    this.throttleClockMs = Objects.requireNonNull(throttleClockMs, "throttleClockMs");
    this.sharedErrorThrottle = new ErrorLineThrottle(throttleClockMs.getAsLong());
  }

  public enum AuthResult {
    OK,
    INVALID_SIGNATURE,
    INVALID_TIMESTAMP,
    REPLAY
  }

  /**
   * Verifies a signed outbound command. {@code signingBytes} is the unversioned command body {@code
   * [CMD_BYTE | command-specific fields | timestamp | nonce]}; the version/algorithm prefix
   * required by the v2 (Ed25519) signing-byte format is applied here, in one place for all signed
   * commands (register/fetch/revoke/ackFetch and future ones).
   */
  public AuthResult verify(
      byte[] ohAuthPublicKey,
      byte[] signingBytes,
      byte[] signature,
      long timestampMs,
      OhId ohId,
      byte[] nonce) {
    return verify(
        () -> verifySignature(ohAuthPublicKey, signingBytes, signature), timestampMs, ohId, nonce);
  }

  /**
   * The checks around a signature, the same on both protocols.
   *
   * @param signed whether the request carries a valid signature; asked only for a fresh one
   */
  AuthResult verify(BooleanSupplier signed, long timestampMs, OhId ohId, byte[] nonce) {
    // 1. Check Timestamp
    long now = wallClockMs.getAsLong();
    if (Math.abs(now - timestampMs) > TIME_WINDOW_MS) {
      logger.warn("OutboundAuth: Invalid timestamp. Client: {}, Server: {}", timestampMs, now);
      return AuthResult.INVALID_TIMESTAMP;
    }

    // 2. Check Replay — fast path only; the authoritative, race-free check is the putIfAbsent
    // below (two threads passing containsKey concurrently must not both get accepted)
    String ohIdHex = ohId.toHex();
    String replayKey = ohIdHex + "_" + Utils.bytesToHexString(nonce);
    if (replayCache.containsKey(replayKey)) {
      logger.warn("OutboundAuth: Replay detected for key {}", replayKey);
      return AuthResult.REPLAY;
    }

    // 3. Verify Signature
    if (!signed.getAsBoolean()) {
      return AuthResult.INVALID_SIGNATURE;
    }

    // Time-based cleanup, at most once per interval; the CAS keeps concurrent verifies from
    // cleaning up in parallel. Runs before the cap check so a capped source recovers as soon as
    // its entries have expired.
    long last = lastCleanupMs.get();
    if ((now - last > CLEANUP_INTERVAL_MS || replayCache.size() > GLOBAL_SAFETY_LIMIT)
        && lastCleanupMs.compareAndSet(last, now)) {
      cleanupCache(now);
    }

    // Per-source cap: reject, never evict (evicting would reopen the replay window — an attacker
    // could flood until an earlier command of his is displaced and then replay it). With no free
    // slot the nonce cannot be recorded, so freshness cannot be guaranteed -> REPLAY.
    AtomicInteger sourceCount = entriesPerSource.computeIfAbsent(ohIdHex, k -> new AtomicInteger());
    if (sourceCount.get() >= MAX_ENTRIES_PER_SOURCE) {
      logger.warn("OutboundAuth: per-source replay-cache cap reached for {}, rejecting", ohIdHex);
      return AuthResult.REPLAY;
    }
    sourceCount.incrementAndGet();

    // Auth successful -> record the nonce atomically; putIfAbsent guarantees at most one caller
    // ever gets OK for a given (ohId, nonce), even if both raced past the containsKey above
    if (replayCache.putIfAbsent(replayKey, timestampMs) != null) {
      sourceCount.decrementAndGet();
      logger.warn("OutboundAuth: Replay detected for key {}", replayKey);
      return AuthResult.REPLAY;
    }

    return AuthResult.OK;
  }

  /**
   * Whether {@code signature} is the owner signature of {@code publicKey} (see {@link OwnerProof});
   * never throws for bad input.
   */
  static boolean isOwnerSignature(
      byte[] publicKey, OhId ohId, KademliaId nodeId, long expiresAtMs, byte[] signature) {
    Verifier scheme = Protocol23Suites.signature().verifier();
    if (publicKey.length != scheme.publicKeyLength()) {
      return false;
    }
    try {
      return scheme.verify(
          scheme.publicKey(publicKey),
          OwnerProof.signingBytes(ohId, nodeId, expiresAtMs),
          signature);
    } catch (InvalidKeyException e) {
      return false;
    }
  }

  /** The owner proof of one announce record, under a fresh random nonce. */
  static byte[] sealOwnerProof(OhId ohId, OwnerProof.Content content) {
    int nonceLength = Protocol23Suites.onion().aead().nonceLength();
    return sealOwnerProof(ohId, content, SecureRandoms.randomBytes(nonceLength));
  }

  /** {@code nonce || ciphertext || tag} under a given nonce, for the test vectors. */
  static byte[] sealOwnerProof(OhId ohId, OwnerProof.Content content, byte[] nonce) {
    Aead aead = Protocol23Suites.onion().aead();
    try {
      byte[] sealed = aead.seal(OwnerProof.key(ohId), nonce, OwnerProof.plaintext(content), null);
      return ByteBuffer.allocate(nonce.length + sealed.length).put(nonce).put(sealed).array();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("could not seal the owner proof", e);
    }
  }

  /** The content of an owner proof, or {@code null} if it does not decrypt under oh_id. */
  static OwnerProof.Content openOwnerProof(OhId ohId, byte[] proof) {
    Aead aead = Protocol23Suites.onion().aead();
    Verifier scheme = Protocol23Suites.signature().verifier();
    int plaintextLength = scheme.publicKeyLength() + Long.BYTES + scheme.signatureLength();
    if (proof.length != aead.nonceLength() + plaintextLength + aead.tagLength()) {
      return null;
    }
    byte[] nonce = Arrays.copyOf(proof, aead.nonceLength());
    byte[] sealed = Arrays.copyOfRange(proof, nonce.length, proof.length);
    try {
      return OwnerProof.parse(
          aead.open(OwnerProof.key(ohId), nonce, sealed, null),
          scheme.publicKeyLength(),
          scheme.signatureLength());
    } catch (GeneralSecurityException e) {
      return null;
    }
  }

  /**
   * Removes entries whose timestamp lies outside the ±{@link #TIME_WINDOW_MS} window around {@code
   * now} — past or future, matching the clock-skew semantics of the timestamp check — and rebuilds
   * the per-source counters from the remaining entries. Triggered from {@link #verify} at most once
   * per {@link #CLEANUP_INTERVAL_MS} (or early via {@link #GLOBAL_SAFETY_LIMIT}). The rebuild is
   * O(n) once per interval — deliberately simpler than incremental bookkeeping, and empty sources
   * disappear automatically. Package-private for tests.
   */
  void cleanupCache(long now) {
    replayCache.entrySet().removeIf(entry -> Math.abs(now - entry.getValue()) > TIME_WINDOW_MS);
    entriesPerSource.clear();
    for (String key : replayCache.keySet()) {
      String source = key.substring(0, key.indexOf('_'));
      entriesPerSource.computeIfAbsent(source, k -> new AtomicInteger()).incrementAndGet();
    }
  }

  /**
   * Verifies an Ed25519 signature (32-byte verify key, 64-byte signature, MS03 format) over the
   * versioned bytes {@code [0x02 | signingBytes]}. Any other public key length is rejected — the
   * pre-MS03 brainpool ECDSA fallback (65-byte key, unversioned v1 bytes) was removed together with
   * protocol-v22 support (sdd02 phase 2).
   */
  boolean verifySignature(byte[] ohAuthPublicKey, byte[] signingBytes, byte[] signature) {
    try {
      if (ohAuthPublicKey.length == verifier.publicKeyLength()) {
        // Ed25519: clients send only the 32-byte verify key as oh_auth_public_key. Decoded before
        // the signature is looked at: a key that is no valid encoding ends in the catch below.
        PublicKey verifyKey = verifier.publicKey(ohAuthPublicKey);
        if (signature == null || signature.length != verifier.signatureLength()) {
          logger.warn("OutboundAuth: invalid Ed25519 signature length");
          return false;
        }
        // v2 signing-byte format: 1-byte version/algorithm prefix before CMD_BYTE
        byte[] versioned = new byte[1 + signingBytes.length];
        versioned[0] = SIGNING_VERSION_ED25519;
        System.arraycopy(signingBytes, 0, versioned, 1, signingBytes.length);
        if (!verifier.verify(verifyKey, versioned, signature)) {
          logger.warn("OutboundAuth: Ed25519 signature verification failed");
          return false;
        }
        return true;
      }

      logger.warn("OutboundAuth: unsupported public key length {} bytes", ohAuthPublicKey.length);
      return false;
    } catch (Exception e) {
      logVerificationError(e);
      return false;
    }
  }

  /**
   * Logs the catch-all case of {@link #verifySignature}: the exception class and message and those
   * of its cause, at most once per {@link #ERROR_LOG_INTERVAL_MS} per (exception class, cause
   * class); lines left out in between are counted and reported with the next emitted line of that
   * pair. The cause matters because a verifier wraps any failure of its library in an {@link
   * InvalidKeyException}: keyed by the cause, such a failure is not held back by a stream of junk
   * keys. The expected input error (a key that does not decode, {@link InvalidKeyException}) is
   * logged without a stack trace; any other class carries its stack trace. Lines are only ever
   * dropped, never delayed, and the outcome of the check does not depend on the throttle.
   */
  private void logVerificationError(Exception e) {
    long now = throttleClockMs.getAsLong();
    Throwable cause = e.getCause();
    // the slot key: exception class and cause class
    String kind =
        e.getClass().getName() + (cause == null ? "" : " / " + cause.getClass().getName());
    ErrorLineThrottle slot = errorThrottleFor(kind, now);
    long last = slot.lastLogMs.get();
    if (now - last >= ERROR_LOG_INTERVAL_MS && slot.lastLogMs.compareAndSet(last, now)) {
      String line =
          "OutboundAuth: Signature verification error: {} ({} suppressed since the previous line)";
      String description = cause == null ? String.valueOf(e) : e + " (cause: " + cause + ")";
      int suppressed = slot.suppressed.getAndSet(0);
      if (e instanceof InvalidKeyException) {
        logger.warn(line, description, suppressed);
      } else {
        logger.warn(line, description, suppressed, e);
      }
    } else {
      slot.suppressed.incrementAndGet();
    }
  }

  /**
   * The slot of {@code kind} (exception class and cause class): its own while fewer than {@link
   * #MAX_THROTTLED_ERROR_CLASSES} pairs have one, otherwise the shared slot. Lookup and insertion
   * run under one lock, so the bound is exact; only the catch-all path takes it.
   */
  private ErrorLineThrottle errorThrottleFor(String kind, long nowMs) {
    synchronized (errorThrottlesLock) {
      ErrorLineThrottle slot = errorThrottles.get(kind);
      if (slot == null) {
        if (errorThrottles.size() >= MAX_THROTTLED_ERROR_CLASSES) {
          return sharedErrorThrottle;
        }
        slot = new ErrorLineThrottle(nowMs);
        errorThrottles.put(kind, slot);
      }
      return slot;
    }
  }
}
