package im.redpanda.updater;

import im.redpanda.core.UpdateRecord;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.locks.ReentrantLock;

/**
 * What the exchange of update format v2 remembers for one node, shared by the handlers of all
 * reader threads: per connection and artifact what was sent and what is asked for, and what was
 * last found out about the files. A connection is its socket channel; the entry goes with the
 * channel, so nothing here may refer to a channel or a peer.
 */
public final class UpdateV2State {

  private final Map<SocketChannel, Map<Artifact, Slot>> connections =
      Collections.synchronizedMap(new WeakHashMap<>());

  private final Map<Artifact, Memo<FileVersion, byte[]>> digests = memos();
  private final Map<Artifact, Memo<SignedFileVersion, Boolean>> oldSignatures = memos();

  Slot slot(SocketChannel channel, Artifact artifact) {
    return connections
        .computeIfAbsent(
            channel,
            unused -> {
              Map<Artifact, Slot> slots = new EnumMap<>(Artifact.class);
              for (Artifact each : Artifact.values()) {
                slots.put(each, new Slot());
              }
              return slots;
            })
        .get(artifact);
  }

  /** The digest of the file, computed anew when its modification time or size changes. */
  byte[] digest(Artifact artifact, Path file, Source<byte[]> compute) throws IOException {
    return digests.get(artifact).get(FileVersion.of(file), compute);
  }

  /** Whether the signature is over timestamp and file, computed anew when one of them changes. */
  boolean oldSignature(
      Artifact artifact, Path file, long timestamp, byte[] signature, Source<Boolean> compute)
      throws IOException {
    return oldSignatures
        .get(artifact)
        .get(
            new SignedFileVersion(
                FileVersion.of(file), timestamp, ByteBuffer.wrap(signature.clone())),
            compute);
  }

  private static <K, V> Map<Artifact, Memo<K, V>> memos() {
    Map<Artifact, Memo<K, V>> memos = new EnumMap<>(Artifact.class);
    for (Artifact artifact : Artifact.values()) {
      memos.put(artifact, new Memo<>());
    }
    return memos;
  }

  interface Source<V> {
    V get() throws IOException;
  }

  private record FileVersion(long modified, long size) {
    static FileVersion of(Path file) throws IOException {
      return new FileVersion(Files.getLastModifiedTime(file).toMillis(), Files.size(file));
    }
  }

  private record SignedFileVersion(FileVersion file, long timestamp, ByteBuffer signature) {}

  /**
   * The last result. One computation at a time: each reads a whole artifact, and many connections
   * ask at once after a start.
   */
  private static final class Memo<K, V> {
    private final ReentrantLock lock = new ReentrantLock();
    private K key;
    private V value;

    V get(K wanted, Source<V> compute) throws IOException {
      lock.lock();
      try {
        if (!wanted.equals(key)) {
          value = compute.get();
          key = wanted;
        }
        return value;
      } finally {
        lock.unlock();
      }
    }
  }

  /** A request we sent and have no answer for yet. */
  static final class Pending {
    final UpdateRecord offered;

    /** Released once the answer is installed or refused. */
    final CountDownLatch done = new CountDownLatch(1);

    Pending(UpdateRecord offered) {
      this.offered = offered;
    }
  }

  /** One artifact on one connection. */
  static final class Slot {
    private boolean offerSent;
    private boolean offerInWork;
    private boolean uploading;
    private boolean failed;
    private Pending pending;

    /** True once: we offer an artifact once per connection. */
    synchronized boolean markOfferSent() {
      boolean first = !offerSent;
      offerSent = true;
      return first;
    }

    /**
     * Takes their offer to work on. One at a time, none while a request is unanswered (however long
     * ago its hold time ran out), and none after the connection sent an invalid signature or
     * delivered something else than it was asked for.
     */
    synchronized boolean beginOffer() {
      if (offerInWork || failed || pending != null) {
        return false;
      }
      offerInWork = true;
      return true;
    }

    synchronized void endOffer() {
      offerInWork = false;
    }

    synchronized void await(Pending request) {
      pending = request;
    }

    /** Whether a request for exactly these values is unanswered. */
    synchronized boolean awaits(int profile, long timestamp) {
      return pending != null
          && pending.offered.getRootProfile() == profile
          && pending.offered.getTimestamp() == timestamp;
    }

    /** The request these values answer, no longer pending afterwards; null if there is none. */
    synchronized Pending take(int profile, long timestamp) {
      if (!awaits(profile, timestamp)) {
        return null;
      }
      Pending answered = pending;
      pending = null;
      return answered;
    }

    synchronized void fail() {
      failed = true;
    }

    synchronized boolean beginUpload() {
      if (uploading) {
        return false;
      }
      uploading = true;
      return true;
    }

    synchronized void endUpload() {
      uploading = false;
    }
  }
}
