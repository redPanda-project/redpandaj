/*
 * To change this template, choose Tools | Templates
 * and open the template in the editor.
 */
package im.redpanda.transport;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Log;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.routing.graph.Node;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import lombok.Getter;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * One connection to one remote node — the aggregate root of the transport context (DDD review
 * §3/§6, N-TRANSPORT).
 *
 * <h2>Write path (T115)</h2>
 *
 * <p>The write buffers and the lock that owns them are internal to this package. Everything outside
 * {@code im.redpanda.core} queues bytes through the small frame API — {@link
 * #enqueueCommand(byte)}, {@link #enqueueFrame(byte, byte[])}, {@link #tryEnqueueFrame(byte,
 * byte[], long, TimeUnit)} and {@link #enqueueGrowingFrame(ByteBuffer)} (plus the package-private
 * {@link #writeBufferLocked(int, Consumer)} for the two frames that are not length-prefixed) — all
 * of which take {@link #writeBufferLock} themselves, re-read and null-check {@code writeBuffer}
 * under it, release it in a {@code finally} and then register the peer for writing.
 *
 * <p>That contract used to be a convention repeated at ~15 call sites in the routing, mailbox, DHT
 * and updater code ("lock, re-read the field, null-check, unlock in a finally"), and several sites
 * got a part of it wrong: missing {@code finally} (leaving {@code writeBufferLock} held forever
 * after an NPE, bug hunt L4), a missing null re-read (TD008/REDPANDAJ-2EJ) or a buffer replacement
 * done from outside the class ({@code InboundCommandProcessor.appendToWriteBuffer}). The lock
 * discipline now lives in exactly one place: here.
 *
 * @author rflohr
 */
public class Peer implements Comparable<Peer> {

  private static final Logger logger = LogManager.getLogger();

  /** At most one warning about dropped frames per peer in this time. */
  private static final long DROP_WARNING_NANOS = TimeUnit.MINUTES.toNanos(1);

  /** Spare room of a grown write buffer, so every grown one is larger than this. */
  private static final int GROWTH_HEADROOM_BYTES = 1024 * 1024 * 10;

  /** Minimum time between two warnings about an exceeded size limit, over all peers. */
  private static final long LIMIT_WARNING_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(10);

  static final AtomicLong lastLimitWarning =
      new AtomicLong(System.nanoTime() - LIMIT_WARNING_INTERVAL_NANOS);

  private Node node;
  String ip;
  int port;
  int connectAble = 0;

  private boolean lightClient = false;

  int retries = 0;
  @Getter private long lastPongReceived = 0;
  int cnt = 0;
  long connectedSince = 0;
  private NodeId nodeId;
  // volatile: readConnection()'s stale-connection guards compare these lock-free against a
  // captured reference while setupConnectionForPeer() swaps them under writeBufferLock — without
  // volatile the JMM permits a stale read, making a guard misfire and tear down the fresh
  // replacement connection (REDPANDAJ-2EF review finding).
  private volatile SocketChannel socketChannel;
  ByteBuffer readBuffer;
  ByteBuffer writeBuffer;
  volatile SelectionKey selectionKey;

  /** The lock of the selector of {@link #selectionKey}, which belongs to the node. */
  private volatile ReentrantLock selectorLock;

  // volatile for the same reason as socketChannel/selectionKey above: this flag is written by the
  // selector thread inside setupConnectionForPeer()'s swap and read lock-free by the outbound
  // thread's dial guards and by ConnectionHandler.finishedReadingPeer(), whose "is this cancelled
  // key still the peer's current one" check would otherwise rest on field-ordering convention
  // rather than on the memory model.
  private volatile boolean connected = false;
  boolean isConnecting;

  /**
   * The address of a connection as this node knows it: the ip of the socket, with the port we
   * dialled or, of an incoming connection, the port the other side announced.
   */
  public record ConnectionAddress(String ip, int port) {}

  // of the current connection, null without one; ip and port above may belong to an earlier one
  private volatile ConnectionAddress connectionAddress;

  /**
   * The protocol-24 link this peer was dialled with, from the dial until it closes; written under
   * {@link #writeBufferLock}. It blocks another dial of this address and says nothing about {@link
   * #nodeId}: a peer with such a link is not {@link #isConnected() connected}.
   */
  volatile LinkV24 linkV24;

  /** How long the node found at an address is taken to be there without a new authentication. */
  private static final long FINGERPRINT_V24_NANOS = TimeUnit.HOURS.toNanos(1);

  /**
   * The node last authenticated at this address over protocol 24, or null. In memory only; see
   * {@link #nodeAtAddressV24}.
   */
  volatile Fingerprint fingerprintV24;

  /** When that was, on the clock of the links; written before {@link #fingerprintV24}. */
  private volatile long fingerprintV24Nanos;

  /**
   * The node the peers file of the last run names at this address, or null once one was
   * authenticated here. Proves nothing and plays no part in peer lists: it keeps the address in the
   * file until then, and the choice of neighbours takes it for the node found there.
   */
  volatile Fingerprint savedFingerprintV24;

  /** When this address was taken from the peers file, on the clock of the links; null if not. */
  private volatile Long restoredV24Nanos;

  /**
   * The node that has connected to this one and named this address as its own, or null. A claim: it
   * is passed on in peer lists while no node was authenticated here. For the choice of neighbours
   * it can only add the address to those dialled.
   */
  volatile Fingerprint claimedFingerprintV24;

  /** When the claim of an inbound node made this an address, as a running number; 0 if none did. */
  volatile long claimOrderV24;

  /** The node whose peer list this address was read from, or null. */
  volatile Fingerprint namedByV24;

  /**
   * The node a list has named at this merely named address: a hint for which addresses are dialled
   * and in which order, never a proof, not stored and not passed on.
   */
  volatile Fingerprint hintedFingerprintV24;

  /** When this address was last dialled with its retries used up, on the clock of the links. */
  volatile Long usedUpDialV24Nanos;

  /** This address has answered once: a dial back has connected, or a handshake has reached it. */
  volatile boolean answeredV24;

  /** Set when the address is removed from a full list: it is not dialled any more. */
  volatile boolean droppedV24;

  /** How long after its last established link a peer is not removed for its retries. */
  private static final long KEPT_AFTER_LINK_V24_NANOS = TimeUnit.HOURS.toNanos(1);

  /**
   * When an established protocol-24 link of this peer last ended or was last seen alive, on the
   * clock of the links, or null if never. In memory only.
   */
  private volatile Long linkedV24Nanos;

  /**
   * The attempts counted when a protocol-24 dial was last found at fault; 0 if never or faded, see
   * {@link #linkEndedV24} and {@link #fadeFaultsV24}.
   */
  volatile int faultAttempts;

  private volatile long faultNanos;

  /** A link without a fault that lived this long lets the faults counted before it fade. */
  private static final long FAULTS_FADE_AFTER_LINK_NANOS = TimeUnit.HOURS.toNanos(1);

  /** How long after the last fault the faults fade without such a link. */
  private static final long FAULTS_FADE_AFTER_NANOS = TimeUnit.HOURS.toNanos(24);

  long lastPinged = 0;
  double ping = 0;
  private boolean authed = false;
  ByteBuffer writeBufferCrypted;
  final ReentrantLock writeBufferLock = new ReentrantLock();
  ArrayList<Integer> removedSendMessages = new ArrayList<>();
  byte lastCommand;

  /**
   * The open requests for update content of one kind: how many are unanswered, and the time ({@link
   * System#nanoTime()}) until which this node waits for them. It outlives the connection: a sender
   * may queue its answer into the next one.
   */
  private record ContentWait(long deadline, int open) {
    long leftNanos() {
      // a difference, so that an overflow of the clock does not matter
      return Math.max(0, deadline - System.nanoTime());
    }
  }

  // jar and apk; written under writeBufferLock, {@code null} while nothing is open
  private volatile ContentWait jarContentWait;
  private volatile ContentWait apkContentWait;

  long sendBytes = 0;
  long receivedBytes = 0;

  // Frames dropped for lack of room since the last warning about it, and when that was (null:
  // never). Both guarded by writeBufferLock and kept across connections of this peer.
  private int droppedFrames;
  private Long droppedWarnedNanos;

  /** The clock of that warning; replaced by tests. */
  LongSupplier nanoClock = System::nanoTime;

  private record DropWarning(int frames, int length, int room) {}

  /** How long a connection has to be up before DHT searches and stores use it. */
  private static final long INTEGRATION_DELAY_MS = 2_000;

  /** The size of each of the two write buffers of a connection. */
  static final int WRITE_BUFFER_BYTES = 300 * 1024;

  /**
   * Items go into a FETCH_RES up to this length. The write buffer (protocol 23) and the frame limit
   * (protocol 24) leave room above it.
   */
  private static final int FETCH_RESPONSE_BYTES = 128 * 1024;

  /** Command byte and length before the payload of a frame. */
  private static final int FRAME_HEADER_BYTES = 1 + Integer.BYTES;

  // new variables since redpanda2.0
  private PeerChiperStreams peerChiperStreams;

  public Peer(String ip, int port) {
    this.ip = ip;
    this.port = port;
  }

  public Peer(String ip, int port, NodeId id) {
    this.ip = ip;
    this.port = port;
    this.nodeId = id;
  }

  /**
   * Set the nodeId of this Peer, does not check the consitency with the KademliaId.
   *
   * @param nodeId
   */
  public void setNodeId(NodeId nodeId) {
    this.nodeId = nodeId;
  }

  public NodeId getNodeId() {
    return nodeId;
  }

  public void clearNode() {
    this.node = null;
  }

  public void setNode(Node node) {

    if (this.nodeId != null && !this.nodeId.equals(node.getNodeId())) {
      System.out.println(
          "set wrong node to peer, panic: %s - %s".formatted(this.nodeId, node.getNodeId()));
    }

    this.node = node;
  }

  public Node getNode() {
    if (!isAuthed() || !connected) {
      return null;
    }
    return node;
  }

  public KademliaId getKademliaId() {
    if (getNodeId() == null) {
      return null;
    }
    return getNodeId().getKademliaId();
  }

  public boolean equalsIpAndPort(Object obj) {

    if (obj instanceof Peer n2) {

      return ip.equals(n2.ip) && port == n2.port;

    } else {
      return false;
    }
  }

  public boolean equalsNodeId(Object obj) {

    if (obj instanceof Peer n2) {

      if (getNodeId() == null
          || getNodeId().getKademliaId() == null
          || n2.getNodeId() == null
          || n2.getNodeId().getKademliaId() == null) {
        return false;
      }

      return getNodeId().getKademliaId().equals(n2.getNodeId().getKademliaId());
    } else {
      return false;
    }
  }

  public boolean equalsInstance(Object obj) {
    return super.equals(obj);
  }

  public long getLastAnswered() {
    return System.currentTimeMillis() - lastPongReceived;
  }

  /**
   * One row of the {@code peers} console table, formatted exactly as {@code ListenConsole} used to
   * format it inline.
   *
   * <p>The formatting lives here because the row is built from eight package-private fields ({@code
   * ip}, {@code port}, {@code writeBufferCrypted}, {@code retries}, {@code ping}, {@code
   * sendBytes}, {@code receivedBytes}, {@code removedSendMessages}). When the console moved into
   * the ops context (T118) the alternative would have been to make all eight public again, undoing
   * T115. Reads are unsynchronised, exactly as they were in the console -- this is a diagnostic
   * snapshot, not a consistent one.
   *
   * @return the row including its trailing newline
   */
  public String consoleStatusRow() {
    long lastPongReceivedAt = getLastPongReceived();
    String lastPong =
        lastPongReceivedAt != 0 ? "" + (System.currentTimeMillis() - lastPongReceivedAt) : "-";
    String nodeIdText =
        getNodeId() == null ? "-" : getNodeId().getKademliaId().toString().substring(0, 10);
    return String.format(
        "%40s %18s %12s %12s %7d %8s %10s %10d %10d %10d\n",
        "[" + ip + "]:" + port,
        nodeIdText,
        lastPong,
        "" + isConnected() + "/" + (isAuthed() && writeBufferCrypted != null),
        retries,
        Math.round(ping * 100) / 100.,
        "-",
        sendBytes,
        receivedBytes,
        removedSendMessages.size());
  }

  public boolean isConnected() {
    return connected;
  }

  /** {@code null} without an established connection. */
  public ConnectionAddress getConnectionAddress() {
    return connectionAddress;
  }

  public void setConnected(boolean connected) {
    this.connected = connected;
  }

  @Override
  public int compareTo(Peer o) {
    return o.getPriority() - getPriority();
  }

  public int getPriority() {

    int score = 0;

    if (connected) {
      score += 2000;
    }

    if (getNodeId() == null) {
      score -= 1000;
    }

    if (ip != null && ip.contains(":")) {
      score += 50;
    }

    score += -retries * 200;

    if (node != null) {
      score += 5000;

      score -= node.getGmTestsFailed() * 3;
      score += node.getGmTestsSuccessful() * 5;
    }

    return score;
  }

  public SocketChannel getSocketChannel() {
    return socketChannel;
  }

  public void setSocketChannel(SocketChannel socketChannel) {
    this.socketChannel = socketChannel;
  }

  /** A dial of this address has authenticated this node. */
  void authenticatedV24(Fingerprint node, long now) {
    fingerprintV24Nanos = now;
    fingerprintV24 = node;
    savedFingerprintV24 = null;
    hintedFingerprintV24 = null;
    answeredV24 = true;
  }

  /** A list has named this node here; only a merely named address keeps that. */
  void hintedV24(Fingerprint node) {
    if (namedByV24 != null && fingerprintV24 == null && hintedFingerprintV24 == null) {
      hintedFingerprintV24 = node;
    }
  }

  /**
   * The node at this address, or null if that is not known: the one of the established link of this
   * peer, or one authenticated here less than an hour ago. While a link to it stands, this peer is
   * not dialled; after that hour it is, since another node may have taken the address over.
   */
  Fingerprint nodeAtAddressV24(long now) {
    Fingerprint node = fingerprintV24;
    if (hasEstablishedLinkV24() || now - fingerprintV24Nanos < FINGERPRINT_V24_NANOS) {
      return node;
    }
    return null;
  }

  /** An established link of this peer ends now, or the node at this address has a live one. */
  void linkedV24(long now) {
    linkedV24Nanos = now;
  }

  /** A dial was found at fault with these attempts counted, on the clock of the links. */
  void foundAtFaultV24(int attempts, long now) {
    faultNanos = now;
    faultAttempts = attempts;
  }

  /** An established link of this peer without a fault ends; another node may be here by now. */
  void linkEndedV24(long lived) {
    if (lived >= FAULTS_FADE_AFTER_LINK_NANOS) {
      faultAttempts = 0;
    }
  }

  /** Called before a dial. */
  void fadeFaultsV24(long now) {
    if (faultAttempts > 0 && now - faultNanos >= FAULTS_FADE_AFTER_NANOS) {
      faultAttempts = 0;
    }
  }

  /** Takes back what {@link #linkedV24} has noted. */
  void forgetLinkedV24() {
    linkedV24Nanos = null;
    restoredV24Nanos = null;
  }

  /**
   * Whether {@link #linkedV24} was called less than an hour ago: an outage of the network must not
   * remove a peer from the list.
   */
  boolean wasLinkedV24Recently(long now) {
    Long last = linkedV24Nanos;
    return last != null && now - last < KEPT_AFTER_LINK_V24_NANOS;
  }

  /**
   * Takes over an address of the peers file, which names {@code node} there; null for an entry of
   * protocol 23.
   */
  void restoredV24(Fingerprint node, long now) {
    restoredV24Nanos = now;
    savedFingerprintV24 = node;
  }

  /**
   * Whether this address was taken from the peers file less than an hour ago: other nodes may be
   * restarting too, so failed dials do not remove it yet.
   */
  boolean wasRestoredV24Recently(long now) {
    Long since = restoredV24Nanos;
    return since != null && now - since < KEPT_AFTER_LINK_V24_NANOS;
  }

  boolean hasEstablishedLinkV24() {
    LinkV24 link = linkV24;
    return link != null && link.isEstablished();
  }

  /**
   * Disconnects only if {@code channel} is still this peer's channel. The check and the disconnect
   * run under {@link #writeBufferLock}, so a connection swapped in meanwhile is not closed.
   */
  void disconnectIfCurrent(SocketChannel channel, String reason) {
    writeBufferLock.lock();
    try {
      if (socketChannel == channel) {
        disconnect(reason);
      }
    } finally {
      writeBufferLock.unlock();
    }
  }

  public void disconnect(String reason) {

    clearNode();
    isConnecting = false;
    authed = false;
    connectedSince = 0;

    // Was previously `tryLock(2, SECONDS)` with the return value ignored: on a timeout the
    // readBuffer/writeBuffer fields below were still touched and the buffer returned to the pool
    // without actually holding the lock, racing a concurrent decryptInputData()/readConnection()
    // that *does* hold it — the same double-return / invalid-buffer-state class as
    // REDPANDAJ-2E8/2ED. None of the sections writeBufferLock guards in this class do blocking
    // I/O (buffer allocation/copy/decrypt only), so blocking here is bounded and safe.
    writeBufferLock.lock();
    try {
      Log.put("DISCONNECT: " + reason, 100);

      setConnected(false);
      connectionAddress = null;

      LinkV24 link = linkV24;
      if (link != null) {
        linkV24 = null;
        link.close(reason);
      }

      if (selectionKey != null) {
        selectionKey.cancel();
      }
      if (socketChannel != null) {
        if (socketChannel.isOpen()) {
          try {
            socketChannel.configureBlocking(false); // ToDo: hack
          } catch (IOException ignored) {
          }
        }

        try {
          socketChannel.close();
        } catch (IOException e) {
          e.printStackTrace();
        }
      }

      if (readBuffer != null) {
        ByteBuffer buff = readBuffer;
        readBuffer = null;
        buff.position(0);
        buff.limit(buff.capacity());
        ByteBufferPool.returnObject(buff);
      }

      writeBuffer = null;
      writeBufferCrypted = null;
      skippedFrame = null;
    } finally {
      writeBufferLock.unlock();
    }
  }

  /** Disconnects a peer because of a size limit, see {@link #logLimit}. */
  public void disconnectForLimit(String reason) {
    disconnectForLimit(null, reason);
  }

  /**
   * @param readFrom the connection the limit was exceeded on; only that one is closed. {@code null}
   *     for the current one.
   */
  void disconnectForLimit(SocketChannel readFrom, String reason) {
    logLimit("disconnecting", reason);
    if (readFrom == null) {
      disconnect(reason);
    } else {
      disconnectIfCurrent(readFrom, reason);
    }
  }

  /** What is left of a frame that is skipped, on the connection it arrives on. */
  private record SkippedFrame(SocketChannel connection, int bytes) {}

  private volatile SkippedFrame skippedFrame;

  /** Drops the next bytes that arrive on the connection, as they are the rest of a frame. */
  void skipNext(int bytes, SocketChannel readFrom) {
    writeBufferLock.lock();
    try {
      if (readFrom == null || readFrom == getSocketChannel()) {
        skippedFrame = new SkippedFrame(readFrom, bytes);
      }
    } finally {
      writeBufferLock.unlock();
    }
  }

  /** Moves the buffer behind what {@link #skipNext} has left to drop of it. */
  void skipRestOfFrame(ByteBuffer readBuffer, SocketChannel readFrom) {
    if (skippedFrame == null) {
      return;
    }
    writeBufferLock.lock();
    try {
      SkippedFrame skipped = skippedFrame;
      if (skipped == null || skipped.connection() != readFrom) {
        return;
      }
      int here = Math.min(skipped.bytes(), readBuffer.remaining());
      readBuffer.position(readBuffer.position() + here);
      skippedFrame =
          here == skipped.bytes() ? null : new SkippedFrame(readFrom, skipped.bytes() - here);
    } finally {
      writeBufferLock.unlock();
    }
  }

  /** Logs that a size limit was exceeded: one warning every ten seconds, otherwise at debug. */
  public void logLimit(String action, String reason) {
    long now = System.nanoTime();
    long last = lastLimitWarning.get();
    Level level =
        now - last >= LIMIT_WARNING_INTERVAL_NANOS && lastLimitWarning.compareAndSet(last, now)
            ? Level.WARN
            : Level.DEBUG;
    logger.log(level, "{} {}: {}", action, this, reason);
  }

  /**
   * Queues the request for update content and, in the same step under the write buffer lock, starts
   * the wait for the answer. A peer that disconnected meanwhile gets neither.
   *
   * @param answerCommand {@link Command#UPDATE_ANSWER_CONTENT} or {@link
   *     Command#ANDROID_UPDATE_ANSWER_CONTENT}
   * @return {@code true} if the request was queued, {@code false} if the peer is gone or its write
   *     buffer is full
   */
  public boolean enqueueUpdateContentRequest(
      byte requestCommand, byte answerCommand, long waitNanos) {
    // without room for the request the writer does not run and no wait starts
    return writeBufferLocked(
        1,
        buffer -> {
          buffer.put(requestCommand);
          ContentWait old = contentWait(answerCommand);
          int open = old == null || old.leftNanos() == 0 ? 1 : old.open() + 1;
          setContentWait(answerCommand, new ContentWait(System.nanoTime() + waitNanos, open));
        });
  }

  /**
   * One content of {@code answerCommand} has arrived. The wait ends with the last open request: a
   * node may ask twice, and an older node answers both.
   */
  public void stopAwaitingUpdateContent(byte answerCommand) {
    writeBufferLock.lock();
    try {
      ContentWait old = contentWait(answerCommand);
      if (old != null) {
        setContentWait(
            answerCommand, old.open() > 1 ? new ContentWait(old.deadline(), old.open() - 1) : null);
      }
    } finally {
      writeBufferLock.unlock();
    }
  }

  private ContentWait contentWait(byte answerCommand) {
    return answerCommand == Command.UPDATE_ANSWER_CONTENT ? jarContentWait : apkContentWait;
  }

  private void setContentWait(byte answerCommand, ContentWait wait) {
    if (answerCommand == Command.UPDATE_ANSWER_CONTENT) {
      jarContentWait = wait;
    } else {
      apkContentWait = wait;
    }
  }

  /**
   * How long this node still waits for the update content of {@code answerCommand}, in nanoseconds;
   * 0 if it does not wait.
   */
  public long updateContentWaitLeftNanos(byte answerCommand) {
    ContentWait wait = contentWait(answerCommand);
    return wait == null ? 0 : wait.leftNanos();
  }

  /** Whether this node asked this peer for the update content of {@code answerCommand}. */
  public boolean isAwaitingUpdateContent(byte answerCommand) {
    return updateContentWaitLeftNanos(answerCommand) > 0;
  }

  public void sendPing() {

    if (System.currentTimeMillis() - lastPinged < 1000) {
      return;
    }

    if (getSelectionKey() == null) {
      setConnected(false);
      return;
    }
    if (selectorClosed(getSelectionKey())) {
      return;
    }
    if (!getSelectionKey().isValid()) {
      System.out.println("selectionkey invalid11!");
      setConnected(false);
      return;
    }

    lastPinged = System.currentTimeMillis();

    if (writeBufferLock.tryLock()) {
      try {
        // Re-read (and check) writeBuffer under the lock: disconnect() nulls it under this same
        // lock, so checking it before acquiring the lock leaves a window in which the field turns
        // null between the check and the tryLock() succeeding, NPE-ing on writeBuffer.remaining()
        // below (REDPANDAJ-TD008).
        ByteBuffer buffer = writeBuffer;
        if (buffer == null) {
          setConnected(false);
        } else if (buffer.remaining() > 0) {
          // remaining(), not capacity(): capacity is the fixed 300 KiB allocation size and is
          // never 0, so the old capacity() check never actually skipped a full buffer — a put()
          // on a genuinely full buffer would have thrown BufferOverflowException instead (Copilot
          // review finding on this PR). remaining() is the free-space check the "buffer has
          // content" log message below always intended.
          buffer.put(Command.PING);
          Log.put("pinged...", 100);
        } else {
          Log.put("didnt ping, buffer has content...", 100);
        }
      } finally {
        writeBufferLock.unlock();
      }
    } else {
      Log.put("Could not lock for ping!", 50);
    }

    setWriteBufferFilled();
  }

  public SelectionKey getSelectionKey() {
    return selectionKey;
  }

  public void setSelectionKey(SelectionKey selectionKey, ReentrantLock selectorLock) {
    this.selectorLock = selectorLock;
    this.selectionKey = selectionKey;
  }

  /** Whether the node has ended and closed the selector of {@code key}. */
  private static boolean selectorClosed(SelectionKey key) {
    Selector selector = key.selector();
    return selector != null && !selector.isOpen();
  }

  public boolean setWriteBufferFilled() {

    if (!isConnected()) {
      return false;
    }

    if (writeBuffer == null) {
      return false;
    }

    SelectionKey key = getSelectionKey();
    if (key == null) {
      return false;
    }

    if (key.isValid()) {
      ReentrantLock selectorLock = this.selectorLock;
      selectorLock.lock();
      try {
        key.selector().wakeup();
        key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
        return true;
      } catch (CancelledKeyException e) {
        if (!selectorClosed(key)) {
          System.out.println("cancelled key exception");
        }
      } finally {
        selectorLock.unlock();
      }
    } else if (!selectorClosed(key)) {
      System.out.println("key is not valid");
      disconnect("key is not valid");
    }
    return false;
  }

  public void encrypteOutputdata() {

    writeBufferLock.lock();
    try {

      if (writeBuffer == null) {
        return;
      }

      writeBuffer.flip();
      int remaining = writeBuffer.remaining();

      if (remaining == 0) {
        writeBuffer.compact();
        return;
      }

      // writebuffer in read, writeBufferCrypted in write mode
      getPeerChiperStreams().encrypt(writeBuffer, writeBufferCrypted);

      writeBuffer.compact();
    } finally {
      writeBufferLock.unlock();
    }
  }

  public int decryptInputData(ByteBuffer byteBufferToDecrypt) throws PeerProtocolException {

    writeBufferLock.lock();
    try {

      byteBufferToDecrypt.flip();
      int remaining = byteBufferToDecrypt.remaining();

      if (remaining == 0) {
        byteBufferToDecrypt.compact();
        return 0;
      }

      // framed streams may release previously buffered frame bytes in this round as well
      int maxPlaintext = remaining + getPeerChiperStreams().pendingDecryptBytes();

      if (readBuffer.remaining() < maxPlaintext) {
        int newSize = Math.min(readBuffer.position() + maxPlaintext + 1024, 1024 * 1024 * 60);
        if (newSize == readBuffer.remaining()) {
          throw new PeerProtocolException(
              "buffer could not be increased, size is %s ".formatted(newSize));
        }
        Log.put("get new readBuffer with size: %s".formatted(newSize), 5);
        ByteBuffer newBuffer = ByteBufferPool.borrowObject(newSize);
        if (newBuffer == null) {
          // TD186: borrowObject returns null when the pool cannot hand out a buffer at all.
          // The arraycopy below dereferenced it right away, so an exhausted pool became an NPE
          // out of the read path instead of a protocol failure the caller already handles by
          // dropping the connection. The old buffer is untouched, so nothing leaks here.
          throw new PeerProtocolException(
              "no buffer of size %s available to grow the read buffer".formatted(newSize));
        }

        System.arraycopy(readBuffer.array(), 0, newBuffer.array(), 0, readBuffer.array().length);
        newBuffer.position(readBuffer.position());
        readBuffer.compact();
        readBuffer.position(0);
        ByteBufferPool.returnObject(readBuffer);
        readBuffer = newBuffer;
      }

      getPeerChiperStreams().decrypt(byteBufferToDecrypt, readBuffer);

      byteBufferToDecrypt.compact();

      return remaining;
    } finally {
      writeBufferLock.unlock();
    }
  }

  int writeBytesToPeer() throws IOException {
    writeBufferCrypted.flip();
    int writtenBytes = getSocketChannel().write(writeBufferCrypted);
    Log.put(
        "written bytes to node: " + writtenBytes + " remaining: " + writeBufferCrypted.remaining(),
        100);
    writeBufferCrypted.compact();

    return writtenBytes;
  }

  public boolean peerIsHigher(ServerContext serverContext) {
    for (int i = 0; i < KademliaId.ID_LENGTH / 8; i++) {
      int compare =
          Byte.toUnsignedInt(getKademliaId().getBytes()[i])
              - Byte.toUnsignedInt(serverContext.getOwnNodeId().getBytes()[i]);
      if (compare > 0) {
        return true;
      } else if (compare < 0) {
        return false;
      }
    }
    return false;
  }

  public String getIp() {
    return ip;
  }

  public int getPort() {
    return port;
  }

  /**
   * Whether this peer has connection details we could dial.
   *
   * <p>False for every peer we only ever learned from an inbound connection: the handshake carries
   * the sender's listening port, and a light client has no listening socket, so it announces port 0
   * ({@code PeerInHandshake.port} also defaults to 0). The resulting {@link Peer} keeps the remote
   * end of that socket, which is useless the moment the connection is gone. Also false after {@link
   * #removeIpAndPort()}.
   */
  public boolean isDialable() {
    return ip != null && port > 0 && port <= 65535;
  }

  public boolean isAuthed() {
    return authed;
  }

  /**
   * Only the handshake ({@link #setupConnectionForPeer(PeerInHandshake)}, {@link
   * #disconnect(String)}) and tests set this — hence package-private.
   */
  void setAuthed(boolean authed) {
    this.authed = authed;
  }

  /**
   * The lock owning {@code writeBuffer}/{@code writeBufferCrypted}/{@code readBuffer}.
   *
   * <p>Package-private on purpose (T115): the NIO plumbing in this package ({@code
   * ConnectionHandler}, {@code ConnectionReaderThread}) shares these buffers with {@code Peer} and
   * therefore shares the lock. Everyone else queues bytes via the {@code enqueue*} /{@link
   * #writeBufferLocked(int, Consumer)} API, which takes the lock itself.
   */
  ReentrantLock getWriteBufferLock() {
    return writeBufferLock;
  }

  /**
   * The live write buffer. Package-private: writers must go through the {@code enqueue*} API so the
   * locking (and the possible buffer replacement in {@link #enqueueGrowingFrame(ByteBuffer)}) stays
   * inside this class.
   */
  ByteBuffer getWriteBuffer() {
    return writeBuffer;
  }

  /**
   * Runs {@code writer} against this peer's write buffer while holding {@link #writeBufferLock},
   * then registers the peer for writing.
   *
   * <p>Package-private: this is the raw, unframed escape hatch, and handing it to another package
   * would allow exactly the thing the {@code enqueue*} methods exist to prevent — bytes written
   * into the stream without the {@code [cmd][len][payload]} framing, which desyncs the connection.
   * The only unframed shape on this connection is {@code [cmd][long]}, and that has its own narrow
   * public entry point, {@link #enqueueTimestamp(byte, long)} (T116: the updater moved to its own
   * package and must not get the escape hatch with it).
   *
   * <p>{@code writer} must not block and must not acquire another lock; for the order of the locks
   * see {@link PeerList}.
   *
   * <p>All or nothing: without room for all {@code length} bytes, {@code writer} does not run. A
   * frame that breaks off after its first bytes desyncs the connection just the same: the other
   * side takes the bytes queued next for the missing rest of it.
   *
   * @param length how many bytes {@code writer} puts
   * @return {@code true} if the bytes were queued, {@code false} if the peer has no write buffer
   *     any more — i.e. it disconnected (which nulls the field under this very lock) — or takes its
   *     bytes so slowly that there is no room left
   */
  boolean writeBufferLocked(int length, Consumer<ByteBuffer> writer) {
    boolean queued;
    DropWarning warning = null;
    writeBufferLock.lock();
    try {
      ByteBuffer buffer = writeBuffer;
      if (buffer == null) {
        return false;
      }
      queued = buffer.remaining() >= length;
      if (queued) {
        writer.accept(buffer);
      } else {
        warning = countDroppedLocked(length, buffer.remaining());
      }
    } finally {
      writeBufferLock.unlock();
    }
    if (queued) {
      setWriteBufferFilled();
    } else {
      warnDropped(warning);
    }
    return queued;
  }

  /** Counts a dropped frame; returns what to warn about, or null if a warning is not due. */
  private DropWarning countDroppedLocked(int length, int room) {
    droppedFrames++;
    long now = nanoClock.getAsLong();
    if (droppedWarnedNanos != null && now - droppedWarnedNanos < DROP_WARNING_NANOS) {
      return null;
    }
    DropWarning warning = new DropWarning(droppedFrames, length, room);
    droppedFrames = 0;
    droppedWarnedNanos = now;
    return warning;
  }

  /** Called without the lock. Names the node by its id, if known, not by its address. */
  private void warnDropped(DropWarning warning) {
    if (warning == null) {
      return;
    }
    NodeId id = nodeId;
    logger.warn(
        "write buffer full, {} frame(s) dropped since the last warning: latest needs {} bytes,"
            + " {} free, node {}",
        warning.frames(),
        warning.length(),
        warning.room(),
        id == null ? "unknown" : id.getKademliaId());
  }

  /**
   * Queues a single command byte (a wire command without a payload, e.g. {@link Command#PONG}).
   *
   * @return {@code true} if the byte was queued, {@code false} if the peer is gone or its write
   *     buffer is full
   */
  public boolean enqueueCommand(byte command) {
    return writeBufferLocked(1, buffer -> buffer.put(command));
  }

  /**
   * Queues an unframed {@code [command][timestamp:8]} answer — the only shape on this connection
   * that carries a payload without the {@code [len:4]} prefix, used by the four update-timestamp
   * commands (9/10 and 13/14).
   *
   * <p>Exists so the updater package (T116) does not need the package-private {@link
   * #writeBufferLocked(int, Consumer)} escape hatch: this one can only ever write these nine bytes.
   *
   * @return {@code true} if the bytes were queued, {@code false} if the peer is gone or its write
   *     buffer has no room for them
   */
  public boolean enqueueTimestamp(byte command, long timestamp) {
    return writeBufferLocked(
        1 + Long.BYTES,
        buffer -> {
          buffer.put(command);
          buffer.putLong(timestamp);
        });
  }

  /**
   * Queues one length-prefixed frame — {@code [command][length:4][payload]}, the shape every
   * payload-carrying command on this connection uses. A frame is queued whole or not at all.
   *
   * @return {@code true} if the frame was queued, {@code false} if the peer is gone or its write
   *     buffer has no room for the frame
   */
  public boolean enqueueFrame(byte command, byte[] payload) {
    return writeBufferLocked(frameLength(payload), buffer -> putFrame(buffer, command, payload));
  }

  private static int frameLength(byte[] payload) {
    return FRAME_HEADER_BYTES + payload.length;
  }

  private static void putFrame(ByteBuffer buffer, byte command, byte[] payload) {
    buffer.put(command);
    buffer.putInt(payload.length);
    buffer.put(payload);
  }

  /**
   * Like {@link #enqueueFrame(byte, byte[])}, but only while {@code connection}, an earlier {@link
   * #getSocketChannel()}, is still the connection of this peer: for an answer that is sent later.
   */
  public boolean enqueueFrameOn(SocketChannel connection, byte command, byte[] payload) {
    writeBufferLock.lock();
    try {
      return socketChannel == connection && enqueueFrame(command, payload);
    } finally {
      writeBufferLock.unlock();
    }
  }

  /** Disconnects unless this peer has another connection than {@code connection} by now. */
  public void disconnectConnection(SocketChannel connection, String reason) {
    disconnectIfCurrent(connection, reason);
  }

  /**
   * A command of {@code connection} that expects no answer failed after its handler returned.
   * Protocol 23 keeps the connection, there is no order of answers to break; protocol 24 closes the
   * link, unless another one has replaced it.
   */
  public void closeAfterFailedCommand(SocketChannel connection) {
    // the connection stays
  }

  /**
   * Like {@link #enqueueFrame(byte, byte[])}, but gives up if the write buffer stays busy longer
   * than the caller can afford.
   *
   * <p>For the Kademlia jobs: they walk many peers within one job timeout, so a single peer whose
   * buffer is locked must cost the loop a few milliseconds, not the whole job.
   *
   * @return {@code true} if the frame was queued, {@code false} if the lock was not acquired in
   *     time, the peer is gone or its write buffer has no room for the frame
   */
  public boolean tryEnqueueFrame(byte command, byte[] payload, long timeout, TimeUnit unit)
      throws InterruptedException {
    if (!writeBufferLock.tryLock(timeout, unit)) {
      return false;
    }
    boolean queued;
    DropWarning warning = null;
    try {
      ByteBuffer buffer = writeBuffer;
      if (buffer == null) {
        return false;
      }
      queued = buffer.remaining() >= frameLength(payload);
      if (queued) {
        putFrame(buffer, command, payload);
      } else {
        warning = countDroppedLocked(frameLength(payload), buffer.remaining());
      }
    } finally {
      writeBufferLock.unlock();
    }
    if (queued) {
      setWriteBufferFilled();
    } else {
      warnDropped(warning);
    }
    return queued;
  }

  /**
   * For a frame this node passes on for somebody else. A protocol-24 link with much waiting refuses
   * it, so that passed-on mail does not fill its queue, which would close the link.
   *
   * @return {@code false} if the frame was not queued
   */
  public boolean enqueueForwarded(byte command, byte[] payload) {
    return enqueueFrame(command, payload);
  }

  /**
   * Appends an already built frame, growing the write buffer if the frame does not fit.
   *
   * <p>This is the only path that <em>replaces</em> {@code writeBuffer}. It used to live in {@code
   * InboundCommandProcessor.appendToWriteBuffer} and assigned the field from outside the class; the
   * growth policy (grow to old capacity + frame + 10 MiB headroom, copy the pending bytes over) is
   * unchanged, it is just no longer a foreign write into this aggregate.
   *
   * <p>Used for the update/APK upload frames, which are megabytes large and therefore cannot be
   * sized by the fixed 300 KiB connection buffer.
   *
   * @param frame the frame to append, ready to be read (position..limit)
   * @return {@code true} if the frame was queued, {@code false} if the peer is gone
   */
  public boolean enqueueGrowingFrame(ByteBuffer frame) {
    return enqueueGrowingFrame(frame, current -> true);
  }

  /**
   * {@link #enqueueGrowingFrame(ByteBuffer)}, but only if this peer is still on the given
   * connection, so that a frame made for an earlier connection never gets into a newer one.
   */
  public boolean enqueueGrowingFrame(ByteBuffer frame, SocketChannel connection) {
    return enqueueGrowingFrame(frame, current -> current == connection);
  }

  private boolean enqueueGrowingFrame(ByteBuffer frame, Predicate<SocketChannel> wanted) {
    writeBufferLock.lock();
    try {
      ByteBuffer buffer = writeBuffer;
      if (buffer == null || !wanted.test(socketChannel)) {
        return false;
      }
      if (buffer.remaining() < frame.remaining()) {
        ByteBuffer grown =
            ByteBuffer.allocate(buffer.capacity() + frame.remaining() + GROWTH_HEADROOM_BYTES);
        buffer.flip();
        grown.put(buffer);
        writeBuffer = grown;
        buffer = grown;
      }
      // put(ByteBuffer), not put(frame.array()): the bulk-array form writes the whole backing
      // array regardless of position/limit and fails outright on a non-array-backed buffer, so it
      // does not match the remaining() capacity check above.
      buffer.put(frame);
    } finally {
      writeBufferLock.unlock();
    }
    setWriteBufferFilled();
    return true;
  }

  /**
   * Gives back the room a large frame took: replaces a grown write buffer by one of the normal
   * size, if this peer is still on the given connection and nothing is left in the buffer. Nobody
   * holds on to the buffer outside of {@link #writeBufferLock}.
   */
  public void shrinkWriteBuffer(SocketChannel connection) {
    writeBufferLock.lock();
    try {
      ByteBuffer buffer = writeBuffer;
      if (buffer != null
          && socketChannel == connection
          && buffer.position() == 0
          && buffer.capacity() > GROWTH_HEADROOM_BYTES) {
        writeBuffer = ByteBuffer.allocate(WRITE_BUFFER_BYTES);
      }
    } finally {
      writeBufferLock.unlock();
    }
  }

  /**
   * Whether this connection still has bytes waiting to go out — plaintext not yet encrypted, or
   * ciphertext not yet written to the socket.
   *
   * <p>Both buffers are re-read under {@link #writeBufferLock} because {@link #disconnect(String)}
   * nulls them while holding it. A peer that is no longer connected has nothing queued by
   * definition.
   */
  public boolean hasQueuedOutboundBytes() {
    writeBufferLock.lock();
    try {
      ByteBuffer buffer = writeBuffer;
      ByteBuffer crypted = writeBufferCrypted;
      if (!isConnected() || buffer == null || crypted == null) {
        return false;
      }
      return buffer.position() > 0 || crypted.position() > 0;
    } finally {
      writeBufferLock.unlock();
    }
  }

  /**
   * Frees the 2×300 KiB write buffers of a peer that is neither connected nor connecting and has
   * been silent for longer than twice the ping timeout.
   *
   * <p>Called from the chron thread ({@code PeerJobs.runOnce()}), where it used to live and where
   * it originally ran <em>without</em> this lock — the TD029/REDPANDAJ-2EJ NPE on the selector
   * thread ({@code writeBufferCrypted} nulled between the selector's own lock acquisition and its
   * deref). The condition is deliberately re-tested under the lock: {@link
   * #setupConnectionForPeer(PeerInHandshake)} holds the same lock across the whole connection swap,
   * so a reaper queued behind it must see the reconnect and keep the fresh buffers instead of
   * tearing down a live connection.
   *
   * <p>The acquisition is an unbounded {@code lock()}, so this can park the chron thread for as
   * long as a {@code writeBufferLock} section runs — worst case the {@code
   * PEERLIST_LOCK_TIMEOUT_MS} of {@code ConnectionHandler.setupConnection()}. That is the same
   * exposure the {@code peer.disconnect("timeout")} branch in the same loop already has, and the
   * chron thread is the one thread in the system that can afford to wait.
   */
  void releaseWriteBuffersIfIdle() {
    writeBufferLock.lock();
    try {
      if (!isConnected() && !isConnecting && getLastAnswered() > Settings.pingTimeout * 2) {
        writeBuffer = null;
        writeBufferCrypted = null;
      }
    } finally {
      writeBufferLock.unlock();
    }
  }

  public boolean isIntegrated() {

    if (lightClient) {
      return false;
    }

    long since = connectedSince;
    return since != 0 && System.currentTimeMillis() - since > INTEGRATION_DELAY_MS;
  }

  public PeerSaveable toSaveable() {
    return new PeerSaveable(ip, port, nodeId, retries);
  }

  public void setLastPongReceived(long lastPongReceived) {
    this.lastPongReceived = lastPongReceived;
  }

  public void setPeerChiperStreams(PeerChiperStreams peerChiperStreams) {
    this.peerChiperStreams = peerChiperStreams;
  }

  public PeerChiperStreams getPeerChiperStreams() {
    return peerChiperStreams;
  }

  public void setupConnectionForPeer(PeerInHandshake peerInHandshake) {
    // The whole connection swap — state flags, buffers, socketChannel, selectionKey AND the
    // cipher streams — happens in one writeBufferLock section: a concurrently running
    // ConnectionReaderThread (readConnection/decryptInputData work under the same lock since
    // REDPANDAJ-2EF) must never observe a half-replaced connection, e.g. the new GCM cipher
    // streams combined with the old socketChannel, which desyncs the frame nonce counter
    // (REDPANDAJ-2EE) or leaks bytes between the old and the new connection. The only caller
    // (ConnectionHandler.setupConnection) already holds this lock; taking the reentrant lock
    // here as well keeps the invariant local to this class.
    //
    // The disconnect of the previous connection is part of that section (TD143). It used to run
    // before the lock was taken, which opened a window in which this peer was neither connected
    // nor connecting: disconnect() clears both flags and setConnected(true) is only reached a few
    // instructions later. OutboundHandler reads those flags from an unsynchronised snapshot, so a
    // pass that fell into the window saw an idle peer and dialled a redundant parallel connection
    // — which the far side then swaps in ("newest wins", T54) and thereby tears down the
    // connection that had just been established. Inside the lock the transition is atomic for
    // everyone who takes it, and OutboundHandler.claimForDial() does.
    ReentrantLock writeBufferLock = getWriteBufferLock();
    writeBufferLock.lock();
    try {
      // disconnect old connection if present
      disconnect("new connection for this peer");

      setConnected(true);
      isConnecting = false;
      authed = true;
      retries = 0;
      lightClient = peerInHandshake.lightClient;
      connectedSince = System.currentTimeMillis();

      /** setup the buffers */
      try {
        writeBuffer = ByteBuffer.allocate(WRITE_BUFFER_BYTES);
        writeBufferCrypted = ByteBuffer.allocate(WRITE_BUFFER_BYTES);
      } catch (Exception | OutOfMemoryError e) {
        // ByteBuffer.allocate throws OutOfMemoryError (an Error, not an Exception) on genuine
        // allocation failure -- the case this handler's log message and disconnect() call are
        // actually for. A plain `catch (Exception e)` never caught it, making this defensive
        // path dead code for its real purpose (Copilot review finding on this PR).
        Log.putStd("Could not reserve enough memory for this connection. Disconnect peer...");
        disconnect("Could not reserve enough memory for this connection.");
        // Early return (REDPANDAJ-TD010): without it the code below kept running on the peer
        // disconnect() just tore down, re-populating socketChannel/selectionKey/cipherStreams
        // (and, past the lock, writing into a writeBuffer that allocation never actually produced)
        // on a peer that is now disconnected and whose buffers are null again.
        return;
      }

      // set up the peer with all data from the peerInHandshake
      setLastPongReceived(System.currentTimeMillis());

      setSocketChannel(peerInHandshake.getSocketChannel());
      setSelectionKey(peerInHandshake.getKey(), peerInHandshake.getSelectorLock());
      connectionAddress =
          new ConnectionAddress(
              peerInHandshake.ip,
              peerInHandshake.isInitiatedByUs()
                  ? peerInHandshake.getDialledPort()
                  : peerInHandshake.getPort());

      setPeerChiperStreams(peerInHandshake.getPeerChiperStreams());
    } finally {
      writeBufferLock.unlock();
    }

    if (!peerInHandshake.lightClient) {
      writeBufferLock.lock();
      try {
        writeBuffer.put(Command.UPDATE_REQUEST_TIMESTAMP);
        writeBuffer.put(Command.ANDROID_UPDATE_REQUEST_TIMESTAMP);
        // peers will now only be requested by the RequestPeerListJob
        setWriteBufferFilled();
      } finally {
        writeBufferLock.unlock();
      }
    }
  }

  @Override
  public String toString() {
    return "Peer{" + "ip='" + ip + '\'' + ", port=" + port + '}';
  }

  public void setLightClient(boolean lightClient) {
    this.lightClient = lightClient;
  }

  public boolean isLightClient() {
    return lightClient;
  }

  /** Do not call this method directly, instead use Peerlist.clearConnectionDetails(Peer peer) */
  public void removeIpAndPort() {
    ip = null;
    port = 0;
  }

  /**
   * The fingerprint of the node this peer stands for over protocol 24; null for every other peer,
   * an address to dial and a light client included.
   */
  public Fingerprint fingerprintOfNodeV24() {
    return null;
  }

  /** The address (IPv4) or /64 (IPv6) of the other end of a connection of protocol 24, or null. */
  public SourceRateLimiter.Source sourceV24() {
    return null;
  }

  public boolean hasNode() {
    return getNode() != null;
  }

  /** Whether this is a protocol-24 node with a link. */
  public boolean isAttachedNodeV24() {
    return fingerprintOfNodeV24() != null && isConnected();
  }

  /**
   * Whether a frame of this command with a body of this length can be sent at all, as opposed to
   * later. Protocol 23 has no limit per command; the limit is the write buffer of a connection,
   * which {@link #enqueueFrame(byte, byte[])} and {@link #tryEnqueueFrame} never grow.
   */
  public boolean fitsFrame(byte command, int bodyLength) {
    return bodyLength <= WRITE_BUFFER_BYTES - FRAME_HEADER_BYTES;
  }

  /** The bytes waiting to go out on the protocol-24 link of this peer; 0 without one. */
  public int backlogBytesV24() {
    return 0;
  }

  /**
   * How long a FETCH_RES to this peer is to be at most. One that does not fit the write buffer is
   * never sent, and the client would ask for the same items again and again; cut shorter, it goes
   * on from the last item it got.
   */
  public int maxFetchResponseBytes() {
    return FETCH_RESPONSE_BYTES;
  }
}
