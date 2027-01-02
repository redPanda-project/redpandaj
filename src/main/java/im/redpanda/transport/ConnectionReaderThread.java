/*
 * To change this license header, choose License Headers in Project Properties.
 * To change this template file, choose Tools | Templates
 * and open the template in the editor.
 */
package im.redpanda.transport;

import im.redpanda.core.Command;
import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Log;
import io.sentry.Breadcrumb;
import io.sentry.Sentry;
import io.sentry.SentryLevel;
import java.io.IOException;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * @author robin
 */
public class ConnectionReaderThread implements Runnable {

  private static final Logger logger = LogManager.getLogger();

  public static final int STD_TIMEOUT = 10;
  public static final ExecutorService threadPool = Executors.newVirtualThreadPerTaskExecutor();

  /**
   * The retired v22 protocol version (brainpool/AES-CTR). The code path was removed in sdd02 phase
   * 2; the constant only remains so residual v22 traffic stays observable via {@link
   * #REJECTED_LEGACY_V22_ATTEMPTS}.
   */
  private static final int RETIRED_LEGACY_VERSION = 22;

  /**
   * Counts v22 light-client handshakes rejected since the sdd02 phase-1 shutdown. Process-local
   * observability counter, intentionally not persisted; logged without any IP (privacy).
   */
  public static final AtomicLong REJECTED_LEGACY_V22_ATTEMPTS = new AtomicLong();

  // package-private (instead of private) so the T53/TD009 regression tests can prepare/observe
  // this per-reader-thread scratch buffer's state directly, without having to engineer a live
  // decrypt failure through a real socket for every scenario (mirrors the readConnection()
  // precedent below). Confined to a single thread because each ConnectionReaderThread instance
  // is started on and only ever run by its own dedicated virtual thread (see the constructor) —
  // not a java.lang.ThreadLocal.
  final ByteBuffer myReaderBuffer = ByteBuffer.allocate(1024 * 50);
  private final ServerContext serverContext;

  /** The handler of this node, whose queues this thread reads. */
  private final ConnectionHandler connectionHandler;

  private final InboundCommandProcessor inboundProcessor;

  private boolean run = true;

  /** This thread while it waits for work; guarded by the handler's reader thread lock. */
  private Thread waiting;

  private final int timeout;
  private int maxThreads = 30;

  private int peekedAndFound = 0;
  private int lastThreadSize = 1;

  /*
   * Phase timings of the most recent readConnection() call, in nanoseconds (TD226). The watchdog in
   * run() used to report one lumped number for "socket read + decrypt + dispatch (includes time
   * blocked on locks)", which is why REDPANDAJ-2DQ (2029 events since 2026-07-12) could never be
   * attributed: a slow aarch64 decrypt, a lock the reader waits on and a real stall all look the
   * same. Split per phase, the next event says which one burned the time.
   *
   * Plain fields, no synchronisation: they are written and read only by this reader thread (the
   * dedicated virtual thread this instance runs on), exactly like myReaderBuffer above. Every
   * readConnection() resets them, so an early return leaves zeros behind instead of the previous
   * cycle's values.
   *
   * Package-private rather than private so ReadCyclePhaseTimingTest can assert the wiring (which
   * phase gets which duration, and the reset) against a real loopback read - same precedent as
   * myReaderBuffer above.
   */
  long lastReadNanos;
  long lastLockWaitNanos;
  long lastDecryptNanos;
  long lastDispatchNanos;

  /**
   * Timeout in seconds for polling for new work to do.
   *
   * @param connectionHandler
   * @param serverContext
   * @param timeout
   */
  ConnectionReaderThread(
      ConnectionHandler connectionHandler, ServerContext serverContext, int timeout) {
    this(connectionHandler, serverContext, timeout, true);
  }

  private ConnectionReaderThread(
      ConnectionHandler connectionHandler,
      ServerContext serverContext,
      int timeout,
      boolean startThread) {
    this.connectionHandler = connectionHandler;
    this.serverContext = serverContext;
    this.timeout = timeout;
    this.inboundProcessor = new InboundCommandProcessor(serverContext);
    if (startThread) {
      Log.putStd("########################## spawned new connectionReaderThread!!!!");
      Thread.ofVirtual().name("ReaderThread").start(this);
    }
  }

  /**
   * Test seam: a reader that is NOT started, for tests that drive {@link #readConnection(Peer)}
   * directly. The public constructor starts a virtual thread that polls the {@code
   * peersToReadAndParse} of its handler and uses this instance's {@link #myReaderBuffer}, so a test
   * asserting on that buffer would race its own reader thread — and with surefire's {@code
   * reuseForks} such a thread can outlive the test that created it (T149 review finding).
   */
  static ConnectionReaderThread newUnstartedForTest(ServerContext serverContext, int timeout) {
    return new ConnectionReaderThread(
        serverContext.getConnectionHandler(), serverContext, timeout, false);
  }

  static void init(ConnectionHandler connectionHandler, ServerContext serverContext) {
    connectionHandler.readerThreadLock.lock();
    connectionHandler.readerThreads.add(
        new ConnectionReaderThread(connectionHandler, serverContext, -1));
    connectionHandler.readerThreadLock.unlock();
    Log.putStd("wwoooo");

    Thread.setDefaultUncaughtExceptionHandler((thread, throwable) -> Log.putCritical(throwable));
  }

  public static boolean parseHandshake(
      ServerContext serverContext, PeerInHandshake peerInHandshake, ByteBuffer buffer) {

    PeerList peerList = serverContext.getPeerList();
    if (buffer.remaining() < 30) {
      logger.debug("not enough bytes for handshake yet, waiting for more");
      return false;
    }

    String magic = readString(buffer, 4);

    int version = buffer.get();
    peerInHandshake.setProtocolVersion(version);

    int clientType = buffer.get();

    if (clientType > 128 || clientType < 0) {
      peerInHandshake.setLightClient(true);
    }

    /**
     * Only v23 (Ed25519/X25519/AES-GCM) is spoken. The v22 transition path (deprecated legacy
     * crypto, light clients only) was shut down in the sdd02 phase-1 release and removed in phase
     * 2. Unknown (e.g. future) versions are rejected as well: we cannot speak a protocol we do not
     * know.
     */
    if (version != Server.VERSION) {
      if (version == RETIRED_LEGACY_VERSION && peerInHandshake.isLightClient()) {
        // would have been accepted before the shutdown — count for residual-usage observability
        Log.put(
            "rejected legacy v22 light client handshake, total rejected: %d"
                .formatted(REJECTED_LEGACY_V22_ATTEMPTS.incrementAndGet()),
            10);
      }
      Log.put(
          "unsupported protocol version %s (lightClient=%s), disconnecting..."
              .formatted(version, peerInHandshake.isLightClient()),
          20);
      try {
        peerInHandshake.getSocketChannel().close();
      } catch (IOException e) {
        Log.sentry(e);
      }
      return false;
    }

    byte[] identityBytes = new byte[KademliaId.ID_LENGTH / 8];
    buffer.get(identityBytes);

    KademliaId identity = new KademliaId(identityBytes);

    int port = buffer.getInt();

    peerInHandshake.setIdentity(identity);

    peerInHandshake.setPort(port);

    if (port < 0 || port > 65535) {
      logger.debug("handshake advertised an out-of-range port: {}", port);
      return false;
    }

    Log.put(
        "Verbindungsaufbau ("
            + peerInHandshake.ip
            + "): "
            + magic
            + " "
            + version
            + " "
            + identity
            + " "
            + port,
        10);

    buffer.compact();

    if (identity.equals(serverContext.getOwnNodeId())) {
      /** We connected to ourselves, disconnect */
      logger.info("connected to ourselves, disconnecting");
      peerInHandshake.setStatus(2); // set disconnect code
      try {
        peerInHandshake.getSocketChannel().close();
      } catch (IOException e) {
        logger.debug("could not close the self-connection", e);
      }
      /**
       * Lets remove this peer from our peerlist if it is present, note that an incoming connection
       * is not in our peerlist
       */
      Peer self = peerInHandshake.getPeer();
      if (self != null) {
        // Remove exactly the peer object we dialled, not "whoever owns the announced address"
        // (TD214). This branch runs on the plaintext part of the handshake: the ip is established
        // by TCP, but the announced port and identity are whatever the far side chose to send. The
        // old removeIpPort(ip, port) evicted the current owner of that address from all three
        // indices without a value check, so a host sharing our peer's ip -- same NAT, a co-located
        // container, a shared exit -- could have that peer dropped from our peer list by echoing
        // our own identity and naming its port. removeExact is value-checked and touches nothing
        // but the object we dialled.
        //
        // Removing the whole object (rather than only its address) is deliberate, and an attempt
        // to be gentler was withdrawn in review: leaving a keyed peer behind with ip == null does
        // not keep it, it only delays its removal. PeerJobs times out the dial (isConnecting, no
        // pong for 10 s) and its next pass evicts every peer that is neither dialable, connected
        // nor connecting -- by KademliaId. So the peer is gone either way, just later and through
        // a path that is harder to reason about.
        boolean b = peerList.removeExact(self);
        logger.debug(
            "removed our own address {}:{} from the peer list: {}",
            peerInHandshake.ip,
            peerInHandshake.port,
            b);
        // The dial is over, so clear isConnecting/authed -- nothing else does it on this path, and
        // a peer left "connecting" is counted by OutboundHandler's connection budget until
        // PeerJobs times it out. Guarded like setupConnection's PeerListBusyException path: only
        // tear the peer down when it has nothing to lose, because a concurrent inbound handshake
        // for the same identity may have given this object a live connection in the meantime.
        if (!self.isConnected()) {
          self.disconnect("connected to ourselves");
        }
      }
      return false;
    }

    /**
     * If the connection was not initialized by us we have to find the peer first for this
     * handshake.
     */
    if (peerInHandshake.getPeer() == null) {
      Peer peer = peerList.get(identity);
      if (peer == null) {
        // No peer found with this identity, lets create a new Peer instance and add it
        // to the list
        peer = new Peer(peerInHandshake.ip, peerInHandshake.port);
        peer.setNodeId(new NodeId(identity));
      } else {
        // lets transfer the NodeId from Peer to the handshake...
        peerInHandshake.setNodeId(peer.getNodeId());
      }
      peerInHandshake.setPeer(peer);
    } else {
      /** Lets check if the node send us the expected Identity */
      if (!identity.equals(peerInHandshake.getPeer().getKademliaId())) {
        // the Identity is not as expected, maybe there where no Identity for this peer?
        if (peerInHandshake.getPeer().getKademliaId() == null) {
          // we can now update the Identity of the Peer since we had none, most likely we
          // connected from a reseed list.
          // updateKademliaId hands back the object that owns this identity in the peer list: the
          // seed peer we dialled, or — when another Peer object already had it — that one, with
          // the seed object dropped. Continuing the handshake on the dropped duplicate is what
          // produced two Peer objects for one node (TD162).
          peerInHandshake.setPeer(peerList.updateKademliaId(peerInHandshake.getPeer(), identity));
        } else {
          Log.put("wrong identity for that peer, disconnecting....", 30);
          try {
            peerInHandshake.getSocketChannel().close();
            peerInHandshake.getKey().cancel();
          } catch (IOException e) {
            logger.debug("could not close the connection of a peer with a wrong identity", e);
          }
          /**
           * Lets create a new Peer with the connection details but without any Identity so that
           * this Peer can be used, maybe the client wiped its data.
           */
          peerList.clearConnectionDetails(peerInHandshake.getPeer());
          peerList.add(new Peer(peerInHandshake.ip, peerInHandshake.port));
          Log.put(
              "we addded that connection details: "
                  + peerInHandshake.ip
                  + ":"
                  + peerInHandshake.port,
              30);
        }
      }
    }

    // lets check if the peer has a NodeId
    if (peerInHandshake.getPeer().getNodeId() == null) {
      /**
       * Since the Peer has no NodeId, we have to search the peer in the PeerList or request the
       * public key of the Peer.
       */
      Peer peer = peerList.get(identity);
      if (peer != null) {
        /** We found a peer for this KademliaId, lets set the data for the PeerInHandShake */
        peerInHandshake.setPeer(peer);

        if (peerInHandshake.getPeer().getNodeId() == null
            || !peerInHandshake.getPeer().getNodeId().hasKey()) {
          peerInHandshake.setStatus(1);
          requestPublicKey(peerInHandshake);
        } else {
          peerInHandshake.setNodeId(peer.getNodeId());
          /**
           * We set the status of the handshake to finished from our site since we are not expecting
           * more data to complete the handshake, the other peer may still request our public key.
           */
          peerInHandshake.setStatus(-1);
        }

      } else {
        /**
         * We set the status of the handshake that we are still awaiting data from the Peer to
         * complete the handshake
         */
        requestPublicKey(peerInHandshake);
      }
    } else {

      // lets check if the NodeId has a keypair
      if (!peerInHandshake.getPeer().getNodeId().hasKey()) {
        peerInHandshake.setStatus(1);
        requestPublicKey(peerInHandshake);
      } else {
        /**
         * We set the status of the handshake to finished from our site since we are not expecting
         * more data to complete the handshake, the other peer may still request our public key.
         */
        peerInHandshake.setStatus(-1);
      }
    }

    logger.debug("peer status after handshake: {}", peerInHandshake.getStatus());
    return true;
  }

  // package-private (instead of private) so the T50/REDPANDAJ-2EF regression tests can drive the
  // claim/restore ownership handoff through the real code path.
  int readConnection(Peer peer) throws PeerProtocolException {

    SelectionKey key = peer.selectionKey;

    // Entry invariant (myReaderBuffer must be position 0, ready to fill): every return path below
    // leaves it at position 0 — either untouched from before this call (no bytes were appended to
    // it on this path) or explicitly cleared (the stale-connection drop), or checked via
    // assertReaderBufferReadyForNextRead() at the end of the normal read/decrypt/parse path — so
    // it always holds here too (TD009 / T53). Not enforced by that one method call alone.

    // Capture the channel we read from: a concurrent re-handshake of an already known peer
    // (Peer.setupConnectionForPeer, IncomingHandler thread) replaces socketChannel, selectionKey
    // and the cipher streams while this method runs. The captured instance lets us detect below
    // that the bytes in myReaderBuffer belong to the OLD connection (REDPANDAJ-2EF/2EE).
    SocketChannel channel = peer.getSocketChannel();

    lastReadNanos = 0L;
    lastLockWaitNanos = 0L;
    lastDecryptNanos = 0L;
    lastDispatchNanos = 0L;

    int read = -2;
    long readStartNanos = System.nanoTime();
    try {
      read = channel.read(myReaderBuffer);
      lastReadNanos = System.nanoTime() - readStartNanos;
      Log.put("!!read bytes: " + read, 200);
    } catch (IOException e) {
      // stop the clock BEFORE the error handling: disconnect() takes the peer's writeBufferLock
      // and Log.sentry can block, and reporting that as "socket read" would be the very kind of
      // misattribution TD226 exists to remove
      lastReadNanos = System.nanoTime() - readStartNanos;
      // e.printStackTrace();
      key.cancel();
      // After a concurrent re-handshake the IOException stems from the old, already closed
      // channel — tearing the peer down then would kill the freshly established connection.
      peer.disconnectIfCurrent(channel, "could not read peer...");
      return 0;
    } catch (Throwable e) {
      lastReadNanos = System.nanoTime() - readStartNanos;
      // TD018: build the buffer debug string lazily here, only on the exceptional path. It used to
      // be constructed (ByteBuffer.toString() + string concat) on EVERY readConnection() call — a
      // per-peer-read hot path — although it is consumed solely in this catch block. The buffer
      // object is the same instance as before the read attempt; channel.read() throwing means it
      // did not transfer bytes, so this still reflects the pre-read state (pos/lim/cap).
      String debugStringRead = myReaderBuffer.toString();
      Log.sentry(e);
      Log.sentry(
          "Could not read in ConnectionReaderThread, buffer before read was: " + debugStringRead);
      key.cancel();
      peer.disconnectIfCurrent(channel, "could not read...");
      return 0;
    }

    if (read == -2) {
      Log.putStd("hgdjawhgdzawdtgzaud");
    }

    if (read > 0) {
      serverContext.addInBytes(read);
      peer.receivedBytes += read;
    }
    if (read == 0) {
      Log.putStd("dafuq 2332");
      try {
        Thread.sleep(500);
      } catch (InterruptedException e) {
        // Same reasoning as PeerJobs: the flag stays cleared so the reader loop is not turned
        // into a busy spin; the loop's own `run` flag is what stops this thread.
        logger.debug("interrupted while backing off from a zero-byte read", e);
      }
      Breadcrumb breadcrumb = new Breadcrumb();
      breadcrumb.setCategory("IO");
      breadcrumb.setMessage(
          "myReaderBuffer: "
              + myReaderBuffer
              + " current command: "
              + (myReaderBuffer.remaining() > 0 ? myReaderBuffer.duplicate().get() : "no command"));
      breadcrumb.setLevel(SentryLevel.WARNING);
      Sentry.addBreadcrumb(breadcrumb);
      // A read() of 0 bytes on a non-blocking channel that the selector reported readable is a
      // normal, expected condition (no data available yet / spurious readiness), not an error.
      // Log it locally instead of raising a Sentry error on every occurrence (REDPANDAJ-2E7).
      Log.put("read 0 bytes...", 20);
      return 0;
    } else if (read == -1) {
      Log.put("closing connection " + peer.ip + ": not readable! ", 100);
      peer.disconnectIfCurrent(channel, " read == -1 ");
      key.cancel();
    } else {

      Log.put("received bytes!", 200);
    }

    // Borrow, decrypt and CLAIM the plaintext buffer in one writeBufferLock section
    // (REDPANDAJ-2EF): the former lock-free gap between decryptInputData() and the return block
    // let a concurrent Peer.setupConnectionForPeer() -> disconnect() (IncomingHandler thread,
    // re-handshake of an existing peer) return peer.readBuffer to the ByteBufferPool while
    // loopCommands below was still flipping/compacting it — the pool then saw the buffer with
    // pos!=0 ("borrowObject found an invalid ByteBuffer") or, worse, handed it to another
    // connection while still in use here. Claiming the buffer (field -> local, field = null)
    // makes this thread the exclusive owner for the whole parse: disconnect() only returns what
    // is stored in the field, so it can no longer touch the buffer we are working on.
    ByteBuffer claimedReadBuffer;
    long lockStartNanos = System.nanoTime();
    peer.getWriteBufferLock().lock();
    lastLockWaitNanos = System.nanoTime() - lockStartNanos;
    try {
      // If the connection we read from is gone or was replaced by a re-handshake, the bytes in
      // myReaderBuffer belong to the OLD connection: decrypting them with the new cipher streams
      // would desync the GCM frame nonce counter (REDPANDAJ-2EE) and their plaintext must not
      // leak into the new connection. Drop them instead.
      if (!peer.isConnected() || peer.getSocketChannel() != channel) {
        myReaderBuffer.clear();
        return read;
      }

      try {
        if (peer.readBuffer == null) {
          peer.readBuffer = ByteBufferPool.borrowObject(myReaderBuffer.position());
          if (peer.readBuffer == null) {
            // TD186 (same class as the guarded sites in ConnectionHandler): without a plaintext
            // buffer decryptInputData() below NPEs on readBuffer.remaining(). The ciphertext in
            // myReaderBuffer has to go: leaving it would prefix it onto the bytes of the next peer
            // this reader thread services (see assertReaderBufferReadyForNextRead), and dropping
            // it silently desyncs the GCM receive counter of this connection -- so disconnect.
            myReaderBuffer.clear();
            peer.disconnect("no plaintext buffer available from the ByteBufferPool");
            return read;
          }
        }

        // Decrypt all bytes from myReaderBuffer (ciphertext) to peer.readBuffer (plaintext).
        // decryptInputData() takes the same lock (reentrant) and may grow the buffer: it returns
        // the old, too-small instance to the ByteBufferPool and stores a larger one in
        // peer.readBuffer, so the field must only be read AFTER decrypting (REDPANDAJ-2DT/2DV).
        long decryptStartNanos = System.nanoTime();
        try {
          peer.decryptInputData(myReaderBuffer);
        } finally {
          // stopped before the error handling below, which closes the connection
          lastDecryptNanos = System.nanoTime() - decryptStartNanos;
        }
      } catch (Throwable e) {
        // decryptInputData() only compact()s myReaderBuffer (position -> 0) on success. After a
        // throw it is dirty: the framed cipher drains it into its own frame-reassembly buffer
        // (appendToInbound) before it can fail, leaving position == limit, and an earlier failure
        // leaves it flipped. It is a per-reader-thread scratch field reused for every peer this
        // thread services (see run()), so left uncleared it would starve or shorten the following
        // reads. Clear it here, at the source (TD009 / T53).
        myReaderBuffer.clear();
        // The bytes are lost, so the connection cannot be used any further. Only the one they were
        // read from: still under writeBufferLock, so no other connection can be swapped in between
        // this check and the disconnect. disconnect() returns peer.readBuffer to the pool.
        peer.disconnectIfCurrent(channel, e.getClass().getSimpleName());
        throw e;
      }

      claimedReadBuffer = peer.readBuffer;
      peer.readBuffer = null;
    } finally {
      peer.getWriteBufferLock().unlock();
    }

    long dispatchStartNanos = System.nanoTime();
    try {
      // Parse commands WITHOUT holding writeBufferLock: loopCommands can run long and its
      // handlers take the lock themselves (writeBuffer replies) or call disconnect(); holding
      // the lock across it would risk deadlocks and starve the outbound path. The claimed
      // buffer is exclusively ours, so no lock is needed for it.
      inboundProcessor.loopCommands(peer, claimedReadBuffer, true, channel);
    } finally {
      lastDispatchNanos = System.nanoTime() - dispatchStartNanos;
      // Return or restore the claimed buffer under the lock (pairs with the claim above and
      // with the other owners of the field: Peer.decryptInputData(), Peer.disconnect() and
      // ConnectionHandler.copyRemainingReadBytesToPeerBuffer() all serialize on it —
      // REDPANDAJ-2E8/2ED history). Restore only if the very same connection is still alive
      // and nobody stored a new buffer in the meantime; leftover bytes of a replaced or dead
      // connection are garbage and must not leak into a new connection (REDPANDAJ-2EF/2EE).
      // Second acquisition of the same contended lock, so it is added to the lock-wait phase
      // instead of vanishing into the unmeasured remainder: an outbound writer holding
      // writeBufferLock for seconds would otherwise show up as "lock wait 0 ms, dispatch 3 ms"
      // against a 6 s total (adversarial review of this PR).
      long restoreLockStartNanos = System.nanoTime();
      peer.getWriteBufferLock().lock();
      lastLockWaitNanos += System.nanoTime() - restoreLockStartNanos;
      try {
        boolean drained = claimedReadBuffer.position() == 0;
        boolean sameConnectionAlive = peer.isConnected() && peer.getSocketChannel() == channel;
        if (!drained && sameConnectionAlive && peer.readBuffer == null) {
          peer.readBuffer = claimedReadBuffer;
        } else {
          claimedReadBuffer.position(0);
          claimedReadBuffer.limit(claimedReadBuffer.capacity());
          ByteBufferPool.returnObject(claimedReadBuffer);
        }
      } finally {
        peer.getWriteBufferLock().unlock();
      }
    }

    assertReaderBufferReadyForNextRead(peer, channel);

    return read;
  }

  /**
   * Invariant guard (TD009, T50 review finding, tightened in T53): {@code myReaderBuffer} must be
   * fully drained (position 0) before this per-reader-thread scratch buffer is reused to read the
   * next {@code Peer} this thread services (see the shared poll loop in {@link #run()}). Previously
   * this only threw when {@code limit != capacity} too, tolerating a dirty buffer whenever a read
   * happened to fill it to exactly capacity — any leftover ciphertext bytes there would be prefixed
   * onto the next peer's bytes and decrypted under that peer's session keys: a cross-peer
   * ciphertext-mixing window (theoretical — GCM authentication would almost certainly fail loudly
   * on the mismatched key rather than silently yield valid-looking plaintext — but a real gap in
   * the invariant nonetheless).
   *
   * <p>Analysis as of T53 (2026-07, after redpandaj#271/#272): every exception-free path through
   * {@link Peer#decryptInputData} ends in {@code ByteBuffer.compact()}, which always resets
   * position to 0 ({@link GcmFramedStreams#decrypt} drains {@code myReaderBuffer} into its own
   * {@code inbound} reassembly buffer unconditionally, before it can ever throw — see {@code
   * appendToInbound}). A decrypt that throws is cleared at the throw site in {@link
   * #readConnection}. No live path is known to reach this branch any more; it is kept as a
   * defensive invariant guard against future decrypt paths, not because one currently exists.
   *
   * <p>Unlike a bare throw, this clears the buffer and disconnects the connection of {@code peer}
   * that was read ({@code channel}) itself: {@code run()}'s generic {@code catch (Throwable e)}
   * only logs to Sentry, it does not touch {@code myReaderBuffer} or the peer — relying on the
   * caller to "handle" the exception would leave the dirty bytes in place for whichever peer this
   * thread services next, exactly the leak this guard exists to prevent. Package-private so {@code
   * ConnectionReaderThreadBufferIsolationTest} can drive it directly with a manually-prepared
   * buffer, without depending on a live decrypt failure to reach it.
   */
  void assertReaderBufferReadyForNextRead(Peer peer, SocketChannel channel)
      throws PeerProtocolException {
    if (myReaderBuffer.position() == 0) {
      return;
    }
    String staleState = myReaderBuffer.toString();
    myReaderBuffer.clear();
    peer.disconnectIfCurrent(
        channel, "myReaderBuffer left dirty after read (TD009 invariant guard)");
    throw new PeerProtocolException(
        "myReaderBuffer was not ready for the next read, cleared buffer and disconnected peer: "
            + staleState);
  }

  public static void sendHandshake(ServerContext serverContext, PeerInHandshake peerInHandshake) {

    ByteBuffer writeBuffer = ByteBufferPool.borrowObject(30);
    if (writeBuffer == null) {
      // borrowObject returns null when the pool cannot hand out a buffer at all. Without this
      // guard the next line NPEs and the connection is left half-open with no diagnosis.
      logger.warn("no buffer available for the handshake, closing the connection");
      try {
        peerInHandshake.getSocketChannel().close();
      } catch (IOException e) {
        logger.debug("could not close the connection after a failed handshake buffer borrow", e);
      }
      return;
    }
    String bufferBeforeWriting = writeBuffer.toString();

    try {
      writeBuffer.put(Server.MAGIC.getBytes());
      writeBuffer.put((byte) Server.VERSION);
      writeBuffer.put((byte) 0); // we are no light client
      writeBuffer.put(serverContext.getOwnNodeId().getBytes());
      writeBuffer.putInt(serverContext.getPort());
    } catch (BufferOverflowException e) {
      Log.sentry("bufferoverflow in put magic, buffer before: " + bufferBeforeWriting);
    }

    writeBuffer.flip();

    try {
      int write = peerInHandshake.getSocketChannel().write(writeBuffer);
      // System.out.println("written bytes of handshake: " + write);
      if (write != 30) {
        throw new RuntimeException("could not write all data for handshake...");
      }
    } catch (IOException e) {
      logger.debug("could not write the handshake, closing the connection", e);
      try {
        peerInHandshake.getSocketChannel().close();
      } catch (IOException ex) {
        logger.debug("could not close the connection after a failed handshake write", ex);
      }
    }

    writeBuffer.compact();
    ByteBufferPool.returnObject(writeBuffer);
  }

  public static void sendPublicKeyToPeer(
      ServerContext serverContext, PeerInHandshake peerInHandshake) {
    /** v23: 64-byte Ed25519/X25519 public export of our NodeId. */
    byte[] publicKey = serverContext.getNodeId().exportPublic();
    ByteBuffer buffer = ByteBuffer.allocate(1 + publicKey.length);

    buffer.put(Command.SEND_PUBLIC_KEY);
    buffer.put(publicKey);
    buffer.flip();

    try {
      long write = peerInHandshake.getSocketChannel().write(buffer);
      logger.debug("written bytes to SEND_PUBLIC_KEY: {}", write);
    } catch (IOException e) {
      logger.debug("could not send our public key", e);
    }
  }

  private static void requestPublicKey(PeerInHandshake peerInHandshake) {
    peerInHandshake.setStatus(1);
    ByteBuffer writeBuffer = ByteBuffer.allocate(1);

    writeBuffer.put(Command.REQUEST_PUBLIC_KEY);
    writeBuffer.flip();

    try {
      int write = peerInHandshake.getSocketChannel().write(writeBuffer);
      logger.debug("written bytes to REQUEST_PUBLIC_KEY: {}", write);
    } catch (IOException e) {
      logger.debug("could not request the peer's public key", e);
    }
  }

  @Override
  public void run() {

    Thread.currentThread().setName("ReaderThread");

    while (!Server.isShuttingDown() && run) {

      if (killThreadIfMaxThreadsReached()) {
        continue;
      }

      Peer peer = null;
      try {

        peer = nextPeer();

        int size = connectionHandler.peersToReadAndParse.size();
        if (size > 20) {
          logger.info("too many peers waiting for read: {}", size);
        }

        if (connectionHandler.peersToReadAndParse.peek() != null) {

          if (peekedAndFound < 0) {
            peekedAndFound = 0;
          }

          peekedAndFound++;

          if (peekedAndFound > 5) {

            connectionHandler.readerThreadLock.lock();
            if (connectionHandler.readerThreads.size() < maxThreads) {

              try {
                ConnectionReaderThread connectionReaderThread =
                    new ConnectionReaderThread(connectionHandler, serverContext, STD_TIMEOUT);
                connectionHandler.readerThreads.add(connectionReaderThread);
                Log.put("threads now: " + connectionHandler.readerThreads.size(), -10);
              } catch (Throwable e) {
                maxThreads = maxThreads - 1;
                logger.warn(
                    "could not start another reader thread, reducing max threads to {}",
                    maxThreads,
                    e);
              }
            }
            connectionHandler.readerThreadLock.unlock();

            if (peekedAndFound > 0) {
              peekedAndFound = 0;
            }
          }
        } else {
          peekedAndFound--;
          if (peekedAndFound > 0) {
            peekedAndFound = 0;
          }
          if (peekedAndFound < -5) {
            peekedAndFound = -5;
          }

          if (timeout != -1 && peekedAndFound < -5) {
            connectionHandler.readerThreadLock.lock();
            run = false;
            connectionHandler.readerThreads.remove(this);
            connectionHandler.readerThreadLock.unlock();
            Log.put(
                "last time this thead will run, threads afterwards: "
                    + connectionHandler.readerThreads.size(),
                -10);
          }
        }

      } catch (InterruptedException ex) {
        if (!connectionHandler.isClosed()) {
          Log.putStd("interrupted, finish thread...");
        }
        run = false;
        continue;
      } catch (Throwable e) {
        logger.error("uncaught throwable in the connection reader loop", e);
      }

      if (peer == null) {
        // this thread can be destroyed, a new one will be started if needed
        run = false;
        connectionHandler.readerThreadLock.lock();
        connectionHandler.readerThreads.remove(this);
        Log.put("threads now: " + connectionHandler.readerThreads.size(), -10);
        connectionHandler.readerThreadLock.unlock();
        continue;
      }

      long cycleStartNanos = System.nanoTime();

      try {
        readConnection(peer);
      } catch (PeerProtocolException e) {
        // readConnection() has already disconnected the connection it read from
        Log.sentry(e);
      } catch (Throwable e) {
        Log.sentry(e);
      }

      // nanoTime, not currentTimeMillis: the phases are measured with it, and a wall-clock total
      // would also fire (or not fire) on an NTP step instead of on a real stall.
      long diff = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - cycleStartNanos);

      if (diff > 5000L) {
        // What is measured here is the wall-clock duration of the whole readConnection() call —
        // socket read, buffer borrow, decrypt and the dispatch of every command in that read —
        // and it therefore includes any time spent BLOCKED on a lock, not just CPU time spent
        // parsing. The old wording ("command took over 5 seconds to parse") claimed the opposite
        // and sent REDPANDAJ-2DQ through two triage cycles that looked for slow parsing on weak
        // (ARM) hardware. The actual cause of those 2028 events was lock starvation: PeerJobs
        // held the PeerList read lock across a 20 ms-per-peer sleep loop (5643 ms with the ~280
        // peers a seed node had accumulated), and both observed commands wait on exactly that
        // lock — PING via InboundCommandProcessor.handlePing -> PeerList.contains, and
        // FLASCHENPOST_PUT via GMParser.parse's peer-list/NodeStore read locks. Fixed in #293
        // (TD026), pressure removed at the source in #294 (T86 peer-list bloat).
        //
        // The peer and the last successfully-parsed command byte are included (unsigned, since
        // command bytes go up to 161 and print negative as a plain signed byte) so the event is
        // self-explanatory without having to correlate timestamps against other log lines. Note
        // peer.lastCommand reflects the last command parsed in this read batch, which is the
        // stalling one only if a single command was processed; if several commands were parsed
        // in one read(), an earlier one in the same batch may be the culprit.
        //
        // TD226: the phases are reported separately now (see the fields at the top of the class).
        // Sentry has 2029 of these events since 2026-07-12 and 43% of them come from the two x86
        // nodes, so "the aarch64 Raspi is slow at decrypt" cannot be the whole story; the split is
        // what decides between decrypt cost, lock wait and a real stall on the next occurrence.
        Log.sentry(
            slowReadCycleMessage(
                diff,
                TimeUnit.NANOSECONDS.toMillis(lastReadNanos),
                TimeUnit.NANOSECONDS.toMillis(lastLockWaitNanos),
                TimeUnit.NANOSECONDS.toMillis(lastDecryptNanos),
                TimeUnit.NANOSECONDS.toMillis(lastDispatchNanos),
                Byte.toUnsignedInt(peer.lastCommand),
                String.valueOf(peer)));
      }

      connectionHandler.doneRead.add(peer);

      connectionHandler.selector.wakeup();
    }
    if (connectionHandler.isClosed() || Server.isShuttingDown()) {
      leave();
    }
  }

  /** The next peer to read, null after the timeout; interrupted once the handler is closed. */
  private Peer nextPeer() throws InterruptedException {
    connectionHandler.readerThreadLock.lock();
    try {
      if (connectionHandler.isClosed()) {
        throw new InterruptedException();
      }
      waiting = Thread.currentThread();
    } finally {
      connectionHandler.readerThreadLock.unlock();
    }
    try {
      if (timeout == -1) {
        // will never return null: one reader always stays
        return connectionHandler.peersToReadAndParse.take();
      }
      return connectionHandler.peersToReadAndParse.poll(timeout, TimeUnit.SECONDS);
    } finally {
      connectionHandler.readerThreadLock.lock();
      try {
        waiting = null;
        if (connectionHandler.isClosed()) {
          // it came too late for the wait and must not close the channel of the next read
          Thread.interrupted();
        }
      } finally {
        connectionHandler.readerThreadLock.unlock();
      }
    }
  }

  /**
   * Wakes this reader if it waits for work; one at work is left alone. The caller holds the reader
   * thread lock.
   */
  void interruptIfWaiting() {
    if (waiting != null) {
      waiting.interrupt();
    }
  }

  private void leave() {
    connectionHandler.readerThreadLock.lock();
    try {
      connectionHandler.readerThreads.remove(this);
    } finally {
      connectionHandler.readerThreadLock.unlock();
    }
  }

  /**
   * The watchdog line of a read cycle that took longer than 5 s, split per phase (TD226).
   *
   * <p>{@code read} is the {@code channel.read()} itself, {@code lockWait} the sum of both waits
   * for the peer's {@code writeBufferLock} that guards the plaintext buffer (claim and restore),
   * {@code decrypt} the GCM decrypt of the bytes just read and {@code dispatch} the parsing and
   * handling of every command in them — the phase that contains the peer-list and NodeStore read
   * locks the handlers take, i.e. the one that carried the lock starvation of TD026/#293.
   *
   * <p>The four numbers do not have to add up to the total. The remainder is what is deliberately
   * not measured: the buffer borrow from the pool, the invariant check, the backoff of a zero-byte
   * read, and the error handling of the caller ({@code Log.sentry} after a {@code
   * PeerProtocolException}, which can itself block). A total with four small phases therefore means
   * "the time went somewhere on those paths", not "nowhere".
   *
   * <p>Static and string-typed so the format can be pinned by a unit test without a live socket.
   */
  static String slowReadCycleMessage(
      long totalMs,
      long readMs,
      long lockWaitMs,
      long decryptMs,
      long dispatchMs,
      int lastCommandByte,
      String peer) {
    return ("read cycle took over 5 seconds: %d ms total (socket read %d ms, readBuffer lock wait"
            + " %d ms, decrypt %d ms, dispatch %d ms — the dispatch phase includes the time its"
            + " handlers spend blocked on the peer-list and NodeStore locks), last parsed command"
            + " byte: %d, peer: %s")
        .formatted(totalMs, readMs, lockWaitMs, decryptMs, dispatchMs, lastCommandByte, peer);
  }

  private boolean killThreadIfMaxThreadsReached() {
    int threadSize = 1;
    connectionHandler.readerThreadLock.lock();
    try {
      threadSize = connectionHandler.readerThreads.size();
      if (threadSize > maxThreads) {
        run = false;
        connectionHandler.readerThreads.remove(this);
        Log.put("threads now: " + connectionHandler.readerThreads.size(), -10);
        return true;
      }
    } finally {
      connectionHandler.readerThreadLock.unlock();
    }

    if (threadSize != lastThreadSize) {
      peekedAndFound = 0;
    }
    lastThreadSize = connectionHandler.readerThreads.size();
    return false;
  }

  public static String readString(ByteBuffer byteBuffer, int length) {

    if (byteBuffer.limit() - byteBuffer.arrayOffset() < length) {
      return null; // not enough bytes rdy!
    }
    byteBuffer.position(byteBuffer.position() + length);
    return new String(byteBuffer.array(), byteBuffer.arrayOffset(), length);
  }
}
