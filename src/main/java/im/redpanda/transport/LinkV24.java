package im.redpanda.transport;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.ops.SourceRateLimiter;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeFailureV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.security.GeneralSecurityException;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * One protocol-24 connection: its socket, queues and life cycle. The attachment of its selector key
 * from the first to the last event.
 *
 * <p><b>Threads.</b> The selector thread only moves bytes: it connects, reads and drains the write
 * queue. Everything that parses or computes is a task of this link, and the tasks of a link run one
 * after another on the workers of {@link LinksV24} (its own ones once established or dialled, see
 * {@link LinksV24#execute}); only they touch the handshake, the keys and the frame reader. While a
 * read is being processed the link does not read on, which bounds what it buffers and slows the
 * sender down.
 *
 * <p>An accepted link may hold traffic of the dialer until it has authenticated it. The task that
 * does so takes the first {@link #HELD_PER_TASK} bytes of it on the thread it is on; the rest runs
 * as further tasks of the then established link, on the own workers. Nothing that came later is
 * looked at before the held frames are gone.
 *
 * <p><b>Commands.</b> Other frames than {@code PING} and {@code PONG} are commands, run one after
 * another, each as a task of its own, so that what a command sends is sealed before the next one
 * starts; the link is not read while one runs or waits. A light client's link runs on a pool of its
 * own.
 *
 * <p><b>Back-pressure</b>, for light clients only: while more than {@link #BACKPRESSURE_BYTES} wait
 * to go out, no further command is started and nothing more is read. As no frame is opened then,
 * the bytes the socket takes count as a sign of life in that time. Links between nodes are always
 * read, as two nodes that both stop reading would never drain; a node that asks for large answers
 * faster than its line takes them is closed for its full write queue.
 *
 * <p><b>Liveness.</b> Every opened frame of the other side is a sign of life; without one for the
 * timeout the link is closed. A node is pinged when no PONG has come for a while, so that it also
 * hears from a node that is busy receiving; a light client only after {@link
 * LinksV24#CLIENT_PING_AFTER_NANOS} of silence. PINGs are answered at most {@link
 * LinksV24.Config#pingBurst} at once, then one a second; further ones are skipped.
 *
 * <p><b>State.</b> {@code HANDSHAKING -> ESTABLISHED | CLOSED}, {@code ESTABLISHED -> CLOSED}. A
 * link is established once the other side has authenticated this one too: the accepting side when
 * the handshake is done, the dialing side only with the first traffic frame it opens, because until
 * then the other side may still refuse it. Becoming established and {@link #expire()} compete on
 * the same value, so exactly one wins. {@link #close} works once and from any thread; it takes no
 * lock of another object while holding one of its own. The keys are erased by the worker that uses
 * them.
 */
final class LinkV24 implements HalfOpenConnection {

  private static final Logger logger = LogManager.getLogger();

  /** After the burst of the configuration, one PING is answered per this time. */
  private static final long PING_REFILL_NANOS = TimeUnit.SECONDS.toNanos(1);

  /** How much one read event takes from the socket. */
  static final int READ_CHUNK = 8 * 1024;

  /**
   * With more than this waiting to go out, the link of a light client starts no command and reads
   * no more.
   */
  static final int BACKPRESSURE_BYTES = 64 * 1024;

  /** How much of the held frames one task takes before it gives its thread back. */
  private static final int HELD_PER_TASK = 8 * 1024;

  enum State {
    HANDSHAKING,
    ESTABLISHED,
    CLOSED
  }

  private final LinksV24 links;
  private final SocketChannel channel;

  /** Where an accepted link comes from; null for a dialled one. */
  private final InetAddress address;

  private final SourceRateLimiter.Source source;
  private final String aggregate;
  private final boolean dialer;

  /** The pin of the dialled address; null if it is not pinned. */
  private final SeedPins.Pin pin;

  /** The dialled peer; null on the accepting side. */
  private final Peer peer;

  private final String ip;
  private final int port;
  private final long createdNanos;
  private final AtomicReference<State> state = new AtomicReference<>(State.HANDSHAKING);

  private volatile SelectionKey key;

  /** Stays true after the link has closed. */
  private volatile boolean wasEstablished;

  /** The tasks of this link; {@code running} while a worker has them. Guarded by itself. */
  private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();

  private boolean running;

  /**
   * Guards {@link #writeQueue}, {@link #queuedBytes} and {@link #unsealedBytes}; held for
   * non-blocking writes only.
   */
  private final ReentrantLock writeLock = new ReentrantLock();

  private final ArrayDeque<ByteBuffer> writeQueue = new ArrayDeque<>();
  private int queuedBytes;

  /** The frames of {@link #send} that wait to be sealed, as long as they will be on the wire. */
  private int unsealedBytes;

  /** Set while the link is not read because too much waits to go out. */
  private final AtomicBoolean stalled = new AtomicBoolean();

  private volatile int tagLength;

  /** The peer of this link for what the node starts itself; set once attached. */
  private volatile ServicePeerV24 servicePeer;

  /** The peer whose frames go out on this very link: the one for answers. */
  private volatile ServicePeerV24 answerPeer;

  private final AtomicLong commandsSkipped = new AtomicLong();

  // used by the tasks only
  /** Opened commands that have not run yet. */
  private final ArrayDeque<EstablishedV24.Received> commands = new ArrayDeque<>();

  /** Whether the running task is on the workers for links that are not established yet. */
  private boolean strangerTask;

  private boolean attached;

  private final FrameReaderV24 reader = new FrameReaderV24();
  private HandshakeV24 handshake;
  private EstablishedV24 established;
  private IdentitySpeaker speaker;

  /** Whether held frames are left, and whether a PING among those taken is still to be answered. */
  private boolean holding;

  private boolean heldPing;

  /** How many PINGs may be answered now, and when that number last grew. */
  private int pingAllowance;

  private long pingRefillNanos;

  private volatile Fingerprint peerFingerprint;

  /** What the exchange of the crypto policy knows of this link; set with the handshake done. */
  private volatile PolicyExchangeV24.State policyState;

  /** The port the hello of an accepted node named, 0 if none. */
  private volatile int peerListenPort;

  /** What the exchange of key bundles knows of this link. */
  private final BundleExchangeV24.State bundleState = new BundleExchangeV24.State();

  /** Whether this dialer has shown the other side all it judges: identity or suite refusal. */
  private volatile boolean flightSent;

  /** The attempts counted for the peer when its dial succeeded, that one included. */
  private volatile int dialAttempts;

  /**
   * The node this link is in {@link NodeLinksV24} with: a dialled link from its reservation on, an
   * accepted one once established. Null for a light client.
   */
  private volatile Fingerprint node;

  /** Set by {@link NodeLinksV24} for a link that is one too many. */
  private volatile boolean duplicate;

  /** Whether the other side showed an identity; false for a light client. */
  private volatile boolean nodePeer;

  private volatile long lastPongNanos;
  private volatile long lastPingNanos;

  /** When the last frame was opened, or the link was established. */
  private volatile long lastFrameNanos;

  /** When bytes of the other side were last read from the socket; a long frame takes many reads. */
  private volatile long lastReadNanos;

  /** When the socket last took bytes while the link was not read; see {@link #tick}. */
  private volatile long lastDrainNanos;

  private final AtomicLong pingsReceived = new AtomicLong();
  private final AtomicLong pongsReceived = new AtomicLong();
  private final AtomicLong pingsSkipped = new AtomicLong();
  private final AtomicBoolean pingQueued = new AtomicBoolean();
  private final AtomicBoolean attemptTakenBack = new AtomicBoolean();

  /** Set for a dialled link closed because the other side is at fault. */
  private volatile boolean atFault;

  /** A link this node dials for {@code peer}. */
  LinkV24(LinksV24 links, SocketChannel channel, Peer peer, String ip, int port) {
    this(links, channel, peer, ip, port, (SeedPins.Pin) null);
  }

  /** A link this node dials for {@code peer}, to an address with a pinned identity. */
  LinkV24(LinksV24 links, SocketChannel channel, Peer peer, String ip, int port, SeedPins.Pin pin) {
    this(links, channel, peer, ip, port, pin, null);
  }

  /** A link this node has accepted from {@code address}. */
  LinkV24(LinksV24 links, SocketChannel channel, InetAddress address, int port) {
    this(links, channel, null, address.getHostAddress(), port, null, address);
  }

  private LinkV24(
      LinksV24 links,
      SocketChannel channel,
      Peer peer,
      String ip,
      int port,
      SeedPins.Pin pin,
      InetAddress address) {
    this.pin = pin;
    this.address = address;
    this.source = address == null ? null : SourceRateLimiter.sourceOf(address);
    this.aggregate = address == null ? null : SourceRateLimiter.aggregateOf(address);
    this.links = links;
    this.channel = channel;
    this.dialer = peer != null;
    this.peer = peer;
    this.ip = ip;
    this.port = port;
    this.createdNanos = links.nanoTime();
  }

  // ---------------------------------------------------------------------------------------------
  // called by the thread that opened the connection

  /**
   * Registers the channel with the selector and starts the handshake: at once, or on the connect
   * event if {@code connectPending}.
   */
  void register(boolean connectPending) throws IOException {
    SelectionKey registered = channel.register(links.connectionHandler().selector, 0, this);
    key = registered;
    if (state.get() == State.CLOSED) {
      registered.cancel();
      return;
    }
    if (connectPending) {
      registered.interestOps(SelectionKey.OP_CONNECT);
    } else if (dialer) {
      submit(this::start);
    } else {
      registered.interestOps(SelectionKey.OP_READ);
    }
    links.connectionHandler().selector.wakeup();
  }

  // ---------------------------------------------------------------------------------------------
  // selector thread

  void onSelected(SelectionKey selected) {
    try {
      if (selected.isConnectable()) {
        connected(selected);
      }
      if (selected.isValid() && selected.isReadable()) {
        read(selected);
      }
      if (selected.isValid() && selected.isWritable()) {
        flush(selected);
      }
    } catch (IOException e) {
      sparedIfRefused();
      close("I/O error: " + e.getMessage());
    } catch (CancelledKeyException e) {
      close("selection key cancelled");
    }
  }

  private void connected(SelectionKey selected) throws IOException {
    if (!channel.finishConnect()) {
      close("could not connect");
      return;
    }
    selected.interestOps(0);
    submit(this::start);
  }

  private void read(SelectionKey selected) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(READ_CHUNK);
    int read = channel.read(buffer);
    if (read < 0) {
      sparedIfRefused();
      close("closed by the other side");
      return;
    }
    if (read == 0) {
      return;
    }
    links.serverContext().addInBytes(read);
    // here and not in the task: a wait for a worker is not silence of the other side
    lastReadNanos = links.nanoTime();
    selected.interestOpsAnd(~SelectionKey.OP_READ);
    byte[] bytes = new byte[read];
    buffer.flip().get(bytes);
    submit(() -> received(bytes));
  }

  private void flush(SelectionKey selected) throws IOException {
    writeLock.lock();
    try {
      while (!writeQueue.isEmpty()) {
        ByteBuffer next = writeQueue.peek();
        int written = channel.write(next);
        queuedBytes -= written;
        links.serverContext().addOutBytes(written);
        // set for light clients only, see backedUp()
        if (written > 0 && stalled.get()) {
          lastDrainNanos = links.nanoTime();
        }
        if (next.hasRemaining()) {
          return;
        }
        writeQueue.poll();
      }
      selected.interestOpsAnd(~SelectionKey.OP_WRITE);
    } finally {
      writeLock.unlock();
      resumeIfDrained();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // tasks

  /** Queues a task of this link. */
  private void submit(Runnable task) {
    synchronized (tasks) {
      tasks.add(task);
      if (running) {
        return;
      }
      running = true;
    }
    execute();
  }

  private void execute() {
    boolean lightClient = !dialer && wasEstablished && !nodePeer;
    boolean own = dialer || wasEstablished;
    Runnable task =
        () -> {
          strangerTask = !own;
          runTask();
        };
    if (!(lightClient ? links.executeLightClient(task) : links.execute(own, task))) {
      // the node stops; this thread has the link as a worker would, and running stays set
      eraseKeys();
    }
  }

  /** Runs one task and hands the link back to the pool if there is another one. */
  private void runTask() {
    Runnable task;
    synchronized (tasks) {
      task = tasks.poll();
    }
    try {
      if (task != null) {
        task.run();
      }
    } catch (Throwable e) {
      // whatever it is, it ends this link and no other
      close("internal error");
      logger.warn("protocol 24 link with {}:{} failed", ip, port, e);
    } finally {
      if (state.get() == State.CLOSED) {
        // what is still held back will not run
        commands.clear();
        eraseKeys();
      }
      boolean more;
      synchronized (tasks) {
        more = !tasks.isEmpty();
        running = more;
      }
      if (more) {
        execute();
      }
    }
  }

  private void start() {
    if (state.get() != State.HANDSHAKING) {
      return;
    }
    if (!createHandshake()) {
      return;
    }
    try {
      handshake.start().forEach(this::write);
    } catch (HandshakeRejectedV24 e) {
      giveUp(e);
      return;
    }
    arm(SelectionKey.OP_READ);
  }

  private boolean createHandshake() {
    Optional<HandshakeV24.Environment> environment = links.environment();
    Optional<IdentitySpeaker> own = links.speaker();
    if (environment.isEmpty() || own.isEmpty()) {
      close("not ready");
      return false;
    }
    speaker = own.get();
    handshake =
        dialer
            ? HandshakeV24.dialer(
                environment.get(),
                speaker,
                links.listenPort(),
                pin == null ? null : pin.fingerprint())
            : HandshakeV24.acceptor(environment.get(), speaker);
    return true;
  }

  private void received(byte[] bytes) {
    if (state.get() == State.CLOSED
        || (handshake == null && established == null && !createHandshake())) {
      return;
    }
    reader.feed(bytes);
    processInput();
  }

  /**
   * Processes what the reader has and runs its commands, then reads on; held frames come first.
   * While the link is backed up, the frames already read are opened but no command is run.
   */
  private void processInput() {
    try {
      while (state.get() != State.CLOSED && !holding) {
        if (!commands.isEmpty() && !backedUp()) {
          if (strangerTask) {
            submit(this::processInput);
            return;
          }
          run(commands.poll());
          // one command per task: what it sends is sealed, and other links have their turn
          submit(this::processInput);
          return;
        } else if (!processNextFrame()) {
          // one frame at a time: the state decides about the next header
          break;
        }
      }
    } catch (HandshakeRejectedV24 e) {
      giveUp(e);
      return;
    } catch (GeneralSecurityException e) {
      close("cannot seal: " + e.getMessage());
      return;
    }
    if (!holding) {
      readOn();
    }
  }

  private void readOn() {
    if (backedUp()) {
      stalled.set(true);
      // what has drained before the flag was set is not told again
      resumeIfDrained();
    } else if (state.get() != State.CLOSED && !commands.isEmpty()) {
      // they were held back and the queue has drained since: nothing else would run them
      submit(this::processInput);
    } else {
      arm(SelectionKey.OP_READ);
    }
  }

  private boolean backedUp() {
    return state.get() == State.ESTABLISHED && isLightClient() && backlog() > BACKPRESSURE_BYTES;
  }

  private void resumeIfDrained() {
    if (stalled.get() && !backedUp() && stalled.compareAndSet(true, false)) {
      submit(this::processInput);
    }
  }

  private void run(EstablishedV24.Received command) {
    ServicePeerV24 peerOfNode = servicePeer;
    ServicePeerV24 answer = answerPeer;
    // a link that is one too many is not attached and about to close
    if (answer == null
        || !links.commands().dispatch(this, command.type(), peerOfNode, answer, command.body())) {
      commandsSkipped.incrementAndGet();
    }
  }

  private boolean processNextFrame() throws GeneralSecurityException {
    Optional<FrameReaderV24.Frame> next =
        established == null
            ? reader.next(handshake::accepts, handshake::minimumLength, handshake::holds)
            : reader.next(
                established::accepts, established.minimumLength(), established::maxLength);
    if (next.isEmpty()) {
      return false;
    }
    if (established == null) {
      List<byte[]> send = handshakeFrame(next.get());
      Optional<EstablishedV24> result = handshake.established();
      if (result.isEmpty()) {
        send.forEach(this::write);
      } else {
        finish(result.get(), send);
      }
    } else {
      traffic(next.get());
    }
    return true;
  }

  /**
   * Hands one frame to the handshake. A dial that has brought this node a newer policy is not one
   * to count as failed: the next one can connect.
   */
  private List<byte[]> handshakeFrame(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
    boolean appliedBefore = handshake.appliedPolicy();
    try {
      List<byte[]> send = handshake.receive(frame);
      if (dialer && frame.type() == FrameTypeV24.ALERT) {
        // the node's policy has been answered with the own one: what follows is its refusal
        flightSent = true;
      }
      return send;
    } finally {
      if (dialer && !appliedBefore && handshake.appliedPolicy()) {
        takeBackDialAttempt();
      }
    }
  }

  private void finish(EstablishedV24 result, List<byte[]> send) throws GeneralSecurityException {
    if (speaker.fingerprint().equals(result.peer().orElse(null))) {
      result.close();
      connectedToOurselves();
      return;
    }
    established = result;
    tagLength = result.minimumLength();
    policyState = new PolicyExchangeV24.State(handshake.terms());
    peerListenPort = handshake.peerListenPort();
    handshake = null;
    if (dialer) {
      if (!reserve(result.peer().orElseThrow())) {
        close("another link to this node");
        return;
      }
      // the other side has not judged this one yet: traffic() establishes the link
      flightSent = true;
      send.forEach(this::write);
      // the answer is due at once, also from a node that had nothing to send of its own
      write(established.seal(FrameTypeV24.PING, new byte[0]));
    } else if (establish()) {
      send.forEach(this::write);
      ping();
      // what the dialer has sent ahead goes before anything that is still in the reader
      holding = true;
      takeHeld();
    }
  }

  /**
   * Takes held frames up to {@link #HELD_PER_TASK} bytes and queues a task for the rest. All held
   * PINGs get one PONG, after the last frame.
   */
  private void takeHeld() throws GeneralSecurityException {
    int taken = 0;
    while (state.get() != State.CLOSED) {
      if (taken >= HELD_PER_TASK) {
        submit(this::takeMoreHeld);
        return;
      }
      Optional<FrameReaderV24.Frame> next = established.nextEarly();
      if (next.isEmpty()) {
        holding = false;
        if (heldPing) {
          write(established.seal(FrameTypeV24.PONG, new byte[0]));
        }
        return;
      }
      taken += FrameReaderV24.HEADER_LENGTH + next.get().body().length;
      if (opened(next.get()) == EstablishedV24.Kind.PING) {
        heldPing = true;
      }
    }
  }

  private void takeMoreHeld() {
    if (state.get() == State.CLOSED) {
      return;
    }
    try {
      takeHeld();
    } catch (HandshakeRejectedV24 e) {
      giveUp(e);
      return;
    } catch (GeneralSecurityException e) {
      close("cannot seal: " + e.getMessage());
      return;
    }
    if (!holding) {
      processInput();
    }
  }

  /**
   * The node is authenticated and this side has shown nothing of itself yet: the peer learns who is
   * at its address, and the link takes its place in the books.
   */
  private boolean reserve(Fingerprint authenticated) {
    node = authenticated;
    peer.authenticatedV24(authenticated, links.nanoTime());
    return links.reserve(this, authenticated);
  }

  /**
   * The one step from HANDSHAKING to ESTABLISHED.
   *
   * @return false if the link expired or was closed first; the worker erases the keys then
   */
  private boolean establish() {
    Fingerprint fingerprint = established.peer().orElse(null);
    nodePeer = fingerprint != null;
    // before the state: a tick that sees ESTABLISHED must not see a silent link
    lastPongNanos = links.nanoTime();
    lastPingNanos = lastPongNanos;
    lastDrainNanos = lastPongNanos;
    lastFrameNanos = lastPongNanos;
    lastReadNanos = lastPongNanos;
    pingRefillNanos = lastPongNanos;
    pingAllowance = links.pingBurst();
    if (!state.compareAndSet(State.HANDSHAKING, State.ESTABLISHED)) {
      return false;
    }
    wasEstablished = true;
    peerFingerprint = fingerprint;
    node = fingerprint;
    links.authenticated(this, speaker.fingerprint());
    if (peer != null) {
      handOver();
    }
    if (!duplicate) {
      logger.info(
          "protocol 24 link established with {}:{}, fingerprint {}, suite {}{}",
          ip,
          port,
          fingerprint == null ? "none (light client)" : fingerprint,
          established.suiteName(),
          established.suiteSunset() ? " (SUNSET)" : "");
      if (established.suiteSunset()) {
        links.reportSunsetSuite(ip, port, established.suiteName());
      }
    }
    return true;
  }

  private void handOver() {
    peer.writeBufferLock.lock();
    try {
      if (peer.linkV24 != this) {
        return;
      }
      dialAttempts = peer.retries;
      peer.retries = 0;
      peer.isConnecting = false;
      peer.setLastPongReceived(System.currentTimeMillis());
    } finally {
      peer.writeBufferLock.unlock();
    }
    links.dialSucceeded(peer, ip, port);
  }

  private void connectedToOurselves() {
    logger.info("connected to ourselves, disconnecting");
    if (peer != null) {
      links.forget(peer);
    }
    close("connected to ourselves");
  }

  private void traffic(FrameReaderV24.Frame frame) throws GeneralSecurityException {
    if (opened(frame) == EstablishedV24.Kind.PING && mayAnswerPing()) {
      write(established.seal(FrameTypeV24.PONG, new byte[0]));
    }
  }

  /** Takes one answer out of the allowance; a PING above it is counted and not answered. */
  private boolean mayAnswerPing() {
    long now = links.nanoTime();
    long grown = (now - pingRefillNanos) / PING_REFILL_NANOS;
    pingRefillNanos += grown * PING_REFILL_NANOS;
    pingAllowance = (int) Math.min(links.pingBurst(), pingAllowance + grown);
    if (pingAllowance == links.pingBurst()) {
      pingRefillNanos = now;
    }
    if (pingAllowance == 0) {
      pingsSkipped.incrementAndGet();
      return false;
    }
    pingAllowance--;
    return true;
  }

  /** Opens one traffic frame and does all it asks for but the answer to a PING. */
  private EstablishedV24.Kind opened(FrameReaderV24.Frame frame) throws GeneralSecurityException {
    EstablishedV24.Received result = established.receive(frame);
    // before the counts: whoever sees this frame counted must also see its time
    long now = links.nanoTime();
    lastFrameNanos = now;
    // a dialled link: the first traffic frame shows that the other side has accepted this node
    if (state.get() == State.HANDSHAKING && established.trafficReceived() && !establish()) {
      return EstablishedV24.Kind.SKIPPED;
    }
    if (result.kind() == EstablishedV24.Kind.PING) {
      pingsReceived.incrementAndGet();
    } else if (result.kind() == EstablishedV24.Kind.PONG) {
      // before the count: whoever sees this PONG counted must also see its time
      lastPongNanos = now;
      pongsReceived.incrementAndGet();
      ServicePeerV24 answered = servicePeer;
      if (answered != null) {
        answered.setLastPongReceived(System.currentTimeMillis());
      }
    }
    if (result.kind() == EstablishedV24.Kind.COMMAND) {
      commands.add(result);
    }
    result.reply().forEach(this::write);
    // only now has the other side shown that it takes services: see the limit on early frames
    if (!attached && state.get() == State.ESTABLISHED) {
      attached = true;
      links.attach(this);
    }
    return result.kind();
  }

  // ---------------------------------------------------------------------------------------------
  // any thread

  /** Whether a body of this length stays within the frame limit of the command. */
  boolean fits(byte type, int bodyLength) {
    return (long) bodyLength + tagLength <= CommandV24.maxLength(type);
  }

  /**
   * Queues one command for the other side; a task of this link seals it.
   *
   * @return false if the link is not established, the command is not one to send to this side or
   *     too long, or so much waits already that the link is closed
   */
  boolean send(byte type, byte[] body) {
    if (state.get() != State.ESTABLISHED) {
      return false;
    }
    CommandV24.Direction direction =
        nodePeer ? CommandV24.Direction.NODE : CommandV24.Direction.TO_CLIENT;
    if (CommandV24.of(type).filter(command -> command.allows(direction)).isEmpty()) {
      logger.debug("command {} is none to send to {}:{}", type & 0xFF, ip, port);
      return false;
    }
    long length = (long) body.length + tagLength;
    if (length > CommandV24.maxLength(type)) {
      logger.warn(
          "command {} of {} bytes is too long for protocol 24, dropped", type & 0xFF, body.length);
      return false;
    }
    int size = FrameReaderV24.HEADER_LENGTH + (int) length;
    boolean full;
    writeLock.lock();
    try {
      // what waits already counts, not this frame: a single frame always goes
      full = queuedBytes + unsealedBytes > links.writeQueueLimit();
      if (!full) {
        unsealedBytes += size;
      }
    } finally {
      writeLock.unlock();
    }
    if (full) {
      close("write queue full");
      return false;
    }
    byte[] copy = body.clone();
    submit(() -> sealAndWrite(type, copy, size));
    return true;
  }

  private void sealAndWrite(byte type, byte[] body, int size) {
    if (state.get() != State.ESTABLISHED) {
      return;
    }
    try {
      write(established.seal(type, body), size);
    } catch (GeneralSecurityException e) {
      close("cannot seal: " + e.getMessage());
    }
    resumeIfDrained();
  }

  private void ping() {
    pingQueued.set(false);
    if (state.get() != State.ESTABLISHED) {
      return;
    }
    lastPingNanos = links.nanoTime();
    try {
      write(established.seal(FrameTypeV24.PING, new byte[0]));
    } catch (GeneralSecurityException e) {
      close("cannot seal: " + e.getMessage());
    }
  }

  /** Puts a sealed or plaintext frame on the wire; the order of the calls is the order there. */
  private void write(byte[] frame) {
    write(frame, 0);
  }

  /**
   * @param unsealed what {@link #send} has counted for this frame, or 0
   */
  private void write(byte[] frame, int unsealed) {
    ByteBuffer buffer = ByteBuffer.wrap(frame);
    String problem = null;
    writeLock.lock();
    try {
      unsealedBytes -= unsealed;
      if (state.get() == State.CLOSED) {
        return;
      }
      // a frame of send() was judged when it was queued
      boolean full = unsealed == 0 && queuedBytes > links.writeQueueLimit();
      if (writeQueue.isEmpty()) {
        links.serverContext().addOutBytes(channel.write(buffer));
      }
      if (buffer.hasRemaining()) {
        if (full) {
          problem = "write queue full";
        } else {
          writeQueue.add(buffer);
          queuedBytes += buffer.remaining();
          arm(SelectionKey.OP_WRITE);
        }
      }
    } catch (IOException e) {
      problem = "could not write: " + e.getMessage();
    } finally {
      writeLock.unlock();
    }
    if (problem != null) {
      close(problem);
    }
  }

  /** Adds an interest and wakes the selector, which would not see it before its next select. */
  private void arm(int operation) {
    SelectionKey current = key;
    if (current == null || state.get() == State.CLOSED) {
      return;
    }
    try {
      current.interestOpsOr(operation);
      current.selector().wakeup();
    } catch (CancelledKeyException e) {
      // closed: nothing to read or write any more
      logger.debug("selection key of {}:{} was cancelled", ip, port, e);
    }
  }

  private void giveUp(HandshakeRejectedV24 rejection) {
    // an accepted link whose handshake is still running: it was a message of the other side
    if (!dialer && established == null && rejection.failure().countsAgainstSource()) {
      links.failedHandshake(this);
    }
    if (rejection.failure() == HandshakeFailureV24.NO_COMMON_SUITE
        && handshake != null
        && !handshake.appliedPolicy()) {
      links.reportNoCommonSuite();
    }
    if (rejection.failure() == HandshakeFailureV24.PIN_MISMATCH) {
      links.reportPinMismatch(ip, port, pin, rejection.found());
    }
    if (dialer && refusedByPolicy(rejection.failure())) {
      spare();
    }
    close(rejection.failure().name());
  }

  /** What a change of the policy can cause between two honest nodes. */
  private static boolean refusedByPolicy(HandshakeFailureV24 failure) {
    return failure == HandshakeFailureV24.NO_COMMON_SUITE
        || failure == HandshakeFailureV24.SUITE_NOT_ACCEPTED
        || failure == HandshakeFailureV24.BUNDLE_UNACCEPTABLE
        || failure == HandshakeFailureV24.REF_OUTDATED;
  }

  /**
   * The other side has ended a dial after it had all to judge it by, without saying why: shortly
   * after a change of the policy that is taken for a refusal because of it.
   */
  private void sparedIfRefused() {
    if (dialer && flightSent && !wasEstablished && state.get() != State.CLOSED) {
      spare();
    }
  }

  /** Does not count this dial as failed if the policy changed a short while ago. */
  private void spare() {
    if (links.inPolicyGrace()) {
      takeBackDialAttempt();
    }
  }

  private void eraseKeys() {
    if (handshake != null) {
      handshake.abort();
      handshake = null;
    }
    if (established != null) {
      established.close();
    }
  }

  // ---------------------------------------------------------------------------------------------
  // life cycle, any thread

  /** Once a tick: the liveness of an established link. */
  void tick(long now) {
    if (state.get() != State.ESTABLISHED) {
      return;
    }
    // a light client that still takes what waits for it is alive: its frames are not read meanwhile
    if (Math.min(now - lastFrameNanos, now - lastDrainNanos) > links.pongTimeoutNanos()) {
      close("no sign of life");
    } else if (pingDue(now) && pingQueued.compareAndSet(false, true)) {
      // the timer only queues: it neither gets lost nor runs beside another task of this link
      submit(this::ping);
    }
  }

  private boolean pingDue(long now) {
    boolean client = isLightClient();
    long after = client ? LinksV24.CLIENT_PING_AFTER_NANOS : links.pingAfterNanos();
    long heard = client ? lastFrameNanos : lastPongNanos;
    return now - heard >= after && now - lastPingNanos >= after;
  }

  /**
   * Ends a link that is not established yet, for the deadline and the cap on half-open handshakes.
   *
   * @return false if it was established or closed already
   */
  boolean expire() {
    if (!state.compareAndSet(State.HANDSHAKING, State.CLOSED)) {
      return false;
    }
    tearDown("handshake not finished in time or evicted");
    return true;
  }

  void close(String reason) {
    if (state.getAndSet(State.CLOSED) != State.CLOSED) {
      tearDown(reason);
    }
  }

  private void tearDown(String reason) {
    logger.debug("protocol 24 link with {}:{} closed: {}", ip, port, reason);
    SelectionKey current = key;
    if (current != null) {
      current.cancel();
    }
    try {
      channel.close();
    } catch (IOException e) {
      logger.debug("could not close the connection with {}:{}", ip, port, e);
    }
    writeLock.lock();
    try {
      writeQueue.clear();
      queuedBytes = 0;
      unsealedBytes = 0;
    } finally {
      writeLock.unlock();
    }
    if (peer != null) {
      // before the peer is released, so that no new attempt is counted in between
      takeBackIfDuplicate();
      if (atFault) {
        // also what has been noted since the fault was found, while the link still stood
        peer.forgetLinkedV24();
      } else if (wasEstablished) {
        long now = links.nanoTime();
        peer.linkedV24(now);
        peer.linkEndedV24(now - createdNanos);
      }
      peer.writeBufferLock.lock();
      try {
        if (peer.linkV24 == this) {
          peer.linkV24 = null;
          peer.isConnecting = false;
        }
      } finally {
        peer.writeBufferLock.unlock();
      }
    }
    // a task, so that a worker erases the keys, not this thread
    try {
      submit(() -> {});
    } finally {
      // after the peer is released; the task comes first, so that an idle link is not seen to have
      // left the set while its task is still missing in the queue
      links.removed(this);
    }
    // a cancelled key is deregistered, and its socket released, by the next select
    links.connectionHandler().selector.wakeup();
  }

  /**
   * A dial that ends as a duplicate, or while another link to the same node stands, has not failed:
   * the attempt counted for it is taken back.
   */
  private void takeBackIfDuplicate() {
    Fingerprint authenticated = node;
    if (!wasEstablished
        && authenticated != null
        && (duplicate || links.isEstablishedTo(authenticated, this))) {
      takeBackDialAttempt();
    }
  }

  /** Once per link: two reasons to take the attempt back are still one attempt. */
  private void takeBackDialAttempt() {
    if (attemptTakenBack.compareAndSet(false, true)) {
      links.takeBackDialAttempt(peer);
    }
  }

  // ---------------------------------------------------------------------------------------------

  /** The other side is at fault: the end of this link does not keep its address. */
  void markAtFault() {
    atFault = true;
  }

  void markDuplicate() {
    duplicate = true;
  }

  boolean isDuplicate() {
    return duplicate;
  }

  /** The node this link is in the books with, or null. */
  Fingerprint node() {
    return node;
  }

  /**
   * When the other side was last heard: a frame opened or bytes of one taken up, so that a long
   * frame on a slow line does not look like silence.
   */
  long lastHeardNanos() {
    long frame = lastFrameNanos;
    long read = lastReadNanos;
    return read - frame > 0 ? read : frame;
  }

  /** When the last frame was opened, or the link was established. */
  long lastFrameNanos() {
    return lastFrameNanos;
  }

  long createdNanos() {
    return createdNanos;
  }

  State state() {
    return state.get();
  }

  boolean isEstablished() {
    return state.get() == State.ESTABLISHED;
  }

  String ip() {
    return ip;
  }

  SocketChannel channel() {
    return channel;
  }

  /** See {@link ServicePeersV24#attach}. */
  void attached(ServicePeerV24 peerOfNode, ServicePeerV24 answer) {
    servicePeer = peerOfNode;
    answerPeer = answer;
  }

  /** The peer of the node or light client of this link; null before it is attached. */
  ServicePeerV24 servicePeer() {
    return servicePeer;
  }

  /** The peer that sends on this link only; null before it is attached. */
  ServicePeerV24 answerPeer() {
    return answerPeer;
  }

  /** Null before the handshake is done. */
  PolicyExchangeV24.State policyState() {
    return policyState;
  }

  int peerListenPort() {
    return peerListenPort;
  }

  BundleExchangeV24.State bundleState() {
    return bundleState;
  }

  /** A command its handler has not taken, such as an answer nobody asked for. */
  void countSkipped() {
    commandsSkipped.incrementAndGet();
  }

  /** The peer this link was dialled for, and the attempts its success has cleared. */
  Peer dialedPeer() {
    return peer;
  }

  int dialAttempts() {
    return dialAttempts;
  }

  /** Commands without a handler or with a body that could not be read. */
  long commandsSkipped() {
    return commandsSkipped.get();
  }

  /** The bytes waiting to go out, sealed or not. */
  int backlog() {
    writeLock.lock();
    try {
      return queuedBytes + unsealedBytes;
    } finally {
      writeLock.unlock();
    }
  }

  boolean isDialer() {
    return dialer;
  }

  /** The address of an accepted link; null for a dialled one. */
  InetAddress address() {
    return address;
  }

  /** The source of an accepted link; null for a dialled one. */
  SourceRateLimiter.Source source() {
    return source;
  }

  /** The /48 of an accepted link, or its IPv4 address; null for a dialled one. */
  String aggregate() {
    return aggregate;
  }

  /** Whether the other side of an established link is a light client. */
  boolean isLightClient() {
    return !nodePeer;
  }

  /** The authenticated fingerprint of the other side, once established. */
  Optional<Fingerprint> peerFingerprint() {
    return Optional.ofNullable(peerFingerprint);
  }

  long pingsReceived() {
    return pingsReceived.get();
  }

  long pongsReceived() {
    return pongsReceived.get();
  }

  long pingsSkipped() {
    return pingsSkipped.get();
  }

  int queuedBytes() {
    writeLock.lock();
    try {
      return queuedBytes;
    } finally {
      writeLock.unlock();
    }
  }
}
