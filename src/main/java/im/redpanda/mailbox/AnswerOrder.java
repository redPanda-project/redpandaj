package im.redpanda.mailbox;

import im.redpanda.ops.Log;
import im.redpanda.transport.Peer;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends the answers of a connection in the order of its requests, per answer command: a client
 * matches answers to requests by that order. An answer that is ready while no earlier one is open
 * goes out at once on the calling thread; a later one waits behind an open one.
 *
 * <p>State exists only while something is open. An answer only goes to the connection its request
 * came on. A connection that collects too many waiting answers is closed.
 */
final class AnswerOrder {

  private static final Logger logger = LoggerFactory.getLogger(AnswerOrder.class);

  static final int MAX_WAITING = 1024;

  static final long MAX_WAITING_BYTES = 4L * 1024 * 1024;

  private record Key(Peer peer, SocketChannel connection, byte command) {}

  private static final class Lane {
    final ReentrantLock lock = new ReentrantLock();
    final ArrayDeque<Answer> waiting = new ArrayDeque<>();
    int open;
    long bytes;
    boolean removed;

    /** An answer could not be written: none goes out after it. */
    boolean broken;
  }

  private final ConcurrentHashMap<Key, Lane> lanes = new ConcurrentHashMap<>();

  /** The place of one answer; the first of {@link #send}, {@link #skip}, {@link #fail} counts. */
  final class Answer {
    private final Key key;

    /** {@code null} for a connection that is being closed: nothing to send. */
    private final Lane lane;

    /** Whether the peer was connected when the request came. */
    private final boolean connected;

    private byte[] payload;
    private boolean ready;
    private Runnable gone = () -> {};

    private Answer(Key key, Lane lane) {
      this.key = key;
      this.lane = lane;
      this.connected = key.peer().isConnected();
    }

    void send(byte[] answer) {
      complete(this, answer);
    }

    /** Runs {@code then} once this answer is no longer held here. */
    void whenGone(Runnable then) {
      if (lane == null) {
        then.run();
      } else {
        gone = then;
      }
    }

    /** Whether the connection of the request is gone, so that no answer can reach it. */
    boolean abandoned() {
      return key.peer().getSocketChannel() != key.connection()
          || connected && !key.peer().isConnected();
    }

    /** No answer to this request; those behind it move up. */
    void skip() {
      complete(this, null);
    }

    /** The request could not be carried out: no answer, and what its protocol does then. */
    void fail() {
      // the connection ends first: an answer following on it would be taken for this one's
      try {
        key.peer().disconnectConnection(key.connection(), "command failed");
      } finally {
        skip();
      }
    }
  }

  interface Request<E extends Exception> {
    void handle() throws E;
  }

  /**
   * Handles a request that expects an answer. If that throws, the connection it came on is closed:
   * without this answer the next one would be taken for it.
   */
  static <E extends Exception> void closingIfItThrows(Peer peer, Request<E> request) throws E {
    SocketChannel connection = peer.getSocketChannel();
    boolean done = false;
    try {
      request.handle();
      done = true;
    } finally {
      if (!done) {
        peer.disconnectConnection(connection, "command failed");
      }
    }
  }

  /** Takes the next place for an answer of {@code command} to the connection of {@code peer}. */
  Answer open(Peer peer, byte command) {
    Key key = new Key(peer, peer.getSocketChannel(), command);
    while (true) {
      Lane lane = lanes.computeIfAbsent(key, k -> new Lane());
      lane.lock.lock();
      try {
        if (lane.removed) {
          continue;
        }
        if (lane.waiting.size() < MAX_WAITING && lane.bytes <= MAX_WAITING_BYTES) {
          Answer answer = new Answer(key, lane);
          lane.waiting.add(answer);
          lane.open++;
          return answer;
        }
      } finally {
        lane.lock.unlock();
      }
      logger.debug("closing a connection with too many answers waiting: {}", peer);
      peer.disconnectConnection(key.connection(), "too many answers waiting");
      return new Answer(key, null);
    }
  }

  /** The requests of this connection and command whose answer is not ready yet. */
  int openAnswers(Peer peer, byte command) {
    Lane lane = lanes.get(new Key(peer, peer.getSocketChannel(), command));
    if (lane == null) {
      return 0;
    }
    lane.lock.lock();
    try {
      return lane.open;
    } finally {
      lane.lock.unlock();
    }
  }

  /** Lanes with something waiting, for tests. */
  int lanes() {
    return lanes.size();
  }

  private void complete(Answer answer, byte[] payload) {
    Lane lane = answer.lane;
    if (lane == null) {
      return;
    }
    boolean broke = false;
    lane.lock.lock();
    try {
      if (answer.ready) {
        return;
      }
      answer.payload = payload;
      answer.ready = true;
      lane.open--;
      lane.bytes += payload == null ? 0 : payload.length;
      while (!lane.waiting.isEmpty() && lane.waiting.peek().ready) {
        Answer next = lane.waiting.poll();
        if (next.payload != null) {
          lane.bytes -= next.payload.length;
          if (!lane.broken && !write(next.key, next.payload)) {
            lane.broken = true;
            broke = true;
          }
        }
        next.gone.run();
      }
      if (lane.waiting.isEmpty()) {
        lane.removed = true;
        lanes.remove(answer.key, lane);
      }
    } finally {
      lane.lock.unlock();
    }
    if (broke) {
      // outside the lane lock, as closing takes locks of the transport
      answer.key.peer().disconnectConnection(answer.key.connection(), "could not write an answer");
    }
  }

  /**
   * @return {@code false} if writing failed; an answer that is only not queued does not count
   */
  private static boolean write(Key key, byte[] payload) {
    try {
      if (!key.peer().enqueueFrameOn(key.connection(), key.command(), payload)) {
        logger.debug(
            "could not queue the response for {}: client disconnected or its write buffer is full",
            key.peer());
      }
      return true;
    } catch (Throwable e) {
      Log.sentry(e);
      logger.error("Writing a response failed", e);
      return false;
    }
  }
}
