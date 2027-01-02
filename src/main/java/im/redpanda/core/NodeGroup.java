package im.redpanda.core;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The nodes of one process, which share its jar, its apk and its end. The first node, the one the
 * group was made with, keeps what is recorded about the jar and the apk.
 */
public final class NodeGroup {

  private final ServerContext first;

  /** The nodes whose state a shutdown has to save, in the order of their start. */
  private final List<ServerContext> started = new CopyOnWriteArrayList<>();

  private final AtomicInteger numbers = new AtomicInteger();

  private final AtomicBoolean restarting = new AtomicBoolean();

  NodeGroup(ServerContext first) {
    this.first = first;
  }

  /** The number of the next further node. */
  int nextNumber() {
    return numbers.incrementAndGet();
  }

  public ServerContext first() {
    return first;
  }

  /**
   * Counts {@code node} as started: its stores are there and a shutdown saves them.
   *
   * @return whether it is the first node of the process to get this far
   */
  public synchronized boolean started(ServerContext node) {
    boolean firstToStart = started.isEmpty();
    if (!started.contains(node)) {
      started.add(node);
    }
    return firstToStart;
  }

  /** The started nodes, in the order of their start. */
  public List<ServerContext> startedNodes() {
    return List.copyOf(started);
  }

  /**
   * @return true for the first call only: the process is restarted once, whichever node asks
   */
  public boolean claimRestart() {
    return restarting.compareAndSet(false, true);
  }

  /** Gives the claim back: the restart did not happen. */
  public void releaseRestart() {
    restarting.set(false);
  }
}
