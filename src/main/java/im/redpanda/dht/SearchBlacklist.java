package im.redpanda.dht;

import im.redpanda.identity.KademliaId;
import java.util.HashMap;
import java.util.concurrent.locks.ReentrantLock;
import lombok.Getter;

/**
 * The keys one node has searched recently, each with the time until which it stays blacklisted;
 * each {@code ServerContext} has its own.
 *
 * <p>Here we use a blacklist to block search request for the same KademliaId in short time
 * intervals. If a search is initialized from a node and the next nodes also have to start a search
 * request, it is possible that two nodes request the same search from us. This blacklist will block
 * any duplicated request for the same search.
 */
@Getter
public final class SearchBlacklist {

  /** Guarded by {@link #lock}. */
  private final HashMap<KademliaId, Long> entries = new HashMap<>();

  private final ReentrantLock lock = new ReentrantLock();
}
