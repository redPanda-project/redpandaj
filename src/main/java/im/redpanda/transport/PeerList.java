package im.redpanda.transport;

import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.ops.Log;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.apache.logging.log4j.LogManager;
import org.jetbrains.annotations.Nullable;

/**
 * This class stores all peers in two Hashmaps for fast get operations using the {@link KademliaId}
 * and Ip+Port. For the connections we establish, we need a sorted List with regard to specific
 * parameters. This class maintains an ArrayList with the same peers as in the Hashmaps. In
 * addition, a peer can be optionally be stored in the DHT routing table, called the Buckets. Note
 * that not all nodes will be in the routing table (Buckets).
 *
 * <p><b>Warning</b>: Do not change any of the required data ({@link KademliaId}, Ip, Port) of a
 * {@link Peer} if it is present in the Peerlist without updating the corresponding List/HashMap.
 *
 * <h2>Lock order</h2>
 *
 * <p>The locks of the connection paths that are taken while another one is held, outermost first: a
 * thread that holds one of them takes only locks further down. Other locks of the mailbox, the DHT
 * and the jobs are not listed; no lock of a store may be held while an answer is sent.
 *
 * <ol>
 *   <li>{@code AnswerOrder.Lane.lock} (mailbox) — the order of the answers of one connection, held
 *       while they are queued
 *   <li>{@code ServicePeerV24.bulkLock} — the backlog check of a bulk frame and its send
 *   <li>the monitor of {@code DialBackV24} — the open dial backs
 *   <li>the monitor of {@code AddressBookV24} — the rules for the addresses of protocol 24
 *   <li>{@link Peer#writeBufferLock} — the connection of one peer: buffers, channel, link; never
 *       those of two peers at once
 *   <li>{@code NodeStore.readWriteLock} — the node graph
 *   <li>{@code NodeStore.lifecycleLock} — closing, saving and replacing the store
 *   <li>the monitor of {@code ServicePeersV24} — the peers of the linked nodes
 *   <li>the monitor of {@code NeighborsV24} — the choice of neighbours and their records
 *   <li>innermost, nothing of this list is taken under them: {@code PeerList.readWriteLock} (this
 *       one), the monitors of {@code NodeLinksV24} (links per node), {@code UpdateExchangeV24}
 *       (offers and the download), {@code Node} and {@code SourceConcurrencyCap}, {@code
 *       LinkV24.writeLock} (write queue), {@code LinkV24.tasks} and {@code
 *       ConnectionHandler.selectorLock}
 * </ol>
 *
 * <p>Closing a protocol-24 link takes locks from {@code writeBufferLock} down, and sending on a
 * link closes it on the calling thread if its queue is full. So send or close only while holding no
 * lock of this list but the first two, or, in {@link Peer#disconnect(String)}, the lock of the peer
 * whose link it is. In particular the teardown of a link must never reach the address book or the
 * dial backs.
 *
 * <p>Chains apart from these: {@code BundleExchangeV24} before {@code SourceRateLimiter}; the state
 * of a link in {@code PolicyExchangeV24} before its renewals; {@code BundleCacheKeeper} before
 * {@code BundleVerifier}; the monitor of {@code ConnectionHandler} (while it builds {@code
 * LinksV24}) before {@code NodePolicy}, then {@code PolicyService}, then {@code EquivocationWatch}
 * or {@code PacedPolicyStore} and {@code PolicyFile}; {@code
 * ConnectionHandler.peerInHandshakesLock} before the cap on half-open handshakes, whose locks are
 * also taken under {@code writeBufferLock}; the monitor of {@code ConnectionHandler} before that of
 * {@code ServerContext}; {@code ServerContext.graphFileLock} before {@code
 * NodeStore.readWriteLock}. Never nested: {@code ServerContext.peersFileLock}, the monitors of
 * {@code UploadsV24} and {@code LinksV24}, and {@code UpdateExchangeV24.Download.io}.
 *
 * <p>Violating the order wedged a public seed node on 2026-07-29: {@code
 * ConnectionHandler.setupConnection()} held a peer's {@code writeBufferLock} and then called {@link
 * #add(Peer)} (the peer list <i>write</i> lock) on the NIO selector thread, while {@code
 * InboundCommandProcessor.handleRequestPeerList()} held the peer list <i>read</i> lock and then
 * took the same peer's {@code writeBufferLock} on a reader thread. Once the selector's write
 * request was queued, every later reader queued behind it (the lock is non-fair, so a queued writer
 * blocks new readers), so the whole node froze instead of merely slowing down — including {@code
 * accept()}, which is why the listen backlog filled up and no client could connect any more.
 *
 * <p>The rule for the peer list specifically: <b>never call anything that can block while holding
 * this lock.</b> Snapshot the list under the lock, release it, then do the work — see {@code
 * NodeStore.addServerEdges()}, {@code PeerJobs.runOnce()}, {@code Saver.savePeers()}, {@code
 * OhForwarder.selectNextPeer()}, {@code OutboundHandler.run()} for the established pattern.
 */
public class PeerList {

  private static final org.apache.logging.log4j.Logger logger = LogManager.getLogger();

  /**
   * Signals that the peer list write lock could not be acquired within the caller's budget. Only
   * thrown by {@link #add(Peer, long)}; the unbounded {@link #add(Peer)} waits forever.
   */
  public static class PeerListBusyException extends RuntimeException {
    public PeerListBusyException(String message) {
      super(message);
    }
  }

  /** We store each Peer in a hashmap for fast get operations via KademliaId */
  private final HashMap<KademliaId, Peer> peerHashMap = new HashMap<>();

  /**
   * We store each Peer in a hashmap for fast get operations via Ip and Port.
   *
   * <p>The key is the address itself ({@code ip + ":" + port}, see {@link #ipPortKey}), not a hash
   * of it. It used to be {@code ip.hashCode() + port}, i.e. an {@code int} that two
   * <em>different</em> addresses can share: {@code "10.0.0.11":59558} and {@code "10.0.0.21":59527}
   * collide, and so does every pair whose ip hashes differ by exactly the port difference. A
   * colliding peer took over the slot of a live one, which made {@link #addLocked} answer with the
   * wrong peer (and, for a peer without a {@link NodeId}, refuse to register the new one at all)
   * and let the removal-by-address path cascade a full removal onto an innocent peer at a
   * completely different address (TD027; that path is gone since TD214, see {@link #getByAddress}).
   *
   * <p>Only peers that have an ip are in here — see {@link #addPeer}. Peers without connection
   * details are explicitly allowed in the peer list, and there is no address to key them by.
   *
   * <p>Note what this map still cannot distinguish, because it is not a collision but genuine key
   * equality: every inbound light client from the same ip announces port 0 (it has no listening
   * socket, {@code ConnectionReaderThread:151}), so they all share the key {@code "127.0.0.1:0"}
   * and the last one to be added owns it. That is a lookup ambiguity, not corruption — every
   * mutation of this map is value-checked ({@link #removeIpPortMapping}), so a removal can only
   * ever drop the mapping it actually owns.
   */
  private final HashMap<String, Peer> peerlistIpPort = new HashMap<>();

  /**
   * We store each Peer in a ArrayList to obtain a sorted list of Peers where the good peers are on
   * top
   */
  private final ArrayList<Peer> peerArrayList = new ArrayList<>();

  private final ReadWriteLock readWriteLock = new ReentrantReadWriteLock();

  /**
   * Adds a Peer to the Peerlist by handling all Hashmaps and the Arraylist. Acquires locks.
   * KademliaId is optional, ip and port have to be known of the Peer.
   *
   * @param peer The peer to add to the PeerList.
   * @return old peer, null if no old peer or old peer null.
   */
  public Peer add(Peer peer) {
    // The duplicate lookups below used to run without any lock while other threads structurally
    // modified the same plain HashMaps under the write lock (remove(), updateKademliaId(),
    // addPeer()). An unsynchronized read during a put/resize/treeify is undefined behaviour:
    // false-negative miss, a torn `oldPeer`, or an NPE inside HashMap.get. add() is called
    // concurrently from the reader threads, the incoming handler and the outbound thread, so the
    // whole check-and-add now runs under the write lock — which also makes it atomic, closing the
    // check-then-add TOCTOU that let two threads both pass the duplicate check for the same peer.
    // The write lock (not a read lock for the lookups) is required precisely because we must not
    // release it between the check and addPeer(), and because ReentrantReadWriteLock cannot
    // upgrade a read lock to a write lock. addPeer() re-acquires it reentrantly.
    readWriteLock.writeLock().lock();
    try {
      return addLocked(peer);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Like {@link #add(Peer)}, but gives up instead of parking forever.
   *
   * <p>For callers that must not block indefinitely — above all {@code
   * ConnectionHandler.setupConnection()}, which runs on the single NIO selector thread. A selector
   * thread parked on a lock stops calling {@code accept()} and stops servicing every existing
   * connection, so a peer list lock that is stuck for any reason takes the entire node down rather
   * than costing one connection (T87). The timeout does not make a stuck lock correct; it turns a
   * silent total wedge into one dropped connection plus a loud Sentry event.
   *
   * @param timeoutMillis how long to wait for the write lock
   * @return old peer, null if no old peer or old peer null — same contract as {@link #add(Peer)}
   * @throws PeerListBusyException if the write lock was not acquired in time, or the wait was
   *     interrupted
   */
  public Peer add(Peer peer, long timeoutMillis) {
    boolean locked;
    try {
      locked = readWriteLock.writeLock().tryLock(timeoutMillis, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PeerListBusyException("interrupted while waiting for the peer list write lock");
    }
    if (!locked) {
      throw new PeerListBusyException(
          "peer list write lock not acquired within " + timeoutMillis + " ms");
    }
    try {
      return addLocked(peer);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /** The body of {@link #add(Peer)}. Callers must hold the write lock. */
  private Peer addLocked(Peer peer) {
    Peer oldPeer = null;

    // we have to check if the peer is already in the PeerList, for this we use the
    // HashMaps since they are much faster
    if (peer.getKademliaId() != null) {
      oldPeer = peerHashMap.get(peer.getKademliaId());
      if (oldPeer != null) {
        // Peer with same KademliaId exists already
        Log.put("Peer with same KademliaId exists already", 100);
        return oldPeer;
      } else {
        /**
         * Peer has a NodeId but was not found in list. If we would return without checking for ip
         * and port, fast connections to same peer might make a problem.
         */
      }
    }

    /**
     * We allow peers without connection details (ip,port) in the PeerList, since after a wipe of
     * data the new Node has the same (ip,port) but different Identity. The (ip,port) will then be
     * removed from the old Peer. Since we allow Peers without (ip,port) in general we allow to add
     * Peers without (ip,port) here.
     *
     * <p>Only a <em>dialable</em> address decides ownership (T150/TD183). A peer with an ip but
     * port 0 has no address: the handshake carries the sender's <em>listening</em> port and a light
     * client has none, so it announces 0 — every inbound light client from one ip therefore shares
     * the single key {@code "<ip>:0"}. Treating that shared bucket as an address made the branch
     * below believe two unrelated light clients are the same endpoint, and it resolved the
     * "conflict" by taking the address away from one of them. On a loopback topology (the mobile
     * 4-node e2e, the emulator gate) that is every light client but the first, and the cost is not
     * cosmetic: an ip-less peer is skipped by {@code PeerExchangeHandler.handleRequestPeerList},
     * and the peer list it asks for comes back empty of every local relay, because {@code
     * Utils.isPlausibleAdvertisedAddress} only believes a loopback address when the <em>asking</em>
     * peer is itself local — which a peer without an ip is not. Symptom since #354: "Bob discovered
     * only 0 of 3 relay candidates with encryption keys" (ms05/ms06/ms08) for the second client to
     * connect, while the first one was fine. The two objects also never compete for a socket, which
     * is the entire reason this branch exists: nobody ever dials port 0.
     */
    if (peer.isDialable()) {
      oldPeer = peerlistIpPort.get(ipPortKey(peer));
      if (oldPeer != null) {
        // Peer with same Ip+Port exists already

        if (peer.getNodeId() == null) {
          // new peer to add has no node id, lets not add it
          return oldPeer;
        }

        if (oldPeer.getNodeId() == null) {
          // The entry at this address is an id-less placeholder for the node that has just
          // identified itself: a seed from Settings.knownNodes, a restored PeerSaveable, or a
          // gossiped address. Registering the identified object next to it is what produced two
          // Peer objects for one node — one reachable by identity, one only through snapshot(),
          // and both dial candidates for OutboundHandler. That is the state the TD142 redial loop
          // ran on, and #339 only made it self-healing on the next completed handshake.
          //
          // One object per identity instead: the placeholder adopts the identity and stays the
          // registered owner of the address (TD162). The caller gets it back as `oldPeer` and thus
          // continues with the object the peer list actually knows.
          adoptIdentity(oldPeer, peer.getNodeId());
          return oldPeer;
        }

        if (oldPeer.getNodeId().equals(peer.getNodeId())) {
          return oldPeer;
        }

        // A genuinely different identity claims this address — the node behind it wiped its data,
        // the address was reassigned, or a peer gossiped it at us ({@code
        // PeerExchangeHandler.handleSendPeerList} builds Peer objects from an unauthenticated
        // ip/port/identity triple). Exactly one of the two objects may keep the address, otherwise
        // the outbound thread has two dial candidates for one socket; which one depends on who can
        // actually be reached there:
        if (oldPeer.isConnected() || oldPeer.isConnecting || oldPeer.linkV24 != null) {
          // We are talking to the old identity at this address right now, or a dial to it is in
          // flight, so the claim is wrong or stale. Register the newcomer without connection
          // details — this class explicitly allows peers without them — instead of letting anyone
          // take the address out from under a live peer or a running connection attempt.
          //
          // The newcomer may well be the peer whose connection is being established (TD213: the
          // testnet auto-updater uploader restarting with a fresh identity, logged as "Connected
          // successfully to null:0"), and it still loses the address. That is deliberate on two
          // counts.
          //
          // First, a completed handshake proves we can talk to that *socket*; it does not prove
          // that the *listening* port the newcomer announced is its own. Handing the address over
          // on that evidence would let any inbound connection from a co-located host (same NAT,
          // same ip) strip a live peer's address — the same eviction primitive TD214 removes.
          //
          // Second, the address is then lost until this peer object is reaped, and it cannot be
          // filled back in here either: the identity behind a connection is not proven at all
          // (ACTIVATE_ENCRYPTION carries a bare, unsigned ephemeral X25519 key and the session
          // secret is ephemeral-to-ephemeral, with the *public* static verify keys used only as
          // HKDF salt), so anyone who knows a node's public key can complete a handshake as that
          // node. Filling an address onto a registered identity on that evidence hands an attacker
          // the address of an identity it does not own — which then spreads through
          // PeerExchangeHandler, is persisted by Saver and dialled by OutboundHandler. That repair
          // belongs behind a real proof of identity (TD178); it is not safe to do here.
          peer.removeIpAndPort();
        } else {
          // This is the case the javadoc above describes ("The (ip,port) will then be removed from
          // the old Peer"), which nothing implemented: addPeer() below overwrote the address
          // mapping while the old object kept its ip and port, leaving a second dialable object
          // for one address behind (TD162).
          removeIpPortMapping(oldPeer);
          oldPeer.removeIpAndPort();
        }
      }
    }

    return addPeer(peer);
  }

  /**
   * Gives an id-less peer that is already in the list its identity and registers it under the
   * corresponding {@link KademliaId}. Callers must hold the write lock and must have checked that
   * the identity is not owned by another object yet.
   */
  private void adoptIdentity(Peer peer, NodeId nodeId) {
    peer.setNodeId(nodeId);
    peerHashMap.put(nodeId.getKademliaId(), peer);
  }

  @Nullable
  private Peer addPeer(Peer peer) {
    Peer oldPeer = null;
    readWriteLock.writeLock().lock();
    try {
      if (peer.getKademliaId() != null) {
        oldPeer = peerHashMap.put(peer.getKademliaId(), peer);
      }
      // Only peers with a dialable address go into the address map, the same predicate addLocked
      // uses (T150/TD183). A peer without an ip has no address, and addLocked's javadoc explicitly
      // allows such peers in the list (clearConnectionDetails produces them). A peer with an ip
      // but port 0 has no address either -- that is the *listening* port from its handshake and a
      // light client has none -- so keying it put every light client from one ip into a single
      // shared "<ip>:0" bucket that the last one to connect silently took over.
      //
      // Nothing reads that bucket for ownership any more (addLocked and adoptAddress skip
      // it), so leaving it filled would be dead state: an entry nothing may resolve through. It
      // used to be dead state with teeth, because removeIpPort(String,int) evicted whoever the key
      // pointed at, from all three indices and without a value check, on a plaintext handshake
      // (TD214) -- that method no longer exists, and no removal path is keyed by an address any
      // more. (addLocked's contested-address branch can still take an address off a peer, but it
      // acts on a Peer object and its map removal is value-checked.)
      if (peer.isDialable()) {
        peerlistIpPort.put(ipPortKey(peer), peer);
      }
      peerArrayList.add(peer);
    } finally {
      readWriteLock.writeLock().unlock();
    }
    return oldPeer;
  }

  /**
   * Key method for the {@link #peerlistIpPort} map.
   *
   * @param peer a peer with an ip
   * @return the address key of that peer
   */
  private static String ipPortKey(Peer peer) {
    return ipPortKey(peer.getIp(), peer.getPort());
  }

  /**
   * The address itself, so that two different addresses can never share a key.
   *
   * <p>Was {@code ip.hashCode() + port} — a hash used as if it were a key. Distinct addresses whose
   * ip hashes differ by exactly the port difference mapped to the same slot ({@code
   * "10.0.0.11":59558} vs {@code "10.0.0.21":59527}), and since peers announce their own ip and
   * port in the gossiped peer list, the colliding entry was remote-controllable (TD027).
   */
  private static String ipPortKey(String ip, int port) {
    return ip + ":" + port;
  }

  /**
   * Drops this peer's {@link #peerlistIpPort} entry, but only while that entry still points at this
   * very peer.
   *
   * <p>{@link #addPeer} inserts <em>every</em> peer into that map, so every removal has to take it
   * out again. The two removal paths used to skip it for {@code port == 0}, which desynchronised
   * the maps for exactly the peers an inbound light client produces: the handshake carries the
   * sender's listening port and a light client has none, so it announces 0 ({@code
   * ConnectionReaderThread:151}). The entry then survived in {@code peerlistIpPort} while the
   * {@link KademliaId} key was gone, and {@link #addLocked}'s ip+port branch handed that ghost back
   * as {@code oldPeer} on the next connection of the same identity — so the reconnecting peer was
   * never registered and {@code ConnectionHandler.setupConnection} dropped it as a TD020 duplicate,
   * on every retry, forever (T88; the S4 airplane-mode gate hung on it after T86/#294 started
   * evicting undialable peers and thus made this removal path reachable at all).
   *
   * <p>The value-checked removal matters because an address is not unique per peer: every inbound
   * light client from the same ip announces port 0, so they all share the key {@code "127.0.0.1:0"}
   * and only the last one added owns it. An unconditional {@code remove(key)} would evict a
   * different, live peer's mapping. This is the single mutation point for removals from {@link
   * #peerlistIpPort}, so that invariant holds for every path (TD027).
   */
  private boolean removeIpPortMapping(Peer peer) {
    if (peer.getIp() == null) {
      return false;
    }
    return peerlistIpPort.remove(ipPortKey(peer), peer);
  }

  /**
   * Removes a {@link Peer} from the PeerList. Removes the Peer from both Hashmaps and the ArrayList
   *
   * @param peer
   */
  public boolean remove(Peer peer) {
    readWriteLock.writeLock().lock();
    try {
      if (peer.getKademliaId() == null) {
        return removeByObject(peer);
      }
      return remove(peer.getKademliaId());
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Removes exactly this {@link Peer} object from all three indices, leaving every other peer
   * alone.
   *
   * <p>Needed because {@link #remove(Peer)} removes <em>whoever currently owns the peer's
   * KademliaId</em>, which is not necessarily the object handed in: the list can hold two {@code
   * Peer} objects for the same node (an id-less seed/restored entry plus the one built from a
   * handshake, {@link #addLocked}'s ip+port branch; or a {@link #updateKademliaId} that moved the
   * id onto a second object). Removing the "duplicate" by id then evicts the registered, live peer
   * and leaves the duplicate behind — the exact inversion this method avoids (TD142).
   *
   * <p>Both map removals are value-checked, so an entry that points at a different peer survives.
   *
   * @param peer the object to drop
   * @return true if this very object was in the list
   */
  public boolean removeExact(Peer peer) {
    readWriteLock.writeLock().lock();
    try {
      // ArrayList.remove uses equals(), which Peer does not override -- identity, as intended.
      boolean removed = peerArrayList.remove(peer);
      if (peer.getKademliaId() != null) {
        peerHashMap.remove(peer.getKademliaId(), peer);
      }
      removeIpPortMapping(peer);
      return removed;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  private boolean removeByObject(Peer peer) {
    readWriteLock.writeLock().lock();
    try {
      boolean removed = peerArrayList.remove(peer);
      if (!removed) {
        return false;
      }
      removeIpPortMapping(peer);
      return true;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * The peer that currently owns an address, or {@code null} if nobody does.
   *
   * <p>Read-only on purpose. This replaced {@code removeIpPort(String, int)} (TD214), which was the
   * last removal path that was not value-checked: it evicted whoever the address key pointed at
   * from all three indices, and its only production caller was the self-connect branch of {@code
   * ConnectionReaderThread.parseHandshake} — driven by the <em>plaintext</em>, not-yet-proven part
   * of a handshake, in which the announced port and identity are attacker-chosen and only the ip is
   * established by TCP. A host sharing an ip with a known peer (same NAT, a co-located container, a
   * shared exit) could therefore have that peer removed from the peer list by announcing its port.
   * T150b narrowed this to dialable addresses; it did not close it. The caller wants its own dial
   * target gone and has the {@link Peer} object for it, so it uses {@link #removeExact(Peer)} now
   * and no removal-by-address exists any more.
   *
   * <p>Deliberately no "that address cannot be keyed anyway" precondition: only dialable addresses
   * are ever put into the map ({@link #addPeer}), and a lookup that short-circuits on a port-0
   * address cannot observe that — it would answer {@code null} whether the map is clean or not, so
   * the T150/TD183 assertions that use it would hold vacuously. It reads the map.
   *
   * @param ip the ip of the address, may be null
   * @param port the port of the address
   * @return the owner of {@code ip:port}, or {@code null} if nobody is keyed under it
   */
  @Nullable
  public Peer getByAddress(String ip, int port) {
    if (ip == null) {
      // No address to look up, and "null:0" must not become a key anyone can probe.
      return null;
    }
    readWriteLock.readLock().lock();
    try {
      return peerlistIpPort.get(ipPortKey(ip, port));
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /**
   * Removes this peer from the IpPortList, the peer is still in the other lists. Use this only for
   * ip,port changes.
   *
   * <p>Takes the {@link Peer} rather than an ip and a port so that the removal can be
   * value-checked: an address does not identify a peer (see {@link #peerlistIpPort}), so removing
   * by address alone evicted whichever peer happened to own that key — the very mistake the other
   * two removal paths were fixed for in T88, left behind on this one (TD027). Its caller {@link
   * #clearConnectionDetails} always has the peer, and since TD214 every removal path in this class
   * works this way: no API removes a peer, or a peer's mapping, by naming an address.
   *
   * @param peer the peer whose address mapping should go
   * @return true if this peer's own mapping was removed, false if it did not own one
   */
  public boolean removeIpPortOnly(Peer peer) {
    readWriteLock.writeLock().lock();
    try {
      return removeIpPortMapping(peer);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Removes a {@link Peer} by providing a {@link KademliaId} from the PeerList. Removes the Peer
   * from both Hashmaps and the ArrayList
   *
   * @param id
   */
  public boolean remove(KademliaId id) {
    boolean removedOnePeer = false;
    readWriteLock.writeLock().lock();
    try {
      Peer remove = peerHashMap.remove(id);
      if (remove == null) {
        return false;
      }
      removedOnePeer = peerArrayList.remove(remove);
      removeIpPortMapping(remove);
    } finally {
      readWriteLock.writeLock().unlock();
    }
    return removedOnePeer;
  }

  /** clears all underlying lists and Hashmaps. Does not acquire locks. */
  public void clear() {
    peerHashMap.clear();
    peerArrayList.clear();
    peerlistIpPort.clear();
  }

  public boolean contains(KademliaId id) {
    // lock() outside the try: inside it, a throwing lock() would send the finally into an unlock()
    // of a lock this thread never took.
    readWriteLock.readLock().lock();
    try {
      return peerHashMap.containsKey(id);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  public Peer get(KademliaId id) {
    readWriteLock.readLock().lock();
    try {
      return peerHashMap.get(id);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /**
   * The lock guarding the three indices.
   *
   * <p>Package-private since T115: production code no longer needs it. Every caller either used it
   * to take a snapshot — that is {@link #snapshot()} now — or to sort the list, which is {@link
   * #sortByPriority()}. Tests in this package still use it to assert that a code path really does
   * take the lock (see {@code ConcurrencyTestSupport}).
   */
  ReadWriteLock getReadWriteLock() {
    return readWriteLock;
  }

  /**
   * Set while the peers of the last run are still to be restored; the list is not persisted then,
   * see {@code Saver.savePeers}.
   */
  private volatile boolean restorePending;

  public void setRestorePending(boolean restorePending) {
    this.restorePending = restorePending;
  }

  public boolean isRestorePending() {
    return restorePending;
  }

  /**
   * The protocol 24 addresses of the peers file while the switch is off: not part of this list,
   * only written back to the file.
   */
  private volatile List<Peer> carriedV24 = List.of();

  void carryV24(List<Peer> addresses) {
    carriedV24 = List.copyOf(addresses);
  }

  List<Peer> carriedV24() {
    return carriedV24;
  }

  /**
   * A copy of the peer list, taken under the read lock.
   *
   * <p>This is the only way out of this class for the whole list, and it replaces {@code
   * getPeerArrayList()}, which handed out the live {@link ArrayList} and left every caller to
   * implement the locking itself (T115; the DDD review calls this out as the leak that makes {@code
   * PeerList} an aggregate in name only).
   *
   * <p>Copy, not a locked iteration: iterating under the lock is what wedged a public seed node on
   * 2026-07-29 (T87). The loops around these snapshots connect sockets, disconnect peers and sleep
   * per peer, and all of that takes a peer's {@code writeBufferLock} — a lock that comes before
   * this one in the order above, and which the selector thread holds while it waits for this list's
   * write lock. The copy keeps the iteration {@code ConcurrentModificationException}-safe exactly
   * as the held lock did; nothing outside this class ever needed the lock for anything else, since
   * it guards the list structure and never the {@link Peer} objects in it.
   *
   * <p>Iteration order is the list's own order, i.e. whatever {@link #sortByPriority()} last
   * produced — unchanged by this method.
   */
  public List<Peer> snapshot() {
    readWriteLock.readLock().lock();
    try {
      return new ArrayList<>(peerArrayList);
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /**
   * Sorts the peer list so that the good peers are on top ({@link Peer#compareTo(Peer)}).
   *
   * <p>Under the write lock: the sort mutates the list in place. Callers used to take {@code
   * getReadWriteLock().writeLock()} and call {@code Collections.sort()} on the live list
   * themselves.
   *
   * @throws IllegalArgumentException if the comparison contract is violated mid-sort — a peer's
   *     priority depends on mutable state ({@code connected}, {@code retries}, the node's test
   *     counters), so a concurrent change can make {@code TimSort} throw. {@code OutboundHandler}
   *     handles this by skipping the round; it is deliberately not swallowed here.
   */
  public void sortByPriority() {
    readWriteLock.writeLock().lock();
    try {
      Collections.sort(peerArrayList);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Returns the size of the ArrayList which should contain all Peers.
   *
   * @return
   */
  public int size() {
    readWriteLock.readLock().lock();
    try {
      return peerArrayList.size();
    } finally {
      readWriteLock.readLock().unlock();
    }
  }

  /**
   * Call this method to update an identity/KademliaId of a Peer.
   *
   * <p>Two things this must not do, both of which it used to (TD162/TD164):
   *
   * <ol>
   *   <li><b>Create a second object for one identity.</b> The {@code newId} can already be owned by
   *       another {@link Peer} object — we dialled an address we only knew as a seed and the node
   *       behind it turns out to be one we already track under a different (or no) address. The
   *       blind {@code peerHashMap.put(newId, peer)} then dropped the owner out of the identity
   *       index while leaving it in the array list, i.e. it manufactured exactly the duplicate pair
   *       the TD142 redial loop ran on. The duplicate is dropped instead and the owner is returned.
   *   <li><b>Discard the peer's public key.</b> {@code setNodeId(new NodeId(newId))} replaces a
   *       {@link NodeId} that may carry the peer's Ed25519/X25519 keys with a key-less one, and the
   *       keys are what {@code PeerInHandshake.hasPublicKey()} / {@code calculateSharedSecret()}
   *       need — losing them costs a public-key round trip at best and desynchronises the handshake
   *       state machine at worst. They are only kept when the identity is unchanged: a different
   *       KademliaId means a different keypair, so for a genuine identity change the old keys are
   *       not just stale but wrong, and a key-less NodeId (which makes the handshake request the
   *       public key again) is the correct state.
   * </ol>
   *
   * @param peer the peer whose identity was just learned
   * @param newId the identity the peer announced
   * @return the peer that owns {@code newId} in this list afterwards: {@code peer} itself in the
   *     normal case, or the object that already owned the identity — in which case {@code peer} has
   *     been removed from the list and the caller must continue with the returned object.
   */
  public Peer updateKademliaId(Peer peer, KademliaId newId) {

    readWriteLock.writeLock().lock();
    try {
      KademliaId oldId = peer.getKademliaId();
      logger.debug("updating KadId, old {} new: {}", oldId, newId);

      Peer owner = peerHashMap.get(newId);
      if (owner != null && owner != peer) {
        logger.info(
            "identity {} is already owned by another peer object; dropping the duplicate for"
                + " {}:{}",
            newId,
            peer.getIp(),
            peer.getPort());
        removeExact(peer);
        adoptAddress(owner, peer);
        return owner;
      }

      if (oldId != null) {
        // Value-checked: if this peer is not the object registered under its own old id, that
        // entry belongs to someone else and must survive.
        peerHashMap.remove(oldId, peer);
      }
      if (!newId.equals(oldId)) {
        peer.setNodeId(new NodeId(newId));
      }
      peerHashMap.put(newId, peer);
      return peer;
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Moves the address of a dropped duplicate onto the peer that owns its identity, so that
   * enforcing "one object per identity" does not throw away the only address we have for a node we
   * are talking to right now.
   *
   * <p>Deliberately only fills a gap: an owner that already has an address keeps it. The identity
   * that triggers this merge comes from {@code ConnectionReaderThread.parseHandshake}, i.e. from
   * the <em>plaintext</em> part of the handshake — it is announced, not yet proven (the proof is
   * the first encrypted PING, several steps later). Overwriting a good address with the announced
   * one would therefore let anyone we dial claim another node's identity and make that node
   * undialable for us. Refreshing a stale address belongs behind that proof and is tracked
   * separately.
   *
   * <p>An address another peer owns is left alone as well. Callers must hold the write lock.
   */
  private void adoptAddress(Peer owner, Peer dropped) {
    if (owner.getIp() != null || !dropped.isDialable()) {
      // Only a dialable address is worth moving (T150/TD183). Port 0 is not an ephemeral remote
      // port -- it is the *listening* port the peer announced in its handshake, and a light
      // client has no listening socket, so it announces 0. Such an address can never be dialled,
      // and handing it to the owner would leave the owner addressed but still undialable, in the
      // shared "<ip>:0" bucket.
      return;
    }
    if (peerlistIpPort.containsKey(ipPortKey(dropped))) {
      return;
    }
    owner.ip = dropped.getIp();
    owner.port = dropped.getPort();
    peerlistIpPort.put(ipPortKey(owner), owner);
  }

  public Peer getGoodPeer() {
    return getGoodPeer(0.4f);
  }

  public Peer getGoodPeer(float upperPercent) {
    readWriteLock.writeLock().lock();
    try {
      Collections.sort(peerArrayList);

      int size = peerArrayList.size();

      if (size == 0) {
        return null;
      }

      // lets get a random x percent peer
      int max = (int) Math.ceil(size * upperPercent);

      int i = SecureRandoms.nextInt(max);

      return peerArrayList.get(i);
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }

  /**
   * Takes a peer's address away: out of the address map and off the peer object.
   *
   * <p>Both halves under one write lock (Copilot review, PR #369). They used to be two separate
   * critical sections with a gap in between, and the map is keyed by the peer's own ip and port, so
   * anything that ran in that gap saw a peer that still claimed an address it no longer owned. The
   * concrete damage: {@link #adoptAddress} decides under the lock whether a key is free and then
   * installs {@code owner} under it — if the clear's field write lands after that, the map points
   * at a peer whose ip is null, and no removal can ever take that entry out again, because {@link
   * #removeIpPortMapping} computes the key from the peer's (now null) ip. Ordered the other way
   * round, the freshly adopted address is silently dropped instead.
   *
   * <p>{@link Peer#removeIpAndPort()} is two field writes, so holding the lock across it does not
   * violate the "never block while holding this lock" rule documented on this class.
   *
   * @param peer the peer that loses its connection details
   */
  public void clearConnectionDetails(Peer peer) {
    Log.put("clearing peer: " + peer.getIp() + ":" + peer.getPort(), 50);
    readWriteLock.writeLock().lock();
    try {
      // Re-enters the lock; kept as the single mutation point for address-map removals.
      removeIpPortOnly(peer);
      peer.removeIpAndPort();
    } finally {
      readWriteLock.writeLock().unlock();
    }
  }
}
