package im.redpanda.transport;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import im.redpanda.core.NodeIdCodec;
import im.redpanda.core.ServerContext;
import im.redpanda.core.StateFormat;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.crypt.Utils;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * Persistence of the dialable peer list ({@code data/peers.json}; each further node of a process
 * has a file of its own, see {@link ServerContext#getPeersFileName()}).
 *
 * <p>T117: explicit JSON instead of a Java object stream. The old format pinned the fully qualified
 * names of {@code PeerSaveable}, {@code NodeId} and {@code KademliaId} into the file, which is what
 * made the package moves of T118 a state-destroying change (DDD review §5).
 *
 * <p><b>No migration path</b> (user decision 2026-09-01): the pre-T117 {@code data/peers.dat} is
 * neither read nor deleted — a node that finds only that file starts with an empty peer list and
 * bootstraps from {@code REDPANDA_KNOWN_NODES}. Losing the file costs nothing but the first
 * reconnect.
 *
 * <p>An entry is either a protocol 23 peer with its {@code nodeId}, or (since version 2) an address
 * at which a protocol 24 handshake of this node has found the node with {@code fingerprint}. The
 * latter is a hint to dial; who is there is shown by the next handshake only.
 */
@Slf4j
public class Saver {

  private Saver() {}

  public static final String SAVE_DIR = "data";

  /** Name of the peers file of the first node of a process. */
  public static final String PEERS_FILE = "peers.json";

  /**
   * System property overriding the directory of the peers file (default {@link #SAVE_DIR}, relative
   * to the working directory); used by tests so that Surefire forks sharing the working directory
   * don't collide on {@code data/peers.json}. Read once per save and per load, so a test can set it
   * per test; a blank value means the default.
   */
  public static final String PEERS_DIR_PROPERTY = "redpanda.peers.dir";

  /** Header {@code format} of the peers file. */
  static final String FORMAT = "redpanda-peers";

  /** Header {@code version} of the peers file. */
  static final int VERSION = 2;

  /** Version 1 has protocol 23 entries only and is still read. */
  private static final int OLDEST_VERSION = 1;

  /**
   * Guards the write to {@code peers.json}. The recurring {@code SaveJobs} and {@code
   * Server.shutdown} can both be in {@link #savePeers(ServerContext)} at the same time, and they
   * would race on the shared temporary file and its rename. Mirrors the {@code synchronized} on
   * {@code LocalSettings.save(int)}.
   */
  private static final Object SAVE_LOCK = new Object();

  /**
   * Snapshots the peer list under its read lock and persists the snapshot.
   *
   * <p>The callers used to hand the live list — {@code PeerList.getPeerArrayList()}, removed in
   * T115 — straight to {@link #savePeers(List)}, which iterates it. Network threads add and remove
   * peers concurrently, so the iteration could throw a {@code ConcurrentModificationException} and
   * the save was lost (the same class of bug as redpandaj#260 and REDPANDAJ-2DZ; every other
   * iteration site takes the lock). Only the snapshot is taken under the lock, the encoding and the
   * file I/O run without it.
   *
   * <p>While the peers of the last run are still to be restored ({@link
   * PeerList#isRestorePending()}) the file is left as it is.
   */
  public static void savePeers(ServerContext serverContext) {
    PeerList peerList = serverContext.getPeerList();
    if (peerList.isRestorePending()) {
      log.info("peers not restored yet, keeping the peers file");
      return;
    }
    List<Peer> peers = new ArrayList<>(peerList.snapshot());
    peers.addAll(peerList.carriedV24());
    savePeers(peers, serverContext.getPeersFileName());
  }

  /**
   * Persists the given peers. Callers holding a {@link PeerList} must use {@link
   * #savePeers(ServerContext)} instead — this overload assumes the list is not mutated
   * concurrently.
   *
   * <p>Written via a temporary file plus fsync and an atomic rename, for the same reason as {@code
   * LocalSettings.save()}: writing in place truncates the file first, so a failure half way through
   * leaves a corrupt file behind. That is less severe here (an unreadable peers file only costs the
   * known peers, {@link #loadPeers()} falls back to an empty list) but the pattern is three lines,
   * so there is no reason to keep the truncating write. The write is serialized on {@link
   * #SAVE_LOCK} so that two savers cannot race on the shared temporary file.
   */
  static void savePeers(List<Peer> peers) {
    savePeers(peers, PEERS_FILE);
  }

  private static void savePeers(List<Peer> peers, String fileName) {
    JsonArray peersJson = new JsonArray();

    for (Peer peer : peers) {
      // Only dialable peers are worth restoring: the whole point of the peers file is to have
      // addresses to connect to on the next start. Inbound-only entries (a light client announces
      // port 0, see Peer#isDialable) cannot be dialled by anyone, and persisting them is what let
      // them survive restarts and be re-gossiped afterwards - the affected node's peers.dat held 82
      // loopback entries alone (T86).
      if (!peer.isDialable()) {
        continue;
      }
      // Bootstrap peers may have a NodeId with a known KademliaId but no verify key yet
      // (handshake not completed): they cannot be written with it.
      if (peer.getNodeId() == null || !peer.getNodeId().hasKey()) {
        addAddressV24(peersJson, peer);
        continue;
      }
      PeerSaveable saveable = peer.toSaveable();
      JsonObject peerJson = new JsonObject();
      peerJson.addProperty("ip", saveable.ip);
      peerJson.addProperty("port", saveable.port);
      peerJson.add("nodeId", NodeIdCodec.nodeIdToJson(saveable.nodeId));
      peerJson.addProperty("retries", saveable.retries);
      peersJson.add(peerJson);
    }

    JsonObject document = StateFormat.document(FORMAT, VERSION);
    document.add("peers", peersJson);

    String saveDir = saveDir();
    File mkdirs = new File(saveDir);
    mkdirs.mkdir();

    synchronized (SAVE_LOCK) {
      try {
        StateFormat.writeAtomically(
            new File(saveDir + "/" + fileName),
            new File(saveDir + "/" + fileName + ".tmp"),
            new Gson().toJson(document).getBytes(StandardCharsets.UTF_8));
      } catch (IOException | RuntimeException ex) {
        log.error("Could not save peers", ex);
      }
    }
  }

  private static void addAddressV24(JsonArray peersJson, Peer peer) {
    Fingerprint node = peer.fingerprintV24 != null ? peer.fingerprintV24 : peer.savedFingerprintV24;
    // a service peer stands for a link, not for an address
    if (node == null || peer instanceof ServicePeerV24) {
      return;
    }
    JsonObject peerJson = new JsonObject();
    peerJson.addProperty("ip", peer.ip);
    peerJson.addProperty("port", peer.port);
    peerJson.addProperty("fingerprint", StateFormat.base64(node.bytes()));
    peersJson.add(peerJson);
  }

  /**
   * Restores the peers of the last run into the peer list. With protocol 24 its addresses go
   * through the rules of {@link AddressBookV24}; without, they are only kept for the file.
   *
   * @return how many entries of the file are in the peer list now
   */
  public static int restorePeers(ServerContext serverContext) {
    PeerList peerList = serverContext.getPeerList();
    int restored = 0;
    List<Peer> addressesV24 = new ArrayList<>();
    for (Peer peer : loadPeers(serverContext.getPeersFileName())) {
      if (peer.savedFingerprintV24 != null) {
        addressesV24.add(peer);
      } else {
        if (serverContext.isProtocol24()) {
          peer.restoredV24(null, serverContext.getConnectionHandler().linksV24().nanoTime());
        }
        peerList.add(peer);
        restored++;
      }
    }
    if (!serverContext.isProtocol24()) {
      peerList.carryV24(addressesV24);
      return restored;
    }
    AddressBookV24 addresses = serverContext.getConnectionHandler().linksV24().addresses();
    for (Peer peer : addressesV24) {
      if (addresses.restored(peer.ip, peer.port, peer.savedFingerprintV24)) {
        restored++;
      } else {
        log.info("not restoring peer {}:{}: not an address to dial", peer.ip, peer.port);
      }
    }
    return restored;
  }

  /**
   * Loads the dialable peers, protocol 23 ones first, or an empty list if there is none, the file
   * is unreadable, or only the pre-T117 {@code peers.dat} exists (never migrated, never deleted —
   * see the class javadoc).
   */
  static List<Peer> loadPeers() {
    return loadPeers(PEERS_FILE);
  }

  private static List<Peer> loadPeers(String fileName) {
    String saveDir = saveDir();
    File file = new File(saveDir + "/" + fileName);

    if (!file.exists()) {
      File legacy = legacyPeersFile(saveDir);
      if (legacy.exists()) {
        log.info(
            "ignoring the pre-T117 Java-serialized peer list {}: it is no longer read and can be"
                + " deleted; bootstrapping from the known nodes instead",
            legacy);
      }
      return new ArrayList<>();
    }

    try {
      JsonObject document = StateFormat.parseAnyVersion(Files.readAllBytes(file.toPath()), FORMAT);
      int version = StateFormat.optInt(document, "version", -1);
      if (version < OLDEST_VERSION || version > VERSION) {
        throw new IOException("unknown version " + document.get("version"));
      }
      JsonElement peersJson = document.get("peers");
      if (peersJson == null || !peersJson.isJsonArray()) {
        throw new IOException("missing array member 'peers'");
      }

      HashMap<KademliaId, Peer> loaded = new HashMap<>();
      List<Peer> addressesV24 = new ArrayList<>();
      for (JsonElement element : peersJson.getAsJsonArray()) {
        if (!element.isJsonObject()) {
          if (version >= 2) {
            log.info("not restoring a damaged peer entry: no object");
            continue;
          }
          throw new IOException("peers must hold objects");
        }
        JsonObject peerJson = element.getAsJsonObject();
        // an entry without a nodeId is an address of protocol 24; a damaged one costs only itself
        if (version >= 2 && !peerJson.has("nodeId")) {
          readAddressV24(peerJson).ifPresent(addressesV24::add);
          continue;
        }
        JsonElement ip = peerJson.get("ip");
        if (ip == null || !ip.isJsonPrimitive()) {
          throw new IOException("peer without an ip");
        }
        // savePeers writes only dialable peers (Peer#isDialable) with a non-negative retry count,
        // so anything else means the file is corrupt or tampered with - and the point of this file
        // is addresses to dial. Loading such an entry would re-introduce exactly the undialable
        // peers T86 removed, so the whole file is rejected instead.
        int port = StateFormat.optInt(peerJson, "port", 0);
        if (port <= 0 || port > 65535) {
          throw new IOException("peer with an undialable port: " + port);
        }
        int retries = StateFormat.optInt(peerJson, "retries", 0);
        if (retries < 0) {
          throw new IOException("peer with a negative retry count: " + retries);
        }
        if (!Utils.isIpLiteral(ip.getAsString())) {
          // T154a: the peer list matches addresses by string, so a peer persisted under a seed's
          // host name (by a node that ran before OutboundHandler.addKnownNodes resolved names)
          // never collapses onto the same node known by its IP and cannot be gossiped either. Drop
          // just this entry; the configured seed comes back resolved on the next reseed and the
          // identity with its first handshake.
          log.info("not restoring peer {}:{}: not an IP literal", ip.getAsString(), port);
          continue;
        }
        PeerSaveable saveable =
            new PeerSaveable(
                ip.getAsString(),
                port,
                NodeIdCodec.nodeIdFromJson(StateFormat.requireObject(peerJson, "nodeId")),
                retries);
        loaded.put(saveable.nodeId.getKademliaId(), saveable.toPeer());
      }
      List<Peer> peers = new ArrayList<>(loaded.values());
      peers.addAll(addressesV24);
      return peers;

    } catch (IOException | RuntimeException ex) {
      log.warn(
          "could not read {} ({}) - starting with an empty peer list, the file is kept",
          file,
          ex.toString());
    }

    return new ArrayList<>();
  }

  private static Optional<Peer> readAddressV24(JsonObject peerJson) {
    try {
      String ip = peerJson.get("ip").getAsString();
      int port = StateFormat.optInt(peerJson, "port", 0);
      byte[] fingerprint = StateFormat.optBase64(peerJson, "fingerprint");
      if (port <= 0 || port > 65535 || !Utils.isIpLiteral(ip) || fingerprint == null) {
        throw new IOException("incomplete or undialable");
      }
      Peer peer = new Peer(ip, port);
      peer.savedFingerprintV24 = new Fingerprint(fingerprint);
      return Optional.of(peer);
    } catch (IOException | RuntimeException ex) {
      log.info("not restoring a damaged peer entry: {}", ex.toString());
      return Optional.empty();
    }
  }

  /** {@value #PEERS_DIR_PROPERTY}, or {@link #SAVE_DIR} if it is unset or blank. */
  private static String saveDir() {
    String configured = System.getProperty(PEERS_DIR_PROPERTY);
    return configured == null || configured.isBlank() ? SAVE_DIR : configured;
  }

  static File peersFile(String saveDir) {
    return new File(saveDir + "/" + PEERS_FILE);
  }

  static File tmpPeersFile(String saveDir) {
    return new File(saveDir + "/" + PEERS_FILE + ".tmp");
  }

  /** The pre-T117 Java-serialized peer list. Never read, never deleted — only reported. */
  static File legacyPeersFile(String saveDir) {
    return new File(saveDir + "/peers.dat");
  }
}
