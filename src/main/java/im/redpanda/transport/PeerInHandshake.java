package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Connection state during the TCP handshake (protocol v23, MS03): 64-byte NodeId public key
 * exchange (Ed25519 verify key + X25519 encryption key), ephemeral X25519 key exchange, HKDF-SHA256
 * session keys, framed AES-256-GCM ({@link GcmFramedStreams}). The v22 transition path
 * (brainpool/AES-CTR) was removed in sdd02 phase 2.
 *
 * <p>The algorithms are those of the connection's {@link LinkSuite}; this class holds the handshake
 * state and delegates the key schedule to {@link LinkKeySchedule} and the framing to {@link
 * GcmFramedStreams}, each of which takes the suite as a parameter.
 */
public class PeerInHandshake implements HalfOpenConnection {

  /** v23: HKDF info strings for the per-direction session keys. */
  public static final byte[] HKDF_INFO_TCP_CLIENT = LinkKeySchedule.INFO_TCP_CLIENT;

  public static final byte[] HKDF_INFO_TCP_SERVER = LinkKeySchedule.INFO_TCP_SERVER;

  String ip;
  int port = 0;
  // port above is replaced by the one the other side announces
  private final int dialledPort;
  int status = 0;
  KademliaId identity;
  NodeId nodeId;
  Peer peer;
  SocketChannel socketChannel;
  SelectionKey key;

  /** The lock of the selector {@link #key} belongs to. */
  private ReentrantLock selectorLock;

  boolean lightClient = false;
  int protocolVersion;

  /** True if we opened this connection (TCP client role for the v23 key schedule). */
  private final boolean initiatedByUs;

  boolean weSendOurRandom = false;
  boolean awaitingEncryption = false;
  boolean encryptionActive = false;

  /** The link suite of this connection; every algorithm and length below comes from it. */
  private final LinkSuite linkSuite;

  // ---- v23 state ----
  private KeyPair ephemeralKeyFromUs;
  private byte[] ephemeralPublicFromThem;
  private byte[] sendKey;
  private byte[] receiveKey;

  private PeerChiperStreams peerChiperStreams;

  /**
   * Bytes of a plaintext handshake command that did not fit into the read that started it
   * (REDPANDAJ-2FA). The plaintext phase is framed by fixed command lengths, not by a length
   * prefix, so a command split across two reads used to be undecodable: SEND_PUBLIC_KEY threw
   * BufferUnderflowException and ACTIVATE_ENCRYPTION closed the connection ("not enough bytes for
   * encryption..."), which cost the peer a full redial. They are carried over to the next read
   * instead. Never larger than the longest command (1 + 64 bytes).
   */
  private byte[] plaintextHandshakeCarry;

  private final long createdAt;

  /** Incoming connection (accepted by our ServerSocketChannel). */
  public PeerInHandshake(String ip, SocketChannel socketChannel) {
    this(ip, null, socketChannel, false, protocol23LinkSuite());
  }

  /** Outgoing connection (initiated by us). */
  public PeerInHandshake(String ip, Peer peer, SocketChannel socketChannel) {
    this(ip, peer, socketChannel, true, protocol23LinkSuite());
  }

  /**
   * A handshake over the given link suite. The public constructors pass the protocol-23 suite;
   * tests run the same handshake over other registry rows (MS-CA §8.2).
   *
   * @param initiatedByUs true for an outgoing connection (we are the TCP client)
   */
  PeerInHandshake(
      String ip, Peer peer, SocketChannel socketChannel, boolean initiatedByUs, LinkSuite suite) {
    this.ip = ip;
    this.peer = peer;
    this.socketChannel = socketChannel;
    this.initiatedByUs = initiatedByUs;
    this.dialledPort = initiatedByUs && peer != null ? peer.getPort() : 0;
    this.linkSuite = suite;
    createdAt = System.currentTimeMillis();
  }

  /**
   * The link suite of a protocol-23 connection. Protocol 23 negotiates nothing, so this is a
   * constant; it is the one place where the transport context asks {@link Protocol23Suites}, and
   * the place where MS-CA phase 2 (protocol 24) puts the negotiated suite instead.
   */
  private static LinkSuite protocol23LinkSuite() {
    return Protocol23Suites.link();
  }

  /**
   * 0 default value, before any handshake was parsed.
   *
   * <p>1 first handshake was parsed, here we are waiting to obtain more information of the peer
   * like the public key to finish the complete handshake. 2 do not connect, connected to ourselves
   * or blacklisted -1 handshake finished from our site, we do not expect more data before switching
   * to encryption. We are waiting for the switching byte to start the encryption.
   *
   * @param status
   */
  public void setStatus(int status) {
    this.status = status;
  }

  /**
   * For the status information see the setter method.
   *
   * @return
   */
  public int getStatus() {
    return status;
  }

  /**
   * Registers this handshake's channel with the selector.
   *
   * @return {@code true} if the channel was registered and the handshake is now owned by the
   *     selector loop; {@code false} if registration failed — in that case the channel has been
   *     closed and the peer disconnected, so the caller must not treat the connection as
   *     established (see {@code OutboundHandler.connectTo}, whose backoff pacing depends on it).
   */
  public boolean addConnection(ConnectionHandler handler, boolean alreadyConnected) {
    boolean registered = false;
    try {
      socketChannel.configureBlocking(false);

      handler.selectorLock.lock();
      try {
        if (handler.isClosed()) {
          return false; // the node has ended; the finally below releases the channel
        }
        handler.selector.wakeup();

        if (alreadyConnected) {
          this.key = socketChannel.register(handler.selector, SelectionKey.OP_READ, this);
        } else {
          this.key = socketChannel.register(handler.selector, SelectionKey.OP_CONNECT, this);
        }
      } finally {
        handler.selectorLock.unlock();
      }

      handler.selector.wakeup();
      registered = true;
    } catch (IOException ex) {
      ex.printStackTrace();
    } finally {
      if (!registered) {
        // The channel we just failed to register is OUR field — peer.disconnect() closes
        // peer.socketChannel, which is still null at this point (it is only handed over to the
        // Peer once the handshake completes), so it would leave this channel open forever.
        // The finally also covers unchecked failures (e.g. ClosedSelectorException during
        // shutdown), which propagate to the caller after the channel has been released.
        closeSocketChannelQuietly();
        if (peer != null) {
          peer.disconnect("could not init connection....");
        }
      }
    }
    return registered;
  }

  private void closeSocketChannelQuietly() {
    try {
      socketChannel.close();
    } catch (IOException closeEx) {
      closeEx.printStackTrace();
    }
  }

  /**
   * Prepends the bytes stashed by the previous read (REDPANDAJ-2FA) to {@code justRead} and clears
   * the stash. Returns {@code justRead} unchanged when there is nothing to carry over, which is the
   * normal case.
   */
  ByteBuffer prependPlaintextHandshakeCarry(ByteBuffer justRead) {
    if (plaintextHandshakeCarry == null) {
      return justRead;
    }
    ByteBuffer merged =
        ByteBuffer.allocate(plaintextHandshakeCarry.length + justRead.remaining())
            .put(plaintextHandshakeCarry)
            .put(justRead);
    plaintextHandshakeCarry = null;
    merged.flip();
    return merged;
  }

  /** Stashes the not-yet-decodable tail of a plaintext handshake read for the next read. */
  void setPlaintextHandshakeCarry(byte[] carry) {
    plaintextHandshakeCarry = carry;
  }

  int plaintextHandshakeCarryLength() {
    return plaintextHandshakeCarry == null ? 0 : plaintextHandshakeCarry.length;
  }

  public int getPort() {
    return port;
  }

  /** The port we connected to; 0 for an incoming connection. */
  int getDialledPort() {
    return dialledPort;
  }

  public void setPort(int port) {
    this.port = port;
  }

  /**
   * True if we opened this connection. Used by the simultaneous-open tie-break in {@code
   * ConnectionHandler.setupConnection} (TD163) and by the v23 key schedule.
   */
  public boolean isInitiatedByUs() {
    return initiatedByUs;
  }

  public KademliaId getIdentity() {
    return identity;
  }

  public void setIdentity(KademliaId identity) {
    this.identity = identity;
  }

  public Peer getPeer() {
    return peer;
  }

  public void setPeer(Peer peer) {
    this.peer = peer;
  }

  ReentrantLock getSelectorLock() {
    return selectorLock;
  }

  void setSelectorLock(ReentrantLock selectorLock) {
    this.selectorLock = selectorLock;
  }

  public void setKey(SelectionKey key) {
    this.key = key;
  }

  public SelectionKey getKey() {
    return key;
  }

  public SocketChannel getSocketChannel() {
    return socketChannel;
  }

  /**
   * The peer's public {@link NodeId} as far as this handshake can tell — see {@link
   * #resolvePeerNodeId()}, which is the single source of truth for it.
   */
  public NodeId getNodeId() {
    return resolvePeerNodeId();
  }

  /**
   * The peer's public NodeId, taken from this handshake or, failing that, from the {@link Peer}
   * object it belongs to.
   *
   * <p>Both objects carry one, and they can disagree. This handshake's own field is set by {@code
   * OutboundHandler.connectTo} (only when the peer already had a NodeId), by {@code
   * ConnectionReaderThread.parseHandshake} on two of its branches, and by SEND_PUBLIC_KEY; the
   * {@link Peer} gets one from the peer list, from a restored {@code PeerSaveable}, from gossip or
   * from the same SEND_PUBLIC_KEY. Reading one of them in {@link #hasPublicKey()} and the other in
   * {@link #calculateSharedSecret(ServerContext)} is what produced {@code RuntimeException:
   * calculateSharedSecret: missing the peers public NodeId keys} on the testnet after the T120a
   * deploy: we dialled a node through an id-less placeholder, {@code PeerList.updateKademliaId}
   * handed the handshake over to the registered peer object for that identity — which already had
   * the keys — and {@code parseHandshake}'s "the peer already has a keyed NodeId" branch goes to
   * status -1 without ever copying them onto the handshake. {@code hasPublicKey()} then said yes
   * (it asked the peer) and the key schedule found nothing (it asked the handshake).
   *
   * <p>Private on purpose: this is the resolution rule of the handshake state machine, and the
   * three methods below are the only way it should ever be observed from the outside.
   *
   * <p>Preferring a keyed NodeId over a key-less one is safe: a NodeId that carries keys derives
   * its {@link KademliaId} from its Ed25519 verify key, so it is self-certifying, and it is only
   * used here when it belongs to the identity this connection announced.
   *
   * @return a NodeId with keys if either side has one for this connection's identity, otherwise
   *     whatever this handshake was given (possibly key-less, possibly {@code null}) — so a caller
   *     that finds no key still takes the REQUEST_PUBLIC_KEY path instead of failing
   */
  private NodeId resolvePeerNodeId() {
    if (nodeId != null && nodeId.hasKey()) {
      return nodeId;
    }
    NodeId fromPeer = peer == null ? null : peer.getNodeId();
    if (fromPeer != null && identity != null && !identity.equals(fromPeer.getKademliaId())) {
      // Not this connection's identity — the peer object belongs to someone else, so its keys
      // would derive a session secret for the wrong node.
      fromPeer = null;
    }
    if (fromPeer != null && fromPeer.hasKey()) {
      return fromPeer;
    }
    return nodeId != null ? nodeId : fromPeer;
  }

  public boolean isLightClient() {
    return lightClient;
  }

  public void setNodeId(NodeId nodeId) {
    this.nodeId = nodeId;
  }

  // -------------------------------------------------------------------------------------------
  // v23: ephemeral X25519 key exchange + HKDF key schedule
  // -------------------------------------------------------------------------------------------

  /**
   * Our encoded ephemeral public key of the link suite's key agreement (32 bytes X25519 in protocol
   * 23). The key pair is generated on the first call, not earlier.
   */
  public byte[] getEphemeralPublicFromUs() {
    if (ephemeralKeyFromUs == null) {
      ephemeralKeyFromUs = linkSuite.keyAgreement().generateKeyPair();
    }
    return ephemeralKeyFromUs.publicKey().bytes();
  }

  /**
   * Length of an encoded ephemeral public key on this connection, i.e. of the payload of
   * ACTIVATE_ENCRYPTION — read from the link suite's key agreement.
   */
  int ephemeralPublicKeyLength() {
    return linkSuite.keyAgreement().publicKeyLength();
  }

  public void setEphemeralPublicFromThem(byte[] ephemeralPublicFromThem) {
    this.ephemeralPublicFromThem = ephemeralPublicFromThem;
  }

  /**
   * Derives the session keys for this connection: X25519(ephemeralA, ephemeralB) + HKDF-SHA256 with
   * the sorted verify keys as salt (v23). This method only resolves the inputs from the handshake
   * state; the schedule itself is {@link LinkKeySchedule#derive}.
   *
   * @throws PeerProtocolException if the peer's ephemeral key is a degenerate X25519 point (RFC
   *     7748 contributory-behaviour check). A conforming client derives its ephemeral public key
   *     from a random scalar and can never produce one, so this only ever fires for a broken or
   *     hostile peer: drop the handshake quietly, like every other protocol violation on this path.
   */
  public void calculateSharedSecret(ServerContext serverContext) throws PeerProtocolException {
    NodeId peerNodeId = resolvePeerNodeId();
    if (peerNodeId == null || !peerNodeId.hasKey()) {
      throw new RuntimeException("calculateSharedSecret: missing the peers public NodeId keys");
    }
    if (ephemeralKeyFromUs == null || ephemeralPublicFromThem == null) {
      throw new RuntimeException("calculateSharedSecret: ephemeral keys not exchanged yet");
    }

    LinkKeySchedule.SessionKeys sessionKeys =
        LinkKeySchedule.derive(
            linkSuite,
            ephemeralKeyFromUs.privateKey(),
            ephemeralPublicFromThem,
            serverContext.getNodeId().getVerifyKeyBytes(),
            peerNodeId.getVerifyKeyBytes(),
            initiatedByUs);
    sendKey = sessionKeys.sendKey();
    receiveKey = sessionKeys.receiveKey();
  }

  public boolean isWeSendOurRandom() {
    return weSendOurRandom;
  }

  public void setWeSendOurRandom(boolean weSendOurRandom) {
    this.weSendOurRandom = weSendOurRandom;
  }

  public boolean isAwaitingEncryption() {
    return awaitingEncryption;
  }

  public void setAwaitingEncryption(boolean awaitingEncryption) {
    this.awaitingEncryption = awaitingEncryption;
  }

  /**
   * True if we obtained the keys of the peer required to derive the session secret.
   *
   * <p>Asks exactly the same question {@link #calculateSharedSecret(ServerContext)} will answer
   * itself — see {@link #resolvePeerNodeId()}. It used to read the {@link Peer}'s NodeId while the
   * key schedule read this handshake's own, so a "yes" here could still leave the key schedule
   * empty-handed. Also null-safe now: an inbound handshake has no peer until {@code parseHandshake}
   * runs.
   */
  public boolean hasPublicKey() {
    NodeId peerNodeId = resolvePeerNodeId();
    return peerNodeId != null && peerNodeId.hasKey();
  }

  public boolean isEncryptionActive() {
    return encryptionActive;
  }

  public void activateEncryption() {
    encryptionActive = true;
    if (sendKey == null || receiveKey == null) {
      throw new IllegalStateException("activateEncryption: session keys not derived yet");
    }
    peerChiperStreams = new GcmFramedStreams(linkSuite.aead(), sendKey, receiveKey);
  }

  public PeerChiperStreams getPeerChiperStreams() {
    return peerChiperStreams;
  }

  public long getCreatedAt() {
    return createdAt;
  }

  public void setLightClient(boolean lightClient) {
    this.lightClient = lightClient;
  }

  public void setProtocolVersion(int protocolVersion) {
    this.protocolVersion = protocolVersion;
  }
}
