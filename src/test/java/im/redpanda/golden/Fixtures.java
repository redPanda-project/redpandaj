package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Fixed inputs of the golden tests: node identities with fixed private keys, contexts and peers
 * whose written bytes a test can read back.
 *
 * <p>Identities are assembled by {@link Reference} from the documented 128-byte private export
 * layout and enter production through {@code NodeId.importWithPrivate(byte[])} — bytes in, nothing
 * else.
 */
final class Fixtures {

  private static final HexFormat HEX = HexFormat.of();

  private Fixtures() {}

  static byte[] hex(String hex) {
    return HEX.parseHex(hex);
  }

  static String hex(byte[] bytes) {
    return HEX.formatHex(bytes);
  }

  static byte[] ascii(String text) {
    return text.getBytes(StandardCharsets.US_ASCII);
  }

  /** {@code length} bytes {@code start, start + 1, ...} — a recognisable fixed filler. */
  static byte[] counting(int start, int length) {
    byte[] bytes = new byte[length];
    for (int i = 0; i < length; i++) {
      bytes[i] = (byte) (start + i);
    }
    return bytes;
  }

  // ---------------------------------------------------------------------------------------------
  // identities
  // ---------------------------------------------------------------------------------------------

  /** The 32-byte seed of the named fixture identity (the Ed25519 private key). */
  static byte[] seed(String name) {
    return Reference.sha256(ascii("redpanda-golden-identity:" + name));
  }

  /** The Ed25519 verify key of the named identity. */
  static byte[] verifyKey(String name) {
    return Reference.ed25519Public(seed(name));
  }

  /** The X25519 private key of the named identity: SHA-256 of the seed (NodeId.fromSeed rule). */
  static byte[] x25519Private(String name) {
    return Reference.sha256(seed(name));
  }

  static byte[] x25519Public(String name) {
    return Reference.x25519Public(x25519Private(name));
  }

  /** {@code [32 signing key][32 verify key][32 X25519 private][32 X25519 public]}. */
  static byte[] privateExport(String name) {
    return Reference.concat(seed(name), verifyKey(name), x25519Private(name), x25519Public(name));
  }

  /** {@code [32 verify key][32 X25519 public]}. */
  static byte[] publicExport(String name) {
    return Reference.concat(verifyKey(name), x25519Public(name));
  }

  /** First 20 bytes of SHA-256(verify key). */
  static byte[] kademliaId(String name) {
    return Arrays.copyOf(Reference.sha256(verifyKey(name)), 20);
  }

  static NodeId identity(String name) {
    return NodeId.importWithPrivate(privateExport(name));
  }

  static NodeId publicIdentity(String name) {
    return NodeId.importPublic(publicExport(name));
  }

  /**
   * X25519 public keys for which the agreement yields the all-zero secret whatever the private key
   * is (RFC 7748 section 6.1): the neutral element, the points of order 2, 4 and 8, and the
   * non-canonical encodings of 0 and 1. A peer that sends one of them as its ephemeral key would
   * know the "shared" secret in advance.
   */
  static Map<String, byte[]> degenerateX25519Keys() {
    Map<String, byte[]> keys = new LinkedHashMap<>();
    keys.put("zero", new byte[32]);
    keys.put("one", hex("0100000000000000000000000000000000000000000000000000000000000000"));
    keys.put("order-8", hex("e0eb7a7c3b41b8ae1656e3faf19fc46ada098deb9c32b1fd866205165f49b800"));
    keys.put(
        "order-8-other", hex("5f9c95bca3508c24b1d0b1559c83ef5b04445cc4581c8e86d8224eddd09f1157"));
    keys.put("p-minus-1", hex("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    keys.put("p", hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    keys.put("p-plus-1", hex("eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"));
    return keys;
  }

  // ---------------------------------------------------------------------------------------------
  // nodes and their connections
  // ---------------------------------------------------------------------------------------------

  /** A bare node context that owns the named identity. No settings, no stores, no threads. */
  static ServerContext context(String name) {
    ServerContext context = new ServerContext();
    context.setPort(-1);
    context.setNodeId(identity(name));
    return context;
  }

  /**
   * Registers a connected peer for the named identity (public keys only) in {@code host}'s peer
   * list; what the node queues for that peer can be read back with {@link #takeWritten(Peer)}.
   */
  static Peer connect(ServerContext host, String name, int port) {
    Peer peer = new Peer("127.0.0.1", port, publicIdentity(name));
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
    host.getPeerList().add(peer);
    return peer;
  }

  /** A connected peer without identity, for request/response exchanges. */
  static Peer client(int port) {
    Peer peer = new Peer("127.0.0.1", port);
    peer.setConnected(true);
    PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
    return peer;
  }

  /** Everything the node queued for the peer since the last call. */
  static byte[] takeWritten(Peer peer) {
    ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
    buffer.flip();
    byte[] written = new byte[buffer.remaining()];
    buffer.get(written);
    buffer.clear();
    return written;
  }

  /**
   * The payload of the single {@code [1 command][4 length][payload]} frame the node queued for the
   * peer since the last call.
   */
  static byte[] takeFrame(Peer peer, byte command) {
    ByteBuffer written = ByteBuffer.wrap(takeWritten(peer));
    assertThat(written.hasRemaining()).as("the node queued a frame for the peer").isTrue();
    assertThat(written.get()).as("frame command").isEqualTo(command);
    byte[] payload = Reference.take(written, written.getInt());
    assertThat(written.hasRemaining()).as("exactly one frame queued").isFalse();
    return payload;
  }
}
