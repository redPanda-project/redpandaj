package im.redpanda.transport;

import static com.google.protobuf.ByteString.copyFrom;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.NodeId;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import java.nio.ByteBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class InboundCommandProcessorTest {

  private InboundCommandProcessor newProcessor(ServerContext ctx) {
    return new InboundCommandProcessor(ctx);
  }

  @Test
  void parseCommand_ping_writesPong() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 12345, ctx.getNodeId());
    peer.setConnected(true);
    // Ensure peer is recognized in peer list to satisfy PING precondition
    ctx.getPeerList().add(peer);

    // Prepare write buffer
    peer.writeBuffer = ByteBuffer.allocate(16);

    ByteBuffer dummy = ByteBuffer.allocate(0);
    int consumed = proc.parseCommand(Command.PING, dummy, peer);

    assertEquals(1, consumed);
    assertEquals(1, peer.writeBuffer.position());
    assertEquals(Command.PONG, peer.writeBuffer.get(0));
  }

  /**
   * TD132: a PING from a peer that is not in the peer list yet must be answered in the same pass.
   *
   * <p>The handler used to add the peer and then {@code return 0}. Zero means "frame incomplete" to
   * the dispatcher: {@code loopCommands} rewinds to the PING byte and stops, so no PONG was ever
   * written. The peer only got its PONG once it sent something else — a peer waiting for the PONG
   * stalled. Pinning both halves here: the peer is added AND one PONG byte is queued, and the
   * dispatcher reports the PING byte as consumed.
   */
  @Test
  void parseCommand_ping_fromPeerNotInPeerList_addsPeerAndWritesPong() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 12346, new NodeId());
    peer.setConnected(true);
    peer.writeBuffer = ByteBuffer.allocate(16);

    assertFalse(ctx.getPeerList().contains(peer.getKademliaId()));

    ByteBuffer dummy = ByteBuffer.allocate(0);
    int consumed = proc.parseCommand(Command.PING, dummy, peer);

    assertEquals(1, consumed);
    assertTrue(ctx.getPeerList().contains(peer.getKademliaId()));
    assertEquals(1, peer.writeBuffer.position());
    assertEquals(Command.PONG, peer.writeBuffer.get(0));
  }

  /**
   * The stall TD132 actually produced: driven through {@code loopCommands}, a lone PING byte from
   * an unknown peer left the byte in the buffer and produced no answer at all.
   */
  @Test
  void loopCommands_ping_fromPeerNotInPeerList_consumesByteAndWritesPong() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 12347, new NodeId());
    peer.setConnected(true);
    peer.writeBuffer = ByteBuffer.allocate(16);

    ByteBuffer readBuffer = ByteBuffer.allocate(16);
    readBuffer.put(Command.PING);
    proc.loopCommands(peer, readBuffer, true);

    // compact() leaves the buffer in write mode; position 0 means the PING byte was consumed.
    assertEquals(0, readBuffer.position());
    assertEquals(1, peer.writeBuffer.position());
    assertEquals(Command.PONG, peer.writeBuffer.get(0));
  }

  @Test
  void parseCommand_pong_updatesMetrics() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 12345, ctx.getNodeId());
    peer.setConnected(true);
    ctx.getPeerList().add(peer);

    peer.lastPinged = System.currentTimeMillis() - 50;

    ByteBuffer dummy = ByteBuffer.allocate(0);
    int consumed = proc.parseCommand(Command.PONG, dummy, peer);

    assertEquals(1, consumed);
    assertTrue(peer.getLastPongReceived() > 0);
    assertTrue(peer.ping >= 0);
  }

  @Test
  void parseCommand_kademliaGetAnswer_consumesExpectedLength() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 12345, ctx.getNodeId());
    peer.setConnected(true);
    ctx.getPeerList().add(peer);

    int ackId = 42;
    long timestamp = System.currentTimeMillis();
    byte[] pub = ctx.getNodeId().exportPublic();
    byte[] content = "hello".getBytes();

    // Build a simple DER-like signature
    int sigLen = 72;
    byte[] sig = new byte[sigLen];
    sig[0] = 0x30;
    sig[1] = (byte) (sigLen - 2);
    for (int i = 2; i < sigLen; i++) sig[i] = (byte) i;

    KademliaGetAnswer answerMsg =
        KademliaGetAnswer.newBuilder()
            .setAckId(ackId)
            .setTimestamp(timestamp)
            .setPublicKey(copyFrom(pub))
            .setContent(copyFrom(content))
            .setSignature(copyFrom(sig))
            .build();

    byte[] payload = answerMsg.toByteArray();

    ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
    buf.putInt(payload.length);
    buf.put(payload);
    buf.flip();

    int consumed = proc.parseCommand(Command.KADEMLIA_GET_ANSWER, buf, peer);

    assertEquals(1 + 4 + payload.length, consumed);
  }

  @Test
  void parseCommand_kademliaStore_savesAndAcks() {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    Peer peer = new Peer("127.0.0.1", 23456, ctx.getNodeId());
    peer.setConnected(true);
    ctx.getPeerList().add(peer);

    // Prepare write buffer for ACK
    peer.writeBuffer = ByteBuffer.allocate(256);

    // Build a valid KadContent signed by an arbitrary author key
    NodeId author = NodeId.generateWithSimpleKey();
    long timestamp = System.currentTimeMillis();
    byte[] pub = author.exportPublic();
    byte[] content = "store-me".getBytes();

    KadContent kadContent = new KadContent(timestamp, pub, content);
    kadContent.signWith(author);

    int jobId = 77;

    KademliaStore storeMsg =
        KademliaStore.newBuilder()
            .setJobId(jobId)
            .setTimestamp(kadContent.getTimestamp())
            .setPublicKey(copyFrom(kadContent.getPubkey()))
            .setContent(copyFrom(kadContent.getContent()))
            .setSignature(copyFrom(kadContent.getSignature()))
            .build();

    byte[] payload = storeMsg.toByteArray();
    ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
    buf.putInt(payload.length);
    buf.put(payload);
    buf.flip();

    // Exercise
    int consumed = proc.parseCommand(Command.KADEMLIA_STORE, buf, peer);

    // Verify consumed bytes
    assertEquals(1 + 4 + payload.length, consumed);

    // Verify content is stored
    KadContent stored = ctx.getKadStoreManager().get(kadContent.getId());
    assertNotNull(stored);

    // Verify ACK written
    peer.writeBuffer.flip();
    assertTrue(peer.writeBuffer.remaining() >= 1 + 4);
    assertEquals(Command.JOB_ACK, peer.writeBuffer.get());

    int ackLen = peer.writeBuffer.getInt();
    byte[] ackBytes = new byte[ackLen];
    peer.writeBuffer.get(ackBytes);

    Assertions.assertDoesNotThrow(
        () -> {
          JobAck ackProto = JobAck.parseFrom(ackBytes);
          assertEquals(jobId, ackProto.getJobId());
        },
        "Failed to parse ACK protobuf: ");
  }

  @Test
  void parseCommand_requestPeerList_skipsPeerWithNullIp() throws Exception {
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    // Add valid peer
    Peer validPeer = new Peer("127.0.0.1", 11111, ctx.getNodeId());
    ctx.getPeerList().add(validPeer);

    // Add invalid peer (null IP)
    Peer invalidPeer = new Peer("1.2.3.4", 22222);
    ctx.getPeerList().add(invalidPeer);
    invalidPeer.ip = null;

    Peer requestingPeer = new Peer("10.0.0.1", 33333, ctx.getNodeId());
    requestingPeer.setConnected(true);
    requestingPeer.writeBuffer = ByteBuffer.allocate(4096);

    ByteBuffer dummy = ByteBuffer.allocate(0);
    // This call would throw NPE before the fix
    int consumed = proc.parseCommand(Command.REQUEST_PEERLIST, dummy, requestingPeer);

    assertEquals(1, consumed);

    // Check response
    requestingPeer.writeBuffer.flip();
    assertEquals(Command.SEND_PEERLIST, requestingPeer.writeBuffer.get());
    int len = requestingPeer.writeBuffer.getInt();
    byte[] data = new byte[len];
    requestingPeer.writeBuffer.get(data);

    im.redpanda.proto.SendPeerList sendPeerList = im.redpanda.proto.SendPeerList.parseFrom(data);

    boolean foundInvalid = false;
    for (im.redpanda.proto.PeerInfoProto p : sendPeerList.getPeersList()) {
      if (p.getPort() == 22222) foundInvalid = true;
    }
    assertFalse(foundInvalid, "Peer with null IP should be skipped");
    assertTrue(sendPeerList.getPeersCount() >= 1);
  }

  @Test
  void parseCommand_requestPeerList_includesEncryptionPublicKey() throws Exception {
    // MS04: peers with a known NodeId must expose their X25519 encryption public key so
    // clients can select garlic hops
    ServerContext ctx = ServerContext.buildDefaultServerContext();
    InboundCommandProcessor proc = newProcessor(ctx);

    NodeId knownNodeId = NodeId.generateWithSimpleKey();
    Peer knownPeer = new Peer("127.0.0.1", 44444, knownNodeId);
    ctx.getPeerList().add(knownPeer);

    Peer requestingPeer = new Peer("10.0.0.1", 33333, ctx.getNodeId());
    requestingPeer.setConnected(true);
    requestingPeer.writeBuffer = ByteBuffer.allocate(4096);

    proc.parseCommand(Command.REQUEST_PEERLIST, ByteBuffer.allocate(0), requestingPeer);

    requestingPeer.writeBuffer.flip();
    assertEquals(Command.SEND_PEERLIST, requestingPeer.writeBuffer.get());
    int len = requestingPeer.writeBuffer.getInt();
    byte[] data = new byte[len];
    requestingPeer.writeBuffer.get(data);

    im.redpanda.proto.SendPeerList sendPeerList = im.redpanda.proto.SendPeerList.parseFrom(data);
    boolean found = false;
    for (im.redpanda.proto.PeerInfoProto p : sendPeerList.getPeersList()) {
      if (p.getPort() == 44444) {
        found = true;
        assertArrayEquals(
            java.util.Arrays.copyOfRange(knownNodeId.exportPublic(), 32, 64),
            p.getEncryptionPublicKey().toByteArray());
      }
    }
    assertTrue(found, "peer with known NodeId must be in the list");
  }
}
