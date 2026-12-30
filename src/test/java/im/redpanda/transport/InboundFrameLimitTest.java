package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.proto.KademliaStore;
import im.redpanda.proto.NodeIdProto;
import im.redpanda.proto.PeerInfoProto;
import im.redpanda.proto.SendPeerList;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingApkUpdate;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingFlaschenpost;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingJarUpdate;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingKademlia;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingOutbound;
import im.redpanda.transport.InboundCommandProcessorRoutingTest.RecordingPeerExchange;
import im.redpanda.updater.ApkUpdateHandler;
import im.redpanda.updater.JarUpdateHandler;
import im.redpanda.updater.UpdateTransfer;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/** Size limits of inbound messages: framed commands and the content of updates. */
class InboundFrameLimitTest {

  static {
    ByteBufferPool.init();
  }

  private static final byte[] FRAMED = {
    Command.SEND_PEERLIST,
    Command.JOB_ACK,
    Command.KADEMLIA_GET,
    Command.KADEMLIA_STORE,
    Command.KADEMLIA_GET_ANSWER,
    Command.FLASCHENPOST_PUT,
    Command.FLASCHENPOST_V2,
    Command.OUTBOUND_REGISTER_OH_REQ,
    Command.OUTBOUND_FETCH_REQ,
    Command.OUTBOUND_REVOKE_OH_REQ,
    Command.OUTBOUND_ACK_FETCH_REQ,
    Command.OUTBOUND_SUBSCRIBE_REQ
  };

  /** The agreed maximum of every framed command; a change here is a decision, not a refactoring. */
  private static final Map<Byte, Integer> EXPECTED_LIMITS =
      Map.ofEntries(
          Map.entry(Command.SEND_PEERLIST, 320 * 1024),
          Map.entry(Command.JOB_ACK, 16 * 1024),
          Map.entry(Command.KADEMLIA_GET, 16 * 1024),
          Map.entry(Command.KADEMLIA_STORE, 320 * 1024),
          Map.entry(Command.KADEMLIA_GET_ANSWER, 320 * 1024),
          Map.entry(Command.FLASCHENPOST_PUT, 320 * 1024),
          Map.entry(Command.FLASCHENPOST_V2, 64 * 1024),
          Map.entry(Command.OUTBOUND_REGISTER_OH_REQ, 16 * 1024),
          Map.entry(Command.OUTBOUND_FETCH_REQ, 16 * 1024),
          Map.entry(Command.OUTBOUND_REVOKE_OH_REQ, 16 * 1024),
          Map.entry(Command.OUTBOUND_ACK_FETCH_REQ, 16 * 1024),
          Map.entry(Command.OUTBOUND_SUBSCRIBE_REQ, 16 * 1024));

  /** Skipped up to 40 MiB instead of ending the connection. */
  private static final List<Byte> PASSED_ON =
      List.of(
          Command.FLASCHENPOST_PUT,
          Command.KADEMLIA_STORE,
          Command.KADEMLIA_GET_ANSWER,
          Command.SEND_PEERLIST);

  private final List<String> calls = new ArrayList<>();

  private InboundCommandProcessor newProcessor() {
    return new InboundCommandProcessor(
        new RecordingPeerExchange(calls),
        new RecordingJarUpdate(calls),
        new RecordingApkUpdate(calls),
        new RecordingKademlia(calls),
        new RecordingFlaschenpost(calls),
        new RecordingOutbound(calls));
  }

  /** As {@link #newProcessor}, with the real handler of update content. */
  private InboundCommandProcessor newProcessorWithUpdates() {
    return new InboundCommandProcessor(
        new RecordingPeerExchange(calls),
        new JarUpdateHandler(new ServerContext()),
        new RecordingApkUpdate(calls),
        new RecordingKademlia(calls),
        new RecordingFlaschenpost(calls),
        new RecordingOutbound(calls));
  }

  private static Peer connectedPeer() {
    Peer peer = new Peer("127.0.0.1", 1234);
    peer.setConnected(true);
    return peer;
  }

  private static ByteBuffer head(int length) {
    ByteBuffer buffer = ByteBuffer.allocate(4);
    buffer.putInt(length).flip();
    return buffer;
  }

  private static ByteBuffer frame(byte[] payload) {
    ByteBuffer buffer = ByteBuffer.allocate(4 + payload.length);
    buffer.putInt(payload.length).put(payload).flip();
    return buffer;
  }

  @Test
  void everyFramedCommandHasALimit() {
    InboundCommandProcessor processor = newProcessor();
    List<Byte> found = new ArrayList<>();
    for (int b = Byte.MIN_VALUE; b <= Byte.MAX_VALUE; b++) {
      int max = processor.maxPayload((byte) b);
      if (max != -1) {
        found.add((byte) b);
        assertThat(max).as("limit of command %s", b).isBetween(1, 64 * 1024 * 1024);
      }
    }
    List<Byte> expected = new ArrayList<>();
    for (byte b : FRAMED) {
      expected.add(b);
    }
    assertThat(found).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void theLimitsAreTheAgreedOnes() {
    InboundCommandProcessor processor = newProcessor();
    assertThat(EXPECTED_LIMITS.keySet()).containsExactlyInAnyOrderElementsOf(boxed(FRAMED));
    EXPECTED_LIMITS.forEach(
        (command, limit) ->
            assertThat(processor.maxPayload(command))
                .as("limit of command %s", command)
                .isEqualTo(limit));
  }

  /** A record of 64 KiB forwarded with a job id, and what an older node sends, passes. */
  @Test
  void aDhtFrameOfAnOlderNodeAndAForwardedRecordPass() {
    InboundCommandProcessor processor = newProcessor();
    for (byte command : new byte[] {Command.KADEMLIA_STORE, Command.KADEMLIA_GET_ANSWER}) {
      for (int size : new int[] {262_144, 262_149, 300 * 1024, 320 * 1024}) {
        calls.clear();
        Peer peer = connectedPeer();
        assertThat(processor.parseCommand(command, frame(new byte[size]), peer))
            .as("command %s, %s bytes", command, size)
            .isEqualTo(1 + 4 + size);
        assertThat(peer.isConnected()).isTrue();
      }
    }
  }

  @Test
  void aNegativeLengthEndsTheConnectionAtOnce() {
    for (byte command : FRAMED) {
      calls.clear();
      Peer peer = connectedPeer();
      assertThat(newProcessor().parseCommand(command, head(-1), peer)).isZero();
      assertThat(peer.isConnected()).as("command %s", command).isFalse();
      assertThat(calls).isEmpty();
    }
  }

  @Test
  void aLengthAboveTheLimitEndsTheConnectionOrIsSkippedAfterTheHeader() {
    InboundCommandProcessor processor = newProcessor();
    for (byte command : FRAMED) {
      for (int length : new int[] {processor.maxPayload(command) + 1, Integer.MAX_VALUE}) {
        Peer peer = connectedPeer();
        // only the four length bytes are there: the payload is neither waited for nor buffered
        ByteBuffer buffer = head(length);
        boolean skipped = length != Integer.MAX_VALUE && PASSED_ON.contains(command);
        assertThat(processor.parseCommand(command, buffer, peer))
            .as("command %s, length %s", command, length)
            .isEqualTo(skipped ? 1 + 4 + length : 0);
        assertThat(peer.isConnected())
            .as("command %s, length %s", command, length)
            .isEqualTo(skipped);
      }
    }
    assertThat(calls).isEmpty();
  }

  /** A light client may wait for the answer to its deposit, and answers are matched by order. */
  @Test
  void nothingOfALightClientIsSkipped() {
    Peer peer = connectedPeer();
    peer.setLightClient(true);
    assertThat(newProcessor().parseCommand(Command.FLASCHENPOST_PUT, head(320 * 1024 + 1), peer))
        .isZero();
    assertThat(peer.isConnected()).isFalse();
  }

  /** Whatever the pieces it arrives in, the command behind a skipped frame is read. */
  @Test
  void theStreamContinuesBehindASkippedFrame() throws Exception {
    byte[] put = new byte[1 + 4 + 320 * 1024 + 1];
    ByteBuffer.wrap(put).put(Command.FLASCHENPOST_PUT).putInt(320 * 1024 + 1);
    byte[] content = new byte[1 + 8 + 4 + 64 + 64 * 1024 + 1];
    ByteBuffer.wrap(content).put(Command.UPDATE_ANSWER_CONTENT).putLong(1L).putInt(64 * 1024 + 1);
    try (SocketChannel connection = SocketChannel.open()) {
      for (byte[] frame : List.of(put, content)) {
        for (int piece : new int[] {100, 4096, frame.length - 1, frame.length, frame.length + 1}) {
          calls.clear();
          Peer peer = connectedPeer();
          peer.setSocketChannel(connection);
          ByteBuffer stream = ByteBuffer.allocate(2 * frame.length + 2);
          stream.put(frame).put(Command.PING).put(frame).put(Command.PING).flip();
          ByteBuffer read = ByteBuffer.allocate(frame.length + 1);
          while (stream.hasRemaining()) {
            byte[] next = new byte[Math.min(piece, stream.remaining())];
            stream.get(next);
            read.put(next);
            newProcessorWithUpdates().loopCommands(peer, read, true, connection);
          }
          assertThat(calls).as("pieces of %s", piece).containsExactly("peer.ping", "peer.ping");
          assertThat(read.position()).isZero();
          assertThat(peer.isConnected()).isTrue();
        }
      }
    }
  }

  /** The rest of a skipped frame is that of its connection only. */
  @Test
  void aNewConnectionStartsWithACommand() throws Exception {
    try (SocketChannel before = SocketChannel.open();
        SocketChannel now = SocketChannel.open()) {
      Peer peer = connectedPeer();
      peer.setSocketChannel(before);
      ByteBuffer read = ByteBuffer.allocate(16);
      read.put(Command.KADEMLIA_STORE).putInt(1024 * 1024);
      newProcessor().loopCommands(peer, read, true, before);
      assertThat(peer.isConnected()).isTrue();

      peer.setSocketChannel(now);
      read.clear().put(Command.PING);
      newProcessor().loopCommands(peer, read, true, now);
      assertThat(calls).containsExactly("peer.ping");
    }
  }

  @Test
  void aLengthReadFromAnEarlierConnectionLeavesTheNewOne() throws Exception {
    try (SocketChannel before = SocketChannel.open();
        SocketChannel now = SocketChannel.open()) {
      Peer peer = connectedPeer();
      peer.setSocketChannel(now);
      ByteBuffer read = ByteBuffer.allocate(16);
      read.put(Command.KADEMLIA_GET).putInt(-1);
      newProcessor().loopCommands(peer, read, true, before);
      assertThat(peer.isConnected()).isTrue();
    }
  }

  @Test
  void aLengthExactlyAtTheLimitIsWaitedFor() {
    InboundCommandProcessor processor = newProcessor();
    for (byte command : FRAMED) {
      int max = processor.maxPayload(command);
      Peer peer = connectedPeer();
      ByteBuffer buffer = head(max);
      assertThat(processor.parseCommand(command, buffer, peer)).isZero();
      assertThat(peer.isConnected()).as("command %s", command).isTrue();
      assertThat(buffer.position()).as("buffer is left for the next read").isZero();

      // the complete frame of the maximum size is dispatched
      calls.clear();
      assertThat(processor.parseCommand(command, frame(new byte[max]), peer))
          .as("command %s", command)
          .isEqualTo(1 + 4 + max);
      assertThat(calls).hasSize(1);
    }
  }

  /** The largest message each command has in the network today passes with room to spare. */
  @Test
  void theLargestLegitimateMessageOfEachCommandPasses() {
    InboundCommandProcessor processor = newProcessor();
    Map<Byte, byte[]> largest = new TreeMap<>();

    SendPeerList.Builder peers = SendPeerList.newBuilder();
    for (int i = 0; i < 200; i++) { // Settings.MAX_PEERLIST_SIZE
      peers.addPeers(
          PeerInfoProto.newBuilder()
              .setIp("2001:0db8:85a3:0000:0000:8a2e:0370:7334")
              .setPort(65535)
              .setNodeId(NodeIdProto.newBuilder().setPublicKeyBytes(bytes(65)))
              .setEncryptionPublicKey(bytes(32)));
    }
    largest.put(Command.SEND_PEERLIST, peers.build().toByteArray());

    // DHT values: channel record 1 KiB, node info a few KiB; 16 KiB is far above both
    KademliaStore store =
        KademliaStore.newBuilder()
            .setJobId(Integer.MAX_VALUE)
            .setTimestamp(Long.MAX_VALUE)
            .setPublicKey(bytes(64))
            .setContent(bytes(16 * 1024))
            .setSignature(bytes(64))
            .build();
    largest.put(Command.KADEMLIA_STORE, store.toByteArray());
    largest.put(Command.KADEMLIA_GET_ANSWER, store.toByteArray());

    // a deposit: an item of 64 KiB (OutboundMailboxStore.MAX_ITEM_BYTES), tag and 4 return hops
    largest.put(
        Command.FLASCHENPOST_PUT,
        FlaschenpostPut.newBuilder()
            .setContent(bytes(64 * 1024))
            .setOhId(bytes(20))
            .setWantResponse(true)
            .setHopCount(Integer.MAX_VALUE)
            .setSessionTag(bytes(16))
            .setReturnPath(bytes(37 + 4 * 52))
            .build()
            .toByteArray());
    largest.put(Command.FLASCHENPOST_V2, new byte[2048]);

    // requests are signed ids: well below 1 KiB
    for (byte command :
        new byte[] {
          Command.JOB_ACK,
          Command.KADEMLIA_GET,
          Command.OUTBOUND_REGISTER_OH_REQ,
          Command.OUTBOUND_FETCH_REQ,
          Command.OUTBOUND_REVOKE_OH_REQ,
          Command.OUTBOUND_ACK_FETCH_REQ,
          Command.OUTBOUND_SUBSCRIBE_REQ
        }) {
      largest.put(command, new byte[1024]);
    }

    assertThat(largest.keySet()).containsExactlyInAnyOrderElementsOf(boxed(FRAMED));
    largest.forEach(
        (command, payload) -> {
          calls.clear();
          Peer peer = connectedPeer();
          assertThat(processor.parseCommand(command, frame(payload), peer))
              .as("command %s", command)
              .isEqualTo(1 + 4 + payload.length);
          assertThat(peer.isConnected()).isTrue();
          assertThat(calls).as("command %s", command).hasSize(1);
          assertThat(payload.length).isLessThanOrEqualTo(processor.maxPayload(command));
        });
  }

  /** Frames that arrive in small pieces are parsed as before, and the stream stays aligned. */
  @Test
  void theStreamContinuesAfterFramesThatArriveInSmallPieces() {
    InboundCommandProcessor processor = newProcessor();
    ByteBuffer wire = ByteBuffer.allocate(64);
    wire.put(Command.PING);
    wire.put(Command.FLASCHENPOST_PUT).putInt(5).put(new byte[] {1, 2, 3, 4, 5});
    wire.put(Command.PING);
    wire.put(Command.KADEMLIA_GET).putInt(0);
    wire.put(Command.PONG);
    wire.flip();
    int total = wire.remaining();

    Peer peer = connectedPeer();
    ByteBuffer readBuffer = ByteBuffer.allocate(64);
    for (int i = 0; i < total; i++) {
      readBuffer.put(wire.get());
      processor.loopCommands(peer, readBuffer, true);
    }

    assertThat(peer.isConnected()).isTrue();
    assertThat(calls).containsExactly("peer.ping", "fp.put", "peer.ping", "kad.get", "peer.pong");
    assertThat(readBuffer.position()).isZero();
  }

  // --- content of updates ---------------------------------------------------------------------

  private static ByteBuffer contentHead(int length) {
    ByteBuffer buffer = ByteBuffer.allocate(8 + 4 + 64);
    buffer.putLong(1L).putInt(length).put(new byte[64]).flip();
    return buffer;
  }

  private static int answer(boolean jar, Peer peer, int length) {
    ServerContext context = new ServerContext();
    return jar
        ? new JarUpdateHandler(context).handleAnswerContent(contentHead(length), peer)
        : new ApkUpdateHandler(context).handleAnswerContent(contentHead(length), peer);
  }

  private static Peer peerWithWriteBuffer() {
    Peer peer = connectedPeer();
    peer.writeBuffer = ByteBuffer.allocate(64);
    return peer;
  }

  @Test
  void largeUpdateContentIsSkippedFromAPeerWeDidNotAsk() {
    for (boolean jar : new boolean[] {true, false}) {
      Peer peer = connectedPeer();
      int length = 10 * 1024 * 1024;
      assertThat(answer(jar, peer, length)).isEqualTo(1 + 8 + 4 + 64 + length);
      assertThat(peer.isConnected()).as("jar %s", jar).isTrue();
      assertThat(answer(jar, peer, 39 * 1024 * 1024 + 1)).isZero();
      assertThat(peer.isConnected()).as("jar %s", jar).isFalse();
    }
  }

  @Test
  void smallUpdateContentIsStillTakenFromAPeerWeDidNotAsk() {
    for (boolean jar : new boolean[] {true, false}) {
      Peer peer = connectedPeer();
      // incomplete: the head is accepted and the rest is waited for
      assertThat(answer(jar, peer, 64 * 1024)).isZero();
      assertThat(peer.isConnected()).as("jar %s", jar).isTrue();
      assertThat(answer(jar, peer, 64 * 1024 + 1)).isEqualTo(1 + 8 + 4 + 64 + 64 * 1024 + 1);
      assertThat(peer.isConnected()).as("jar %s", jar).isTrue();
    }
  }

  @Test
  void largeUpdateContentIsTakenFromAPeerWeAsked() {
    for (boolean jar : new boolean[] {true, false}) {
      Peer peer = peerWithWriteBuffer();
      byte request = jar ? Command.UPDATE_REQUEST_CONTENT : Command.ANDROID_UPDATE_REQUEST_CONTENT;
      assertThat(UpdateTransfer.requestUpdateContent(peer, request)).isTrue();

      int max = 39 * 1024 * 1024; // UpdateStatement.MAX_FILE_BYTES, below the largest pool buffer
      assertThat(answer(jar, peer, 10 * 1024 * 1024)).isZero(); // incomplete, no disconnect
      assertThat(peer.isConnected()).as("jar %s", jar).isTrue();
      assertThat(answer(jar, peer, max)).isZero();
      assertThat(peer.isConnected()).as("jar %s at the maximum", jar).isTrue();
      assertThat(answer(jar, peer, max + 1)).isZero();
      assertThat(peer.isConnected()).as("jar %s above the maximum", jar).isFalse();
    }
  }

  @Test
  void aNegativeContentLengthEndsTheConnectionAskedOrNot() {
    for (boolean jar : new boolean[] {true, false}) {
      for (boolean asked : new boolean[] {true, false}) {
        Peer peer = peerWithWriteBuffer();
        byte request =
            jar ? Command.UPDATE_REQUEST_CONTENT : Command.ANDROID_UPDATE_REQUEST_CONTENT;
        if (asked) {
          assertThat(UpdateTransfer.requestUpdateContent(peer, request)).isTrue();
        }
        assertThat(answer(jar, peer, -1)).isZero();
        assertThat(peer.isConnected()).as("jar %s, asked %s", jar, asked).isFalse();
      }
    }
  }

  @Test
  void aRequestForTheJarDoesNotOpenTheApk() {
    Peer peer = peerWithWriteBuffer();
    assertThat(UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT)).isTrue();
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isTrue();
    assertThat(peer.isAwaitingUpdateContent(Command.ANDROID_UPDATE_ANSWER_CONTENT)).isFalse();
  }

  /** A sender that reconnects may still answer on the new connection. */
  @Test
  void theAnswerIsStillTakenAfterAReconnect() {
    for (boolean jar : new boolean[] {true, false}) {
      Peer peer = peerWithWriteBuffer();
      byte request = jar ? Command.UPDATE_REQUEST_CONTENT : Command.ANDROID_UPDATE_REQUEST_CONTENT;
      assertThat(UpdateTransfer.requestUpdateContent(peer, request)).isTrue();

      peer.disconnect("connection lost");
      peer.setConnected(true);
      peer.writeBuffer = ByteBuffer.allocate(64);

      assertThat(answer(jar, peer, 10 * 1024 * 1024)).isZero(); // incomplete, no disconnect
      assertThat(peer.isConnected()).as("jar %s", jar).isTrue();
    }
  }

  @Test
  void theRequestEndsWithTheContent() {
    Peer peer = peerWithWriteBuffer();
    assertThat(UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT)).isTrue();

    // the whole content arrives (an empty one, dated too far ahead to be taken)
    ByteBuffer buffer = ByteBuffer.allocate(8 + 4 + 64);
    buffer.putLong(Long.MAX_VALUE / 2).putInt(0).put(new byte[64]).flip();
    new JarUpdateHandler(new ServerContext()).handleAnswerContent(buffer, peer);
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isFalse();
  }

  @Test
  void theWaitForUpdateContentLastsTwoHours() {
    Peer peer = peerWithWriteBuffer();
    assertThat(UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT)).isTrue();

    long left = peer.updateContentWaitLeftNanos(Command.UPDATE_ANSWER_CONTENT);
    assertThat(left)
        .isLessThanOrEqualTo(java.util.concurrent.TimeUnit.HOURS.toNanos(2))
        .isGreaterThan(java.util.concurrent.TimeUnit.HOURS.toNanos(2) - 60_000_000_000L);
  }

  @Test
  void theWaitIsOverWhenItsTimeIsUp() {
    Peer peer = peerWithWriteBuffer();
    assertThat(
            peer.enqueueUpdateContentRequest(
                Command.UPDATE_REQUEST_CONTENT, Command.UPDATE_ANSWER_CONTENT, -1L))
        .isTrue();
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isFalse();
    assertThat(answer(true, peer, 10 * 1024 * 1024))
        .as("a late answer is an unrequested one")
        .isGreaterThan(10 * 1024 * 1024);
  }

  @Test
  void aPeerThatIsGoneGetsNeitherTheRequestNorAWait() {
    Peer peer = connectedPeer();
    peer.writeBuffer = null; // what disconnect() leaves behind
    assertThat(UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT)).isFalse();
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isFalse();
  }

  /** A wait whose end lies behind the overflow of the nano clock still counts as open. */
  @Test
  void aWaitThatEndsBehindTheOverflowOfTheClockIsOpen() {
    Peer peer = peerWithWriteBuffer();
    peer.enqueueUpdateContentRequest(
        Command.UPDATE_REQUEST_CONTENT, Command.UPDATE_ANSWER_CONTENT, Long.MAX_VALUE);
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isTrue();
  }

  @Test
  void aRequestThatDoesNotFitIntoTheBufferLeavesNoWait() {
    Peer peer = connectedPeer();
    peer.writeBuffer = ByteBuffer.allocate(0);

    assertThat(UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT)).isFalse();

    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isFalse();
  }

  /**
   * A node can ask twice on one connection (the download slot is free again before a slow transfer
   * has ended), and an older node answers both. The second answer must be taken as well.
   */
  @Test
  void twoRequestsOnOneConnectionAcceptTwoAnswers() {
    Peer peer = peerWithWriteBuffer();
    UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT);
    UpdateTransfer.requestUpdateContent(peer, Command.UPDATE_REQUEST_CONTENT);

    peer.stopAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT);
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isTrue();
    peer.stopAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT);
    assertThat(peer.isAwaitingUpdateContent(Command.UPDATE_ANSWER_CONTENT)).isFalse();
  }

  private static ByteString bytes(int length) {
    return ByteString.copyFrom(new byte[length]);
  }

  private static List<Byte> boxed(byte[] values) {
    List<Byte> list = new ArrayList<>();
    for (byte value : values) {
      list.add(value);
    }
    return list;
  }
}
