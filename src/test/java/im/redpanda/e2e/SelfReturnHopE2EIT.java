package im.redpanda.e2e;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.MessageLite;
import im.redpanda.core.Command;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.KadContent;
import im.redpanda.dht.RecordLookupJob;
import im.redpanda.e2e.HandshakeVersionsE2EIT.V23Client;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundAuth;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.proto.KademliaStore;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.testutil.TestNodeProcess;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * A light client asks a running node for a channel record and names that same node as the first hop
 * of the return path: the answer arrives in the client's mailbox.
 */
@Tag("pr")
public class SelfReturnHopE2EIT {

  private static final OnionSuite SUITE = Protocol23Suites.onion();
  private static final SecureRandom RANDOM = new SecureRandom();

  @TempDir public File temporaryFolder;

  @Test
  void lookupAnswerArrivesWhenTheAnsweringNodeIsTheFirstReturnHop() throws Exception {
    Path nodeDir = Files.createDirectory(temporaryFolder.toPath().resolve("node"));
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }

    try (TestNodeProcess node = TestNodeProcess.start(nodeDir, port, "", 0)) {
      assertTrue(node.awaitReady(Duration.ofSeconds(30)), "node failed to start");

      try (V23Client client = V23Client.connect(port)) {
        assertEquals(Command.PING, client.readEncryptedCommand());
        client.sendEncrypted(new byte[] {Command.PING});
        // as in HandshakeVersionsE2EIT: let the node finish the handshake before the next command
        Thread.sleep(150);

        NodeId mailboxKey = NodeId.generateWithSimpleKey();
        OhId ohId = MailboxOwner.of(mailboxKey).ohId();
        register(client, mailboxKey, ohId);

        byte[] secret = random(32);
        long now = System.currentTimeMillis();
        KadContent record =
            ChannelDht.buildRecordContent(secret, random(ChannelDht.RECORD_SIZE_BYTES), now);
        KademliaId key = ChannelDht.rendezvousKademliaId(secret, now);

        NodeId nodeId = NodeId.importPublic(client.nodePublicKey);
        sendLayer(client, nodeId, recordStore(record));

        ReturnPath returnPath =
            new ReturnPath(
                ohId,
                random(16),
                List.of(
                    new ReturnPath.Hop(
                        nodeId.getKademliaId(), nodeId.getEncryptionPublicKeyBytes())));
        byte[] path = returnPath.serialize();
        sendLayer(
            client,
            nodeId,
            ByteBuffer.allocate(1 + 20 + path.length)
                .put(FlaschenpostV2.CMD_RECORD_LOOKUP)
                .put(key.getBytes())
                .put(path)
                .array());

        FetchResponse response = awaitMail(client, mailboxKey, ohId);
        assertEquals(1, response.getItemsCount(), "the lookup answer must arrive");
        byte[] answer = response.getItems(0).getPayload().toByteArray();
        assertEquals(RecordLookupJob.RESPONSE_FOUND, answer[0]);
        KademliaStore found =
            KademliaStore.parseFrom(java.util.Arrays.copyOfRange(answer, 1, answer.length));
        assertArrayEquals(record.getContent(), found.getContent().toByteArray());
      }

      node.stop(Duration.ofSeconds(10));
    }
  }

  private static byte[] recordStore(KadContent record) {
    byte[] store =
        KademliaStore.newBuilder()
            .setTimestamp(record.getTimestamp())
            .setPublicKey(ByteString.copyFrom(record.getPubkey()))
            .setContent(ByteString.copyFrom(record.getContent()))
            .setSignature(ByteString.copyFrom(record.getSignature()))
            .build()
            .toByteArray();
    return ByteBuffer.allocate(1 + 4 + store.length)
        .put(FlaschenpostV2.CMD_RECORD_STORE)
        .putInt(store.length)
        .put(store)
        .array();
  }

  /** Sends {@code plaintext} as a single-layer flaschenpost for the node. */
  private static void sendLayer(V23Client client, NodeId nodeId, byte[] plaintext)
      throws Exception {
    byte[] body =
        FlaschenpostV2.encryptLayer(
            SUITE, nodeId.encryptionPublicKey(), nodeId.getKademliaId(), plaintext);
    send(
        client,
        Command.FLASCHENPOST_V2,
        FlaschenpostV2.buildPacket(SUITE, RANDOM.nextInt(), nodeId.getKademliaId(), body));
  }

  private static void register(V23Client client, NodeId key, OhId ohId) throws Exception {
    long now = System.currentTimeMillis();
    long expires = now + 60_000;
    byte[] nonce = random(16);
    byte[] signed =
        ByteBuffer.allocate(2 + 20 + 8 + 8 + nonce.length)
            .put(OutboundAuth.SIGNING_VERSION_ED25519)
            .put(Command.OUTBOUND_REGISTER_OH_REQ)
            .put(ohId.toBytes())
            .putLong(expires)
            .putLong(now)
            .put(nonce)
            .array();
    send(
        client,
        Command.OUTBOUND_REGISTER_OH_REQ,
        RegisterOhRequest.newBuilder()
            .setOhId(ByteString.copyFrom(ohId.toBytes()))
            .setOhAuthPublicKey(ByteString.copyFrom(key.getVerifyKeyBytes()))
            .setRequestedExpiresAt(expires)
            .setTimestampMs(now)
            .setNonce(ByteString.copyFrom(nonce))
            .setSignature(ByteString.copyFrom(key.sign(signed)))
            .setOwnerSignature(
                ByteString.copyFrom(
                    MailboxOwner.of(key)
                        .ownerSignature(
                            NodeId.importPublic(client.nodePublicKey).getKademliaId(), expires)))
            .build());
    RegisterOhResponse response =
        RegisterOhResponse.parseFrom(receive(client, Command.OUTBOUND_REGISTER_OH_RES));
    assertEquals(Status.OK, response.getStatus());
  }

  /** Fetches until the mailbox holds an item, for at most ten seconds. */
  private static FetchResponse awaitMail(V23Client client, NodeId key, OhId ohId) throws Exception {
    long deadline = System.currentTimeMillis() + 10_000;
    while (true) {
      long now = System.currentTimeMillis();
      byte[] nonce = random(16);
      byte[] signed =
          ByteBuffer.allocate(2 + 20 + 8 + nonce.length + 4 + 8)
              .put(OutboundAuth.SIGNING_VERSION_ED25519)
              .put(Command.OUTBOUND_FETCH_REQ)
              .put(ohId.toBytes())
              .putLong(now)
              .put(nonce)
              .putInt(10)
              .putLong(0)
              .array();
      send(
          client,
          Command.OUTBOUND_FETCH_REQ,
          FetchRequest.newBuilder()
              .setOhId(ByteString.copyFrom(ohId.toBytes()))
              .setLimit(10)
              .setTimestampMs(now)
              .setNonce(ByteString.copyFrom(nonce))
              .setSignature(ByteString.copyFrom(key.sign(signed)))
              .build());
      FetchResponse response = FetchResponse.parseFrom(receive(client, Command.OUTBOUND_FETCH_RES));
      assertEquals(Status.OK, response.getStatus());
      if (response.getItemsCount() > 0 || System.currentTimeMillis() > deadline) {
        return response;
      }
      Thread.sleep(200);
    }
  }

  private static void send(V23Client client, byte command, MessageLite message) throws IOException {
    send(client, command, message.toByteArray());
  }

  private static void send(V23Client client, byte command, byte[] payload) throws IOException {
    client.sendEncrypted(
        ByteBuffer.allocate(1 + 4 + payload.length)
            .put(command)
            .putInt(payload.length)
            .put(payload)
            .array());
  }

  /** Reads up to the response {@code command}, skipping the node's pings. */
  private static byte[] receive(V23Client client, byte command) throws Exception {
    byte next = client.readEncryptedCommand();
    while (next == Command.PING) {
      next = client.readEncryptedCommand();
    }
    assertEquals(command, next);
    return client.readEncrypted(ByteBuffer.wrap(client.readEncrypted(4)).getInt());
  }

  private static byte[] random(int length) {
    byte[] bytes = new byte[length];
    RANDOM.nextBytes(bytes);
    return bytes;
  }
}
