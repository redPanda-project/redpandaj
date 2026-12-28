package im.redpanda.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import im.redpanda.core.Command;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.identity.NodeId;
import im.redpanda.testutil.ReferenceCrypto;
import im.redpanda.testutil.TestNodeProcess;
import im.redpanda.transport.GcmFramedStreams;
import im.redpanda.transport.PeerInHandshake;
import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Arrays;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * MS03 acceptance: real TCP handshakes against a running node.
 *
 * <ul>
 *   <li>v23 light client: 64-byte key exchange, ephemeral X25519, HKDF, framed AES-256-GCM —
 *       ping/pong roundtrip works and a flipped bit in a frame kills the connection.
 *   <li>v22 legacy light client (pre-MS03 mobile app): rejected since the sdd02 phase-1 shutdown
 *       (MS03 Decision 10) — clean disconnect, no server exception, reject counter increments.
 * </ul>
 */
@Tag("pr")
public class HandshakeVersionsE2EIT {

  private static final String MAGIC = "k3gV";
  private static final SecureRandom RANDOM = new SecureRandom();

  static {
    java.security.Security.addProvider(new org.bouncycastle.jce.provider.BouncyCastleProvider());
  }

  @TempDir public File temporaryFolder;

  @Test
  void v23LightClientHandshakeWithFramedGcmAndTamperDetection() throws Exception {
    Path nodeDir = newFolder(temporaryFolder, "nodeV23").toPath();
    int port = nextFreePort();

    try (TestNodeProcess node = TestNodeProcess.start(nodeDir, port, "", 0)) {
      assertTrue(node.awaitReady(Duration.ofSeconds(30)), "node failed to start");

      // 1. happy path: handshake + encrypted ping/pong
      try (V23Client client = V23Client.connect(port)) {
        // the node sends its initial ping right after activating the encryption
        byte firstCommand = client.readEncryptedCommand();
        assertEquals(Command.PING, firstCommand);

        // like the mobile client our first encrypted command is an initial ping — the node
        // consumes it to complete the handshake (promotion to a full Peer)
        client.sendEncrypted(new byte[] {Command.PING});
        LightClientBase.pause();

        // a second ping is answered by the command processor with a pong — proves both
        // directions and frame counters work
        client.sendEncrypted(new byte[] {Command.PING});
        assertEquals(Command.PONG, client.readEncryptedCommand());
      }

      // 2. tampered frame: the node must drop the connection (no silent corruption)
      try (V23Client client = V23Client.connect(port)) {
        assertEquals(Command.PING, client.readEncryptedCommand());
        client.sendEncrypted(new byte[] {Command.PING});
        LightClientBase.pause();

        client.sendTamperedFrame(new byte[] {Command.PING});
        assertTrue(client.awaitDisconnect(10_000), "node must disconnect after a tampered frame");
      }

      node.stop(Duration.ofSeconds(10));
    }
  }

  /**
   * REDPANDAJ-2DS regression: if the peer's ACTIVATE_ENCRYPTION and its first GCM frame (counter 0)
   * arrive coalesced in a single read() on the node's side, the node must not silently drop the
   * frame. Before the fix, {@code handlePeerInHandshake} consumed only the ACTIVATE_ENCRYPTION
   * command from its 117-byte read buffer and discarded the rest; the connection got stuck with a
   * desynced receive counter and the next real frame failed with "unexpected GCM frame nonce
   * (expected counter 0)".
   */
  @Test
  void v23HandshakeSurvivesCoalescedActivateEncryptionAndFirstFrame() throws Exception {
    Path nodeDir = newFolder(temporaryFolder, "nodeV23Coalesced").toPath();
    int port = nextFreePort();

    try (TestNodeProcess node = TestNodeProcess.start(nodeDir, port, "", 0)) {
      assertTrue(node.awaitReady(Duration.ofSeconds(30)), "node failed to start");

      try (V23Client client = V23Client.connectWithCoalescedFirstFrame(port)) {
        // the node sends its own initial ping as soon as it activates encryption, regardless of
        // whether our first frame was coalesced into the same read() as our ACTIVATE_ENCRYPTION
        byte firstCommand = client.readEncryptedCommand();
        assertEquals(Command.PING, firstCommand);

        // prove the handshake actually completed and the frame counter is correctly synced: a
        // second, genuinely separate ping must be answered with a pong. Before the fix this hangs
        // (the node cancelled the connection after the "unexpected GCM frame nonce" exception).
        client.sendEncrypted(new byte[] {Command.PING});
        assertEquals(
            Command.PONG,
            client.readEncryptedCommand(),
            "node must complete the handshake and answer a ping even when ACTIVATE_ENCRYPTION and"
                + " the first GCM frame were coalesced into one read()");
      }

      node.stop(Duration.ofSeconds(10));
    }
  }

  @Test
  void v22LegacyLightClientIsRejectedAfterShutdown() throws Exception {
    Path nodeDir = newFolder(temporaryFolder, "nodeV22").toPath();
    int port = nextFreePort();

    try (TestNodeProcess node = TestNodeProcess.start(nodeDir, port, "", 0)) {
      assertTrue(node.awaitReady(Duration.ofSeconds(30)), "node failed to start");

      // startup logs a benign FileNotFoundException for the not-yet-existing localSettings —
      // only the output produced by the reject itself must be exception-free (stdout and stderr
      // are append-only, so per-stream prefixes give an exact delta)
      String stdoutBaseline = node.getStdout();
      String stderrBaseline = node.getStderr();

      try (Socket socket = new Socket("127.0.0.1", port)) {
        socket.setSoTimeout(20_000);
        byte[] kademliaId = new byte[20];
        RANDOM.nextBytes(kademliaId);
        ByteBuffer handshake = ByteBuffer.allocate(30);
        handshake.put(MAGIC.getBytes());
        handshake.put((byte) 22);
        handshake.put((byte) 160); // light client marker
        handshake.put(kademliaId);
        handshake.putInt(0);
        socket.getOutputStream().write(handshake.array());
        socket.getOutputStream().flush();

        // the node must close the connection; depending on timing it may have written its own
        // 30-byte handshake before parsing (and rejecting) ours, but never anything beyond it
        int bytesBeforeClose = 0;
        try {
          while (socket.getInputStream().read() != -1) {
            bytesBeforeClose++;
          }
        } catch (SocketTimeoutException timeout) {
          fail("node did not disconnect the v22 light client");
        } catch (IOException resetByPeer) {
          // a TCP reset is also a disconnect
        }
        assertTrue(
            bytesBeforeClose <= 30,
            "node must not proceed past its own handshake, but sent "
                + bytesBeforeClose
                + " bytes");
      }

      // the pipe reader may lag slightly behind the socket close — poll for the counter line
      String rejectLog = "";
      long deadline = System.currentTimeMillis() + 10_000;
      while (System.currentTimeMillis() < deadline) {
        rejectLog =
            node.getStdout().substring(stdoutBaseline.length())
                + node.getStderr().substring(stderrBaseline.length());
        if (rejectLog.contains("rejected legacy v22 light client handshake, total rejected: 1")) {
          break;
        }
        Thread.sleep(200);
      }
      assertTrue(
          rejectLog.contains("rejected legacy v22 light client handshake, total rejected: 1"),
          "expected the rejected-v22 counter log line, got:\n" + rejectLog);
      assertFalse(
          rejectLog.contains("Exception"),
          "the reject must not cause a server exception:\n" + rejectLog);

      node.stop(Duration.ofSeconds(10));
      assertEquals(0, node.exitCode(), "node exit code\n" + node.getCombinedOutput());
    }
  }

  private int nextFreePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      socket.setReuseAddress(true);
      return socket.getLocalPort();
    }
  }

  // ----------------------------------------------------------------------------------------
  // minimal protocol clients (mirroring what the mobile light client does)
  // ----------------------------------------------------------------------------------------

  /** Shared plumbing: blocking reads with timeout, plaintext handshake helpers. */
  private abstract static class LightClientBase implements AutoCloseable {
    final Socket socket;
    final InputStream in;
    final OutputStream out;

    LightClientBase(int port) throws IOException {
      socket = new Socket("127.0.0.1", port);
      socket.setSoTimeout(20_000);
      in = socket.getInputStream();
      out = socket.getOutputStream();
    }

    /**
     * The node's handshake handler processes one command per read event — like the mobile client we
     * briefly pause between handshake messages so they arrive in separate reads.
     */
    static void pause() {
      try {
        Thread.sleep(150);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    void sendHandshake(int version, byte[] kademliaId) throws IOException {
      ByteBuffer handshake = ByteBuffer.allocate(30);
      handshake.put(MAGIC.getBytes());
      handshake.put((byte) version);
      handshake.put((byte) 160); // light client marker
      handshake.put(kademliaId);
      handshake.putInt(0);
      out.write(handshake.array());
      out.flush();
      readFully(30); // the node's handshake
      pause();
    }

    byte[] readFully(int n) throws IOException {
      byte[] bytes = new byte[n];
      int off = 0;
      while (off < n) {
        int read = in.read(bytes, off, n - off);
        if (read == -1) {
          throw new EOFException("connection closed after " + off + "/" + n + " bytes");
        }
        off += read;
      }
      return bytes;
    }

    /** Answers REQUEST_PUBLIC_KEY commands until the expected command byte arrives. */
    byte readPlaintextCommandAnswering(byte[] ourPublicKeyExport, byte expected)
        throws IOException {
      while (true) {
        byte command = readFully(1)[0];
        if (command == Command.REQUEST_PUBLIC_KEY) {
          pause();
          ByteBuffer reply = ByteBuffer.allocate(1 + ourPublicKeyExport.length);
          reply.put(Command.SEND_PUBLIC_KEY);
          reply.put(ourPublicKeyExport);
          out.write(reply.array());
          out.flush();
          continue;
        }
        if (command == expected) {
          return command;
        }
        throw new IOException("unexpected command in handshake: " + command);
      }
    }

    boolean awaitDisconnect(long timeoutMillis) throws IOException {
      long deadline = System.currentTimeMillis() + timeoutMillis;
      socket.setSoTimeout(500);
      while (System.currentTimeMillis() < deadline) {
        try {
          if (in.read() == -1) {
            return true;
          }
        } catch (java.net.SocketTimeoutException retry) {
          // keep polling
        }
      }
      return false;
    }

    @Override
    public void close() throws IOException {
      socket.close();
    }
  }

  /** Protocol v23: Ed25519/X25519 identity, ephemeral X25519, HKDF, framed AES-256-GCM. */
  static final class V23Client extends LightClientBase {
    /** The node's 64-byte public key export, as sent in the handshake. */
    byte[] nodePublicKey;

    private GcmFramedStreams streams;
    private final ByteBuffer decrypted = ByteBuffer.allocate(64 * 1024);

    private V23Client(int port) throws IOException {
      super(port);
    }

    static V23Client connect(int port) throws IOException {
      V23Client client = new V23Client(port);
      client.handshake();
      return client;
    }

    /**
     * Like {@link #connect(int)}, but writes ACTIVATE_ENCRYPTION and the first GCM frame (counter
     * 0) in a single {@code write()} call with no pause in between, so the kernel is free to
     * coalesce them into a single {@code read()} on the node's side (REDPANDAJ-2DS repro).
     */
    static V23Client connectWithCoalescedFirstFrame(int port) throws IOException {
      V23Client client = new V23Client(port);
      client.handshakeWithCoalescedFirstFrame();
      return client;
    }

    private void handshakeWithCoalescedFirstFrame() throws IOException {
      NodeId identity = NodeId.generateWithSimpleKey();
      sendHandshake(23, identity.getKademliaId().getBytes());

      out.write(new byte[] {Command.REQUEST_PUBLIC_KEY});
      out.flush();
      readPlaintextCommandAnswering(identity.exportPublic(), Command.SEND_PUBLIC_KEY);
      byte[] nodePublicKey = readFully(NodeId.PUBLIC_KEYLEN);

      // the node sends its own ACTIVATE_ENCRYPTION as soon as it validates our public key (it
      // does not wait for ours) - read it first so we can derive the session keys and encrypt
      // our first frame *before* we ever put our ACTIVATE_ENCRYPTION on the wire.
      readPlaintextCommandAnswering(identity.exportPublic(), Command.ACTIVATE_ENCRYPTION);
      byte[] nodeEphemeral = readFully(32);

      X25519PrivateKeyParameters ephemeral = new X25519PrivateKeyParameters(RANDOM);
      byte[] shared;
      try {
        shared = ReferenceCrypto.x25519(ephemeral, new X25519PublicKeyParameters(nodeEphemeral, 0));
      } catch (InvalidKeyException e) {
        // the node under test always sends an honestly generated ephemeral key
        throw new IOException("node sent a degenerate ephemeral X25519 key", e);
      }
      byte[] ourVerify = identity.getVerifyKeyBytes();
      byte[] nodeVerify = Arrays.copyOfRange(nodePublicKey, 0, 32);
      byte[] minKey = Arrays.compareUnsigned(ourVerify, nodeVerify) <= 0 ? ourVerify : nodeVerify;
      byte[] maxKey = minKey == ourVerify ? nodeVerify : ourVerify;
      byte[] clientKey =
          ReferenceCrypto.hkdfSha256(shared, minKey, PeerInHandshake.HKDF_INFO_TCP_CLIENT, 32);
      byte[] serverKey =
          ReferenceCrypto.hkdfSha256(shared, maxKey, PeerInHandshake.HKDF_INFO_TCP_SERVER, 32);
      streams = new GcmFramedStreams(Protocol23Suites.link().aead(), clientKey, serverKey);

      // now build ACTIVATE_ENCRYPTION(+ our ephemeral key) and our first encrypted frame
      // (PING, counter 0) back to back in one buffer and write them in a single write() call.
      ByteBuffer activate = ByteBuffer.allocate(1 + 32);
      activate.put(Command.ACTIVATE_ENCRYPTION);
      activate.put(ephemeral.generatePublicKey().getEncoded());
      activate.flip();

      ByteBuffer firstFrame =
          ByteBuffer.allocate(1 + GcmFramedStreams.frameOverhead(Protocol23Suites.link().aead()));
      streams.encrypt(ByteBuffer.wrap(new byte[] {Command.PING}), firstFrame);
      firstFrame.flip();

      ByteBuffer combined = ByteBuffer.allocate(activate.remaining() + firstFrame.remaining());
      combined.put(activate).put(firstFrame);
      out.write(combined.array(), 0, combined.position());
      out.flush();
    }

    private void handshake() throws IOException {
      NodeId identity = NodeId.generateWithSimpleKey();
      sendHandshake(23, identity.getKademliaId().getBytes());

      // ask for the node's public key; answer the node's REQUEST_PUBLIC_KEY on the way
      out.write(new byte[] {Command.REQUEST_PUBLIC_KEY});
      out.flush();
      readPlaintextCommandAnswering(identity.exportPublic(), Command.SEND_PUBLIC_KEY);
      nodePublicKey = readFully(NodeId.PUBLIC_KEYLEN);

      // exchange ephemeral X25519 keys
      pause();
      X25519PrivateKeyParameters ephemeral = new X25519PrivateKeyParameters(RANDOM);
      ByteBuffer activate = ByteBuffer.allocate(1 + 32);
      activate.put(Command.ACTIVATE_ENCRYPTION);
      activate.put(ephemeral.generatePublicKey().getEncoded());
      out.write(activate.array());
      out.flush();

      readPlaintextCommandAnswering(identity.exportPublic(), Command.ACTIVATE_ENCRYPTION);
      byte[] nodeEphemeral = readFully(32);

      // key schedule (we initiated the connection -> client role)
      byte[] shared;
      try {
        shared = ReferenceCrypto.x25519(ephemeral, new X25519PublicKeyParameters(nodeEphemeral, 0));
      } catch (InvalidKeyException e) {
        // the node under test always sends an honestly generated ephemeral key
        throw new IOException("node sent a degenerate ephemeral X25519 key", e);
      }
      byte[] ourVerify = identity.getVerifyKeyBytes();
      byte[] nodeVerify = Arrays.copyOfRange(nodePublicKey, 0, 32);
      byte[] minKey = Arrays.compareUnsigned(ourVerify, nodeVerify) <= 0 ? ourVerify : nodeVerify;
      byte[] maxKey = minKey == ourVerify ? nodeVerify : ourVerify;
      byte[] clientKey =
          ReferenceCrypto.hkdfSha256(shared, minKey, PeerInHandshake.HKDF_INFO_TCP_CLIENT, 32);
      byte[] serverKey =
          ReferenceCrypto.hkdfSha256(shared, maxKey, PeerInHandshake.HKDF_INFO_TCP_SERVER, 32);
      streams = new GcmFramedStreams(Protocol23Suites.link().aead(), clientKey, serverKey);
    }

    byte readEncryptedCommand() throws Exception {
      return readEncrypted(1)[0];
    }

    byte[] readEncrypted(int n) throws Exception {
      while (decrypted.position() < n) {
        byte[] chunk = new byte[4096];
        int read = in.read(chunk);
        if (read == -1) {
          throw new EOFException("connection closed");
        }
        streams.decrypt(ByteBuffer.wrap(chunk, 0, read), decrypted);
      }
      byte[] bytes = new byte[n];
      decrypted.flip();
      decrypted.get(bytes);
      decrypted.compact();
      return bytes;
    }

    void sendEncrypted(byte[] plaintext) throws IOException {
      ByteBuffer frame =
          ByteBuffer.allocate(
              plaintext.length + GcmFramedStreams.frameOverhead(Protocol23Suites.link().aead()));
      streams.encrypt(ByteBuffer.wrap(plaintext), frame);
      out.write(frame.array(), 0, frame.position());
      out.flush();
    }

    void sendTamperedFrame(byte[] plaintext) throws IOException {
      ByteBuffer frame =
          ByteBuffer.allocate(
              plaintext.length + GcmFramedStreams.frameOverhead(Protocol23Suites.link().aead()));
      streams.encrypt(ByteBuffer.wrap(plaintext), frame);
      byte[] bytes = Arrays.copyOf(frame.array(), frame.position());
      bytes[bytes.length - 1] ^= 0x01; // flip one bit in the GCM tag
      out.write(bytes);
      out.flush();
    }
  }

  private static File newFolder(File root, String... subDirs) throws IOException {
    String subFolder = String.join("/", subDirs);
    File result = new File(root, subFolder);
    if (!result.mkdirs()) {
      throw new IOException("Couldn't create folders " + root);
    }
    return result;
  }
}
