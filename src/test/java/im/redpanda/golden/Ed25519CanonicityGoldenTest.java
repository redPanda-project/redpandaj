package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.ServerContext;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.OutboundAuth;
import im.redpanda.transport.InboundCommandProcessor;
import im.redpanda.updater.Updater;
import im.redpanda.updater.UpdaterTestSupport;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

/**
 * Today's answer of every Ed25519 check of the node to the signatures RFC 8032 calls non-canonical
 * or that only verify because of a small-order public key — at the callers, not at the library:
 * {@code NodeId.verify}, {@code KadContent.verify} (DHT records), {@code OutboundAuth.verify}
 * (mailbox requests) and the jar update handler. Each answer is pinned in {@code
 * ed25519-canonicity.golden} as {@code accepted}, {@code rejected} or {@code
 * import-rejected:<exception>} (the public key does not even become a {@code NodeId}).
 *
 * <p>The cases ({@link Reference} builds every signature by hand, see its Ed25519 section):
 *
 * <ul>
 *   <li>{@code s-plus-l}: an honest signature with {@code L} added to {@code S} — the same point
 *       equation, {@code S} not reduced ({@code S >= L});
 *   <li>{@code r-identity} / {@code r-identity-non-canonical}: {@code R} is the neutral element
 *       ({@code r = 0}, {@code S = k * a}), encoded canonically ({@code y = 1}) and as {@code y = p
 *       + 1} — a valid signature in the first encoding, a non-canonical {@code R} in the second;
 *   <li>{@code a-identity}, {@code a-order-2}, {@code a-order-8}: small-order public keys, for
 *       which {@code R = [r]B, S = r} verifies whenever {@code [k]A} is neutral — for any message
 *       when {@code A} is neutral, else for a {@code k} divisible by the order (the nonce seed is
 *       searched until it is) — a forgery without any private key;
 *   <li>{@code a-identity-non-canonical} ({@code y = p + 1}) and {@code a-y-p} ({@code y = p}, i.e.
 *       the order-4 point with {@code y = 0}): non-canonical public key encodings, forged the same
 *       way.
 * </ul>
 *
 * A control per caller shows the honest signature is accepted.
 *
 * <p>Today (main {@code 0bcb045}, BouncyCastle 1.85) every caller rejects {@code S >= L} and the
 * non-canonical {@code R}; every small-order or non-canonical public key is refused before any
 * signature is looked at ({@code NodeId.importPublic} throws, {@code KadContent.verify} and {@code
 * OutboundAuth.verify} say no); the canonical neutral {@code R} with a correct {@code S} is
 * accepted everywhere — it needs the private key, it is just an unusual nonce. The forgeries are
 * valid by construction under the cofactorless equation {@code [S]B = R + [k]A}, so a verifier that
 * skipped the key checks would accept them.
 *
 * <p>Production API used: {@code NodeId.importPublic / verify}, {@code new KadContent(long, byte[],
 * byte[], byte[])}, {@code KadContent.verify()}, {@code new OutboundAuth()}, {@code
 * OutboundAuth.verify(byte[], byte[], byte[], long, OhId, byte[])}, {@code OhId.fromBytes}, {@code
 * new InboundCommandProcessor(ServerContext).parseCommand}, {@code
 * ServerContext.buildDefaultServerContext / setPort / getNodeStore().close()}, {@code
 * LocalSettings.settingsFile / tmpSettingsFile}, {@code Updater.MIN_UPDATE_TIMESTAMP_MS}, the
 * update system properties, {@link UpdaterTestSupport}.
 */
class Ed25519CanonicityGoldenTest {

  @RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("ed25519-canonicity");

  private static final String SIGNER = "alice";
  private static final byte[] MESSAGE = Fixtures.ascii("redpanda golden canonicity message");
  private static final long DHT_TIMESTAMP = 1784118896789L;
  private static final byte[] DHT_CONTENT = Fixtures.ascii("{\"canonicity\":true}");
  private static final byte[] OH_ID = Fixtures.counting(0xE0, 20);
  private static final long UPDATE_TIMESTAMP = Updater.MIN_UPDATE_TIMESTAMP_MS + 1;
  private static final byte[] UPDATE_FILE = Fixtures.counting(0x50, 1024);
  private static final int PORT = 49824;

  private static final byte[] IDENTITY =
      Fixtures.hex("0100000000000000000000000000000000000000000000000000000000000000");
  private static final byte[] IDENTITY_NON_CANONICAL =
      Fixtures.hex("eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
  private static final byte[] ORDER_2 =
      Fixtures.hex("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
  private static final byte[] ORDER_4_Y_P =
      Fixtures.hex("edffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f");
  private static final byte[] ORDER_8 =
      Fixtures.hex("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a");

  @TempDir Path directory;

  /** One case: the public key the checker is given and how to sign a message for it. */
  private record Case(byte[] publicKey, Function<byte[], byte[]> signer) {}

  private static Map<String, Case> cases() {
    byte[] alice = Fixtures.verifyKey(SIGNER);
    BigInteger a = Reference.ed25519Scalar(Fixtures.seed(SIGNER));
    Map<String, Case> cases = new LinkedHashMap<>();
    cases.put("control", new Case(alice, m -> Reference.ed25519Sign(Fixtures.seed(SIGNER), m)));
    cases.put(
        "s-plus-l",
        new Case(
            alice, m -> Reference.ed25519AddLToS(Reference.ed25519Sign(Fixtures.seed(SIGNER), m))));
    cases.put(
        "r-identity",
        new Case(alice, m -> Reference.ed25519SignWithR(IDENTITY, BigInteger.ZERO, alice, a, m)));
    cases.put(
        "r-identity-non-canonical",
        new Case(
            alice,
            m -> Reference.ed25519SignWithR(IDENTITY_NON_CANONICAL, BigInteger.ZERO, alice, a, m)));
    cases.put("a-identity", new Case(IDENTITY, m -> forge(IDENTITY, 1, m)));
    cases.put("a-order-2", new Case(ORDER_2, m -> forge(ORDER_2, 2, m)));
    cases.put("a-order-8", new Case(ORDER_8, m -> forge(ORDER_8, 8, m)));
    cases.put(
        "a-identity-non-canonical",
        new Case(IDENTITY_NON_CANONICAL, m -> forge(IDENTITY_NON_CANONICAL, 1, m)));
    cases.put("a-y-p", new Case(ORDER_4_Y_P, m -> forge(ORDER_4_Y_P, 4, m)));
    return cases;
  }

  /**
   * {@code R = [r]B, S = r} for the small-order key {@code publicKey}: valid for {@code message}
   * when {@code k = H(R || A || M) mod L} is a multiple of the key's order. The nonce seed is
   * counted up until it is.
   */
  private static byte[] forge(byte[] publicKey, int order, byte[] message) {
    for (int attempt = 0; attempt < 1000; attempt++) {
      byte[] nonceSeed = Reference.sha256(Fixtures.ascii("ed25519-canonicity/nonce/" + attempt));
      byte[] r = Reference.ed25519Public(nonceSeed);
      if (Reference.ed25519Challenge(r, publicKey, message)
          .mod(BigInteger.valueOf(order))
          .equals(BigInteger.ZERO)) {
        BigInteger rScalar = Reference.ed25519Scalar(nonceSeed).mod(Reference.ED25519_L);
        return Reference.concat(r, Reference.littleEndian32(rScalar));
      }
    }
    throw new AssertionError("no nonce found");
  }

  /** {@code [32 verify key][32 X25519 public]} with the case's verify key. */
  private static byte[] publicExport(byte[] verifyKey) {
    return Reference.concat(verifyKey, Fixtures.x25519Public(SIGNER));
  }

  private static String importOrOutcome(byte[] verifyKey, Function<NodeId, Boolean> check) {
    NodeId nodeId;
    try {
      nodeId = NodeId.importPublic(publicExport(verifyKey));
    } catch (RuntimeException e) {
      return "import-rejected:" + e.getClass().getSimpleName();
    }
    return check.apply(nodeId) ? "accepted" : "rejected";
  }

  @Test
  void nodeIdVerify() {
    for (Map.Entry<String, Case> entry : cases().entrySet()) {
      Case c = entry.getValue();
      byte[] signature = c.signer().apply(MESSAGE);
      String outcome = importOrOutcome(c.publicKey(), n -> n.verify(MESSAGE, signature));
      GOLDEN.text(entry.getKey() + ".node-id", outcome);
      if (entry.getKey().equals("control")) {
        assertThat(outcome).isEqualTo("accepted");
      }
    }
  }

  @Test
  void kadContentVerify() {
    byte[] signedHash =
        Reference.sha256(ByteBuffer.allocate(8).putLong(DHT_TIMESTAMP).array(), DHT_CONTENT);
    for (Map.Entry<String, Case> entry : cases().entrySet()) {
      Case c = entry.getValue();
      boolean verified =
          new KadContent(
                  DHT_TIMESTAMP,
                  publicExport(c.publicKey()),
                  DHT_CONTENT,
                  c.signer().apply(signedHash))
              .verify();
      GOLDEN.text(entry.getKey() + ".kad-content", verified ? "accepted" : "rejected");
      if (entry.getKey().equals("control")) {
        assertThat(verified).isTrue();
      }
    }
  }

  @Test
  void outboundAuthVerify() {
    byte[] layout =
        ByteBuffer.allocate(1 + 20 + 8 + 16)
            .put((byte) 154) // revoke
            .put(OH_ID)
            .putLong(DHT_TIMESTAMP)
            .put(Fixtures.counting(0x70, 16))
            .array();
    byte[] signed = Reference.concat(new byte[] {0x02}, layout);
    int nonce = 0;
    for (Map.Entry<String, Case> entry : cases().entrySet()) {
      Case c = entry.getValue();
      OutboundAuth.AuthResult result =
          new OutboundAuth()
              .verify(
                  c.publicKey(),
                  layout,
                  c.signer().apply(signed),
                  System.currentTimeMillis(),
                  OhId.fromBytes(OH_ID),
                  Fixtures.counting(nonce++ * 16, 16));
      GOLDEN.text(entry.getKey() + ".outbound-auth", result.name());
      if (entry.getKey().equals("control")) {
        assertThat(result).isEqualTo(OutboundAuth.AuthResult.OK);
      }
    }
  }

  /** The jar update handler with the case's key as the trusted updater key. */
  @Test
  void updateHandler() throws Exception {
    byte[] signed =
        ByteBuffer.allocate(8 + UPDATE_FILE.length)
            .putLong(UPDATE_TIMESTAMP)
            .put(UPDATE_FILE)
            .array();
    for (Map.Entry<String, Case> entry : cases().entrySet()) {
      Case c = entry.getValue();
      byte[] signature = c.signer().apply(signed);
      NodeId updaterKey;
      try {
        updaterKey = NodeId.importPublic(publicExport(c.publicKey()));
      } catch (RuntimeException e) {
        GOLDEN.text(
            entry.getKey() + ".update-handler", "import-rejected:" + e.getClass().getSimpleName());
        continue;
      }
      String outcome =
          deliverUpdate(entry.getKey(), updaterKey, signature) ? "accepted" : "rejected";
      GOLDEN.text(entry.getKey() + ".update-handler", outcome);
      if (entry.getKey().equals("control")) {
        assertThat(outcome).isEqualTo("accepted");
      }
    }
  }

  /** One fresh node per delivery, so that an accepted update cannot shadow the next case. */
  private boolean deliverUpdate(String name, NodeId updaterKey, byte[] signature) throws Exception {
    Path caseDirectory = Files.createDirectories(directory.resolve(name));
    Path installedJar = caseDirectory.resolve("update");
    System.setProperty("redpanda.update.install.path", installedJar.toString());
    System.setProperty("redpanda.update.apk.path", caseDirectory.resolve("a.apk").toString());
    System.setProperty("redpanda.update.jar.path", caseDirectory.resolve("r.jar").toString());
    ServerContext node = ServerContext.buildDefaultServerContext();
    node.setPort(PORT);
    try (UpdaterTestSupport.Session session = UpdaterTestSupport.trust(updaterKey)) {
      ByteBuffer content =
          ByteBuffer.allocate(8 + 4 + signature.length + UPDATE_FILE.length)
              .putLong(UPDATE_TIMESTAMP)
              .putInt(UPDATE_FILE.length)
              .put(signature)
              .put(UPDATE_FILE);
      content.flip();
      new InboundCommandProcessor(node)
          .parseCommand(Command.UPDATE_ANSWER_CONTENT, content, Fixtures.client(9902));
      boolean installed = Files.exists(installedJar);
      if (installed) {
        assertThat(session.awaitRestartTrigger(30)).isTrue();
      }
      return installed;
    } finally {
      node.getNodeStore().close();
      System.clearProperty("redpanda.update.install.path");
      System.clearProperty("redpanda.update.apk.path");
      System.clearProperty("redpanda.update.jar.path");
      LocalSettings.settingsFile(PORT).delete();
      LocalSettings.tmpSettingsFile(PORT).delete();
    }
  }
}
