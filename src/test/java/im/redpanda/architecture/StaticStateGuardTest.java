package im.redpanda.architecture;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.App;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * State of a node belongs into {@code ServerContext}: a process can hold several nodes, and what is
 * {@code static} is shared by all of them. This test lists every static field of the product which
 * can change, and every such field of an enum constant, each with the reason why that is right.
 *
 * <p>It cannot see state the process keeps elsewhere, as an uncaught-exception handler, system
 * properties or fixed file names.
 */
class StaticStateGuardTest {

  private static final Set<Class<?>> IMMUTABLE =
      Set.of(
          Boolean.class,
          Byte.class,
          Character.class,
          Short.class,
          Integer.class,
          Long.class,
          Float.class,
          Double.class,
          String.class,
          Class.class,
          Pattern.class,
          Duration.class,
          java.math.BigInteger.class,
          java.nio.charset.Charset.class,
          java.net.InetAddress.class,
          java.util.HexFormat.class,
          im.redpanda.crypto.AlgId.class,
          im.redpanda.crypto.SuiteId.class,
          im.redpanda.crypto.suite.BundleFetchLimits.class,
          im.redpanda.crypto.suite.BundleLimits.class,
          im.redpanda.crypto.suite.DhtRecordLimits.class,
          im.redpanda.crypto.suite.HandshakeLimits.class,
          im.redpanda.crypto.suite.PolicyLimits.class,
          // loggers are shared on purpose
          org.apache.logging.log4j.Logger.class,
          org.slf4j.Logger.class,
          java.util.logging.Logger.class);

  /** Class and field, and why all nodes of a process may share it. */
  private static final Map<String, String> SHARED = shared();

  private static Map<String, String> shared() {
    Map<String, String> shared = new LinkedHashMap<>();
    // constants whose type could change, and which nothing writes to
    share(
        shared,
        "constant bytes of a protocol or format, never written to",
        "im.redpanda.crypto.provider.bc.BcMlKem1024X25519#LABEL",
        "im.redpanda.transport.BundleExchangeV24#NONE",
        "im.redpanda.crypto.identity.BundleVerifier#SIGNATURE_CONTEXT",
        "im.redpanda.dht.ChannelDht#DOMAIN_TAG",
        "im.redpanda.dht.DhtRecordV24#LOCATION_PREFIX",
        "im.redpanda.dht.DhtRecordV24#SIGNATURE_CONTEXT",
        "im.redpanda.dht.DhtRecordV24#SIGNER_PREFIX",
        "im.redpanda.crypto.identity.DirectIdentity#SIGNER_ID_PREFIX",
        "im.redpanda.transport.v24.EarlyFramesV24#EMPTY",
        "im.redpanda.routing.FlaschenpostV2#HKDF_INFO",
        "im.redpanda.routing.GarlicMessage#HKDF_INFO",
        "im.redpanda.transport.v24.HandshakeV24#CLIENT_CONTEXT",
        "im.redpanda.transport.v24.HandshakeV24#EMPTY",
        "im.redpanda.transport.v24.HandshakeV24#SERVER_CONTEXT",
        "im.redpanda.crypto.identity.IdentityAnchor#FINGERPRINT_PREFIX",
        "im.redpanda.transport.LinkKeySchedule#INFO_TCP_CLIENT",
        "im.redpanda.transport.LinkKeySchedule#INFO_TCP_SERVER",
        "im.redpanda.identity.NodeId#NO_LABEL",
        "im.redpanda.mailbox.OhDht#DOMAIN_TAG",
        "im.redpanda.mailbox.OhId#DERIVATION_PREFIX",
        "im.redpanda.routing.OnionPacketV24#HKDF_LABEL",
        "im.redpanda.mailbox.OutboundService#EMPTY_SESSION_TAG",
        "im.redpanda.crypto.identity.OwnIdentity#SIGNATURE_CONTEXT",
        "im.redpanda.mailbox.OwnerProof#KEY_TAG",
        "im.redpanda.mailbox.OwnerProof#SIGNATURE_TAG",
        "im.redpanda.transport.PeerInHandshake#HKDF_INFO_TCP_CLIENT",
        "im.redpanda.transport.PeerInHandshake#HKDF_INFO_TCP_SERVER",
        "im.redpanda.core.PolicyFile#NO_POLICY",
        "im.redpanda.transport.ServicePeerV24#NO_BODY",
        "im.redpanda.crypto.suite.SignatureSet#PREFIX",
        "im.redpanda.identity.crypt.Sha256Hash#ZERO_HASH");
    share(
        shared,
        "known answers of the start-up self test, never written to",
        "im.redpanda.CryptoSelfTest#ED25519_FORGED_SIGNATURE",
        "im.redpanda.CryptoSelfTest#ED25519_MESSAGE",
        "im.redpanda.CryptoSelfTest#ED25519_PUBLIC",
        "im.redpanda.CryptoSelfTest#ED25519_SECRET",
        "im.redpanda.CryptoSelfTest#ED25519_SIGNATURE",
        "im.redpanda.CryptoSelfTest#GCM_AAD",
        "im.redpanda.CryptoSelfTest#GCM_CIPHERTEXT_AND_FORGED_TAG",
        "im.redpanda.CryptoSelfTest#GCM_CIPHERTEXT_AND_TAG",
        "im.redpanda.CryptoSelfTest#GCM_KEY",
        "im.redpanda.CryptoSelfTest#GCM_NONCE",
        "im.redpanda.CryptoSelfTest#GCM_PLAINTEXT",
        "im.redpanda.CryptoSelfTest#HKDF_IKM",
        "im.redpanda.CryptoSelfTest#HKDF_INFO",
        "im.redpanda.CryptoSelfTest#HKDF_OKM",
        "im.redpanda.CryptoSelfTest#HKDF_PRK",
        "im.redpanda.CryptoSelfTest#HKDF_SALT",
        "im.redpanda.CryptoSelfTest#SHA256_DIGEST",
        "im.redpanda.CryptoSelfTest#SHA256_INPUT",
        "im.redpanda.CryptoSelfTest#X25519_ALICE_PRIVATE",
        "im.redpanda.CryptoSelfTest#X25519_ALICE_PUBLIC",
        "im.redpanda.CryptoSelfTest#X25519_BOB_PUBLIC",
        "im.redpanda.CryptoSelfTest#X25519_SHARED");
    share(
        shared,
        "tables filled once and only read",
        "im.redpanda.identity.crypt.Base58#ALPHABET",
        "im.redpanda.identity.crypt.Base58#INDEXES",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#AEADS",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#DIFFIE_HELLMAN",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#DIGESTS",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#KDFS",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#KEMS",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#SIGNERS",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#VERIFIERS",
        "im.redpanda.transport.v24.CommandV24#BY_TYPE",
        "im.redpanda.transport.v24.CommandV24#NOT_ON_PROTOCOL_24",
        "im.redpanda.transport.v24.CommandV24#directions",
        "im.redpanda.crypto.suite.CryptoRegistry#VALUE_SECTIONS",
        "im.redpanda.transport.InboundCommandProcessor#PASSED_ON",
        "im.redpanda.core.OwnIdentityStartup#RETRY_DELAYS_MILLIS",
        "im.redpanda.updater.PolicyLoad#REQUIRED",
        "im.redpanda.updater.PolicyTool#FLAGS",
        "im.redpanda.ops.Settings#DEFAULT_KNOWN_NODES",
        "im.redpanda.crypto.suite.StandardSuites#PROTOCOL_23_ROWS");
    share(
        shared,
        "crypto building blocks and their parameters, without state of a node",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#AES_256_GCM",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#CHACHA20_POLY1305",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#ED25519",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#HKDF_SHA_256",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#HKDF_SHA_512",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#ML_DSA_87",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#ML_KEM_1024",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#ML_KEM_1024_X25519",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#SHA_256",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#SHA_512",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#SLH_DSA_SHA2_256S",
        "im.redpanda.crypto.provider.bc.BcAlgorithmProvider#X25519",
        "im.redpanda.crypto.provider.bc.BcMlDsa87#PARAMETERS",
        "im.redpanda.crypto.provider.bc.BcMlKem1024#PARAMETERS",
        "im.redpanda.crypto.provider.bc.BcMlKem1024X25519#ML_KEM",
        "im.redpanda.crypto.provider.bc.BcSlhDsaSha2256s#PARAMETERS",
        "im.redpanda.crypto.suite.Protocol23Suites$Holder#FAILURE",
        "im.redpanda.crypto.suite.Protocol23Suites$Holder#RESOLVED");
    share(
        shared,
        "a fixed value or a function without state",
        "im.redpanda.dht.nodeinfo.NodeInfoModel#gson",
        "im.redpanda.routing.graph.NodeStoreSerializers#KADEMLIA_ID",
        "im.redpanda.routing.graph.NodeStoreSerializers#NODE",
        "im.redpanda.mailbox.OhResolveCoalescer#ATTACHED",
        "im.redpanda.mailbox.OhResolveCoalescer#REJECTED",
        "im.redpanda.mailbox.OutboundHandleStore#UNREADABLE",
        "im.redpanda.transport.OutboundHandler#DNS",
        "im.redpanda.mailbox.OutboundMailboxStore#ABANDONED",
        "im.redpanda.mailbox.OutboundMailboxStore#REMOVED",
        "im.redpanda.mailbox.OutboundStore#HANDLE_RECORD_SERIALIZER",
        "im.redpanda.updater.PolicyLoad$Timing#STANDARD",
        "im.redpanda.transport.SeedPins#NONE",
        "im.redpanda.ops.SourceRateLimiter#FULLEST_FIRST",
        "im.redpanda.updater.UpdateTransfer#SAME_THREAD_TASK_POOL");
    // state which all nodes of a process share on purpose
    share(
        shared,
        "settings of the process, read at start; only tests change them later",
        "im.redpanda.ops.Settings#MAX_CONNECTIONS",
        "im.redpanda.ops.Settings#MAX_INBOUND_CONNECTIONS",
        "im.redpanda.ops.Settings#MAX_INBOUND_CONNECTIONS_V24",
        "im.redpanda.ops.Settings#MAX_PEERLIST_SIZE",
        "im.redpanda.ops.Settings#MIN_CONNECTIONS",
        "im.redpanda.ops.Settings#STD_PORT",
        "im.redpanda.ops.Settings#knownNodes",
        "im.redpanda.ops.Settings#peerListRequestDelay",
        "im.redpanda.ops.Settings#pingDelay",
        "im.redpanda.ops.Settings#pingTimeout");
    share(
        shared,
        "about the one jar and apk of the process: where they are and whether to update",
        "im.redpanda.ops.Settings#loadUpdates",
        "im.redpanda.ops.Settings#seedNode",
        "im.redpanda.updater.Updater#cachedPublicUpdaterKey",
        "im.redpanda.updater.Updater#decoded");
    share(
        shared,
        "one download, upload and installation at a time, as there is one jar and one apk",
        "im.redpanda.updater.UpdateTransfer#updateDownloadLock",
        "im.redpanda.updater.UpdateTransfer#updateInstallLock",
        "im.redpanda.updater.UpdateTransfer#updateUploadLock",
        "im.redpanda.updater.UpdateTransfer#updateTaskPool",
        "im.redpanda.updater.UpdateTransfer#restartAction",
        "im.redpanda.updater.UpdateTransfer#restartDelayMillis",
        "im.redpanda.updater.UpdateTransfer#downloadHoldMillis",
        "im.redpanda.updater.UpdateTransfer#uploadHoldMillis");
    share(
        shared,
        "the process ends as a whole, so its shutdown is one for all nodes",
        "im.redpanda.App#shutdownHaltMillis",
        "im.redpanda.core.Server#SHUTDOWN_LOCK",
        "im.redpanda.core.Server#onShutdownBegin",
        "im.redpanda.core.Server#persistThreadStarter",
        "im.redpanda.core.Server#shutdownBudgetMillis",
        "im.redpanda.core.Server#shutdownState",
        "im.redpanda.core.Server#shuttingDown",
        "im.redpanda.ops.ProcessRestart#reserve");
    share(
        shared,
        "logging and error reports of the process, with one limit for all of it",
        "im.redpanda.ops.Log#LEVEL",
        "im.redpanda.ops.Log#rating",
        "im.redpanda.ops.Log#sentryAllowed",
        "im.redpanda.transport.Peer#lastLimitWarning",
        "im.redpanda.transport.ConnectionReaderThread#REJECTED_LEGACY_V22_ATTEMPTS");
    share(
        shared,
        "threads and buffers of the process; the buffer limits count each node",
        "im.redpanda.transport.ByteBufferPool#pool",
        "im.redpanda.transport.ByteBufferPool#byteBufferToStacktrace",
        "im.redpanda.transport.ByteBufferPool#traceReturns",
        "im.redpanda.transport.ConnectionReaderThread#threadPool",
        "im.redpanda.ops.JobScheduler#jobScheduler");
    share(
        shared,
        "a lock around writing files; the file names differ per node",
        "im.redpanda.routing.graph.NodeGraphFile#WRITE_LOCK",
        "im.redpanda.transport.Saver#SAVE_LOCK");
    share(
        shared,
        "the machine's own random source and addresses",
        "im.redpanda.crypto.provider.bc.BcSecureRandom#INSTANCE",
        "im.redpanda.identity.crypt.SecureRandoms#RANDOM",
        "im.redpanda.identity.crypt.Utils#ownHostAddresses");
    share(
        shared,
        "hook of a test, unused in operation",
        "im.redpanda.routing.graph.NodeStore#betweenFlushStepsForTest",
        "im.redpanda.updater.UpdateExchangeV24#writeHookForTests",
        "im.redpanda.updater.UpdateTransfer#installThreadHookForTests");
    return shared;
  }

  private static void share(Map<String, String> shared, String reason, String... fields) {
    for (String field : fields) {
      assertThat(shared.put(field, reason)).as("listed twice: %s", field).isNull();
    }
  }

  @Test
  void noStateOfANodeIsStatic() throws IOException, URISyntaxException, ClassNotFoundException {
    Path classes = Path.of(App.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    Set<String> found = new TreeSet<>();
    List<String> names = classNames(classes);
    assertThat(names.stream().filter(name -> !hasSource(name, SOURCES) && !isGenerated(name)))
        .as("classes with neither a source file of their own nor a generated one")
        .isEmpty();
    int checked = 0;
    for (String name : names) {
      if (hasSource(name, SOURCES)) {
        found.addAll(mutableState(Class.forName(name, false, App.class.getClassLoader())));
        checked++;
      }
    }
    assertThat(checked).isGreaterThan(100);

    assertThat(found.stream().filter(field -> !SHARED.containsKey(field)))
        .as(
            "State which can change and is shared by all nodes of a process: put it into"
                + " ServerContext, or add it to the list with the reason why all nodes of a"
                + " process share it")
        .isEmpty();
    assertThat(SHARED.keySet().stream().filter(field -> !found.contains(field)))
        .as("entries of the list which are no longer needed")
        .isEmpty();
  }

  @Test
  void theGuardSeesWhatItIsFor() {
    assertThat(mutableState(Fixture.class))
        .containsExactlyInAnyOrder(
            Fixture.class.getName() + "#counter",
            Fixture.class.getName() + "#map",
            Fixture.class.getName() + "#array");
    assertThat(mutableState(EnumFixture.class))
        .containsExactly(EnumFixture.class.getName() + "#count");
  }

  private static final class Fixture {
    static int counter;
    static final java.util.HashMap<String, String> map = new java.util.HashMap<>();
    static final byte[] array = new byte[1];
    static final String CONSTANT = "c";
    static final EnumFixture CHOICE = EnumFixture.ONE;
    int ofAnInstance;
  }

  private enum EnumFixture {
    ONE;

    private final String name2 = "one";
    private final AtomicLong count = new AtomicLong();
  }

  private static final String SOURCES = "src/main/java";

  /** Where Maven and {@code tool/t} put the code generated from the {@code .proto} files. */
  private static final List<String> GENERATED =
      List.of("target/generated-sources/protobuf/java", ".t/gen");

  private static List<String> classNames(Path classes) throws IOException {
    try (Stream<Path> files = Files.walk(classes)) {
      return files
          .map(file -> classes.relativize(file).toString())
          .filter(file -> file.endsWith(".class"))
          .map(file -> file.substring(0, file.length() - ".class".length()).replace('/', '.'))
          .toList();
    }
  }

  private static boolean hasSource(String name, String directory) {
    return Files.exists(
        Path.of(directory, name.replaceAll("\\$.*", "").replace('.', '/') + ".java"));
  }

  private static boolean isGenerated(String name) {
    return GENERATED.stream().anyMatch(directory -> hasSource(name, directory));
  }

  private static Set<String> mutableState(Class<?> type) {
    Set<String> found = new TreeSet<>();
    boolean constant =
        type.isEnum() || type.getSuperclass() != null && type.getSuperclass().isEnum();
    for (Field field : type.getDeclaredFields()) {
      int modifiers = field.getModifiers();
      if (field.isSynthetic()
          || field.isEnumConstant()
          || !Modifier.isStatic(modifiers) && !constant) {
        continue;
      }
      if (!Modifier.isFinal(modifiers) || !isImmutable(field.getType())) {
        found.add(type.getName() + "#" + field.getName());
      }
    }
    return found;
  }

  private static boolean isImmutable(Class<?> type) {
    // the fields of an enum are looked at with the enum itself
    return type.isPrimitive() || type.isEnum() || IMMUTABLE.contains(type);
  }
}
