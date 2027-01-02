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
        "BcMlKem1024X25519#LABEL",
        "BundleExchangeV24#NONE",
        "BundleVerifier#SIGNATURE_CONTEXT",
        "ChannelDht#DOMAIN_TAG",
        "DhtRecordV24#LOCATION_PREFIX",
        "DhtRecordV24#SIGNATURE_CONTEXT",
        "DhtRecordV24#SIGNER_PREFIX",
        "DirectIdentity#SIGNER_ID_PREFIX",
        "EarlyFramesV24#EMPTY",
        "FlaschenpostV2#HKDF_INFO",
        "GarlicMessage#HKDF_INFO",
        "HandshakeV24#CLIENT_CONTEXT",
        "HandshakeV24#EMPTY",
        "HandshakeV24#SERVER_CONTEXT",
        "IdentityAnchor#FINGERPRINT_PREFIX",
        "LinkKeySchedule#INFO_TCP_CLIENT",
        "LinkKeySchedule#INFO_TCP_SERVER",
        "NodeId#NO_LABEL",
        "OhDht#DOMAIN_TAG",
        "OhId#DERIVATION_PREFIX",
        "OnionPacketV24#HKDF_LABEL",
        "OutboundService#EMPTY_SESSION_TAG",
        "OwnIdentity#SIGNATURE_CONTEXT",
        "OwnerProof#KEY_TAG",
        "OwnerProof#SIGNATURE_TAG",
        "PeerInHandshake#HKDF_INFO_TCP_CLIENT",
        "PeerInHandshake#HKDF_INFO_TCP_SERVER",
        "PolicyFile#NO_POLICY",
        "ServicePeerV24#NO_BODY",
        "SignatureSet#PREFIX",
        "Sha256Hash#ZERO_HASH");
    share(
        shared,
        "known answers of the start-up self test, never written to",
        "CryptoSelfTest#ED25519_FORGED_SIGNATURE",
        "CryptoSelfTest#ED25519_MESSAGE",
        "CryptoSelfTest#ED25519_PUBLIC",
        "CryptoSelfTest#ED25519_SECRET",
        "CryptoSelfTest#ED25519_SIGNATURE",
        "CryptoSelfTest#GCM_AAD",
        "CryptoSelfTest#GCM_CIPHERTEXT_AND_FORGED_TAG",
        "CryptoSelfTest#GCM_CIPHERTEXT_AND_TAG",
        "CryptoSelfTest#GCM_KEY",
        "CryptoSelfTest#GCM_NONCE",
        "CryptoSelfTest#GCM_PLAINTEXT",
        "CryptoSelfTest#HKDF_IKM",
        "CryptoSelfTest#HKDF_INFO",
        "CryptoSelfTest#HKDF_OKM",
        "CryptoSelfTest#HKDF_PRK",
        "CryptoSelfTest#HKDF_SALT",
        "CryptoSelfTest#SHA256_DIGEST",
        "CryptoSelfTest#SHA256_INPUT",
        "CryptoSelfTest#X25519_ALICE_PRIVATE",
        "CryptoSelfTest#X25519_ALICE_PUBLIC",
        "CryptoSelfTest#X25519_BOB_PUBLIC",
        "CryptoSelfTest#X25519_SHARED");
    share(
        shared,
        "tables filled once and only read",
        "Base58#ALPHABET",
        "Base58#INDEXES",
        "BcAlgorithmProvider#AEADS",
        "BcAlgorithmProvider#DIFFIE_HELLMAN",
        "BcAlgorithmProvider#DIGESTS",
        "BcAlgorithmProvider#KDFS",
        "BcAlgorithmProvider#KEMS",
        "BcAlgorithmProvider#SIGNERS",
        "BcAlgorithmProvider#VERIFIERS",
        "CommandV24#BY_TYPE",
        "CommandV24#NOT_ON_PROTOCOL_24",
        "CommandV24#directions",
        "CryptoRegistry#VALUE_SECTIONS",
        "InboundCommandProcessor#PASSED_ON",
        "OwnIdentityStartup#RETRY_DELAYS_MILLIS",
        "PolicyLoad#REQUIRED",
        "PolicyTool#FLAGS",
        "Settings#DEFAULT_KNOWN_NODES",
        "StandardSuites#PROTOCOL_23_ROWS");
    share(
        shared,
        "crypto building blocks and their parameters, without state of a node",
        "BcAlgorithmProvider#AES_256_GCM",
        "BcAlgorithmProvider#CHACHA20_POLY1305",
        "BcAlgorithmProvider#ED25519",
        "BcAlgorithmProvider#HKDF_SHA_256",
        "BcAlgorithmProvider#HKDF_SHA_512",
        "BcAlgorithmProvider#ML_DSA_87",
        "BcAlgorithmProvider#ML_KEM_1024",
        "BcAlgorithmProvider#ML_KEM_1024_X25519",
        "BcAlgorithmProvider#SHA_256",
        "BcAlgorithmProvider#SHA_512",
        "BcAlgorithmProvider#SLH_DSA_SHA2_256S",
        "BcAlgorithmProvider#X25519",
        "BcMlDsa87#PARAMETERS",
        "BcMlKem1024#PARAMETERS",
        "BcMlKem1024X25519#ML_KEM",
        "BcSlhDsaSha2256s#PARAMETERS",
        "Protocol23Suites$Holder#FAILURE",
        "Protocol23Suites$Holder#RESOLVED");
    share(
        shared,
        "a fixed value or a function without state",
        "NodeInfoModel#gson",
        "NodeStoreSerializers#KADEMLIA_ID",
        "NodeStoreSerializers#NODE",
        "OhResolveCoalescer#ATTACHED",
        "OhResolveCoalescer#REJECTED",
        "OutboundHandleStore#UNREADABLE",
        "OutboundHandler#DNS",
        "OutboundMailboxStore#ABANDONED",
        "OutboundMailboxStore#REMOVED",
        "OutboundStore#HANDLE_RECORD_SERIALIZER",
        "PolicyLoad$Timing#STANDARD",
        "SeedPins#NONE",
        "SourceRateLimiter#FULLEST_FIRST",
        "UpdateTransfer#SAME_THREAD_TASK_POOL");
    // state which all nodes of a process share on purpose
    share(
        shared,
        "settings of the process, read at start; only tests change them later",
        "Settings#MAX_CONNECTIONS",
        "Settings#MAX_INBOUND_CONNECTIONS",
        "Settings#MAX_INBOUND_CONNECTIONS_V24",
        "Settings#MAX_PEERLIST_SIZE",
        "Settings#MIN_CONNECTIONS",
        "Settings#STD_PORT",
        "Settings#knownNodes",
        "Settings#peerListRequestDelay",
        "Settings#pingDelay",
        "Settings#pingTimeout");
    share(
        shared,
        "about the one jar and apk of the process: where they are and whether to update",
        "Settings#loadUpdates",
        "Settings#seedNode",
        "Updater#cachedPublicUpdaterKey",
        "Updater#decoded");
    share(
        shared,
        "one download, upload and installation at a time, as there is one jar and one apk",
        "UpdateTransfer#updateDownloadLock",
        "UpdateTransfer#updateInstallLock",
        "UpdateTransfer#updateUploadLock",
        "UpdateTransfer#updateTaskPool",
        "UpdateTransfer#restartAction",
        "UpdateTransfer#restartDelayMillis",
        "UpdateTransfer#downloadHoldMillis",
        "UpdateTransfer#uploadHoldMillis");
    share(
        shared,
        "the process ends as a whole, so its shutdown is one for all nodes",
        "App#shutdownHaltMillis",
        "Server#SHUTDOWN_LOCK",
        "Server#onShutdownBegin",
        "Server#persistThreadStarter",
        "Server#shutdownBudgetMillis",
        "Server#shutdownState",
        "Server#shuttingDown",
        "ProcessRestart#reserve");
    share(
        shared,
        "logging and error reports of the process, with one limit for all of it",
        "Log#LEVEL",
        "Log#rating",
        "Log#sentryAllowed",
        "Peer#lastLimitWarning",
        "ConnectionReaderThread#REJECTED_LEGACY_V22_ATTEMPTS");
    share(
        shared,
        "threads and buffers of the process; the buffer limits count each node",
        "ByteBufferPool#pool",
        "ByteBufferPool#byteBufferToStacktrace",
        "ByteBufferPool#traceReturns",
        "ConnectionReaderThread#threadPool",
        "JobScheduler#jobScheduler");
    share(
        shared,
        "a lock around writing files; the file names differ per node",
        "NodeGraphFile#WRITE_LOCK",
        "Saver#SAVE_LOCK");
    share(
        shared,
        "the machine's own random source and addresses",
        "BcSecureRandom#INSTANCE",
        "SecureRandoms#RANDOM",
        "Utils#ownHostAddresses");
    share(
        shared,
        "hook of a test, unused in operation",
        "NodeStore#betweenFlushStepsForTest",
        "UpdateExchangeV24#writeHookForTests",
        "UpdateTransfer#installThreadHookForTests");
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
    int checked = 0;
    for (String name : productClasses(classes)) {
      found.addAll(mutableState(Class.forName(name, false, App.class.getClassLoader())));
      checked++;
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
            "StaticStateGuardTest$Fixture#counter",
            "StaticStateGuardTest$Fixture#map",
            "StaticStateGuardTest$Fixture#array");
    assertThat(mutableState(EnumFixture.class))
        .containsExactly("StaticStateGuardTest$EnumFixture#count");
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

  /** The classes built from {@code src/main/java}; generated code has no source there. */
  private static List<String> productClasses(Path classes) throws IOException {
    try (Stream<Path> files = Files.walk(classes)) {
      return files
          .map(file -> classes.relativize(file).toString())
          .filter(file -> file.endsWith(".class"))
          .map(file -> file.substring(0, file.length() - ".class".length()))
          .filter(
              file ->
                  Files.exists(Path.of("src/main/java", file.replaceAll("\\$.*", "") + ".java")))
          .map(file -> file.replace('/', '.'))
          .toList();
    }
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
        String name = type.getName();
        found.add(name.substring(name.lastIndexOf('.') + 1) + "#" + field.getName());
      }
    }
    return found;
  }

  private static boolean isImmutable(Class<?> type) {
    // the fields of an enum are looked at with the enum itself
    return type.isPrimitive() || type.isEnum() || IMMUTABLE.contains(type);
  }
}
