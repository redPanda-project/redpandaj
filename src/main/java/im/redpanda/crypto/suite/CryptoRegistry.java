package im.redpanda.crypto.suite;

import static im.redpanda.crypto.suite.RegistryAlgorithms.hex;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Function;
import java.util.stream.IntStream;

/**
 * Renders the crypto registry (SPEC-crypto-agility §2.1) from {@link StandardSuites}: {@code
 * src/main/resources/crypto-registry.md} for people and {@code crypto-registry.json} for machines.
 * Both are checked in and verified by {@code CryptoRegistryTest}; the light client vendors the JSON
 * and tests its registry mirror against it.
 *
 * <p>The output is deterministic: rows in registry order, algorithms by id, {@code \n} line ends,
 * no timestamp. Lengths come from the port implementations, so the generator needs the adapters on
 * the class path.
 *
 * <p><b>How to read the format.</b> This paragraph is the normative definition; the notes of both
 * files repeat it for the reader, but they are prose and, like {@code purpose} and {@code usedFor},
 * informative only (a mirror, the light client's registry test, must not compare them). An
 * algorithm is addressed by the pair {@code (id, role)}, a suite by its {@code id}. The role of a
 * reference to an algorithm is fixed by the field that holds it: {@code keyAgreement} carries its
 * {@code role} explicitly ({@code DH}, or {@code KEM} for a LINK row over a KEM), {@code aead} is
 * role {@code AEAD}, {@code kdf} role {@code KDF}, and the {@code algorithms} of a signature scheme
 * are role {@code SIG}. Algorithm ids and suite ids are separate namespaces — {@code 0x0201} is the
 * algorithm Ed25519 and the suite O-C1. Ids are written by the registry itself ({@link
 * RegistryAlgorithms#hex(AlgId)}), never through {@code toString()}.
 *
 * <p><b>Values</b> (format version 2): the top-level {@code values} object holds the registry
 * values that are not rows (SPEC-crypto-agility §8, {@code fixedPurpose} from §8.2), in five
 * objects in a fixed order: {@code limits}, {@code lifetimes}, {@code signatureSets}, {@code
 * anchorSets}, {@code fixedPurpose}, followed by {@code rootProfiles}. Keys are lower camel case,
 * algorithm ids are {@code 0xNNNN} strings. Integers in {@code limits} are counts, bytes or bits
 * and in {@code lifetimes} seconds, as the name says; they hold the registry's {@link
 * BundleLimits}, in {@code limits} also its {@link PolicyLimits}, and the build's {@link
 * HandshakeLimits}, {@link BundleFetchLimits} and {@link DhtRecordLimits}, and in {@code lifetimes}
 * the registry's longest return path lifetime. A name that starts with {@code node} is the node's
 * default for its own stores, not a rule both sides must share. A mirror compares {@code values}
 * exactly and fails on a key it does not know; a new key inside {@code values} does not raise
 * {@link #FORMAT_VERSION} but needs a mirror sync. {@code signatureSets} and {@code anchorSets} map
 * a set name to the list of its algorithm ids (ascending). {@code rootProfiles} maps a profile name
 * to its {@code id} (written like other ids), its {@code algorithms} (ascending) and its {@code
 * use}: {@code rotation} or {@code testnet}.
 *
 * <p><b>Ids are never redefined</b> (a statement of the notes). The hand-maintained ledger {@value
 * #PUBLISHED_PATH} has one line per published row with its composition: for an algorithm role, id,
 * name and lengths; for a suite layer, id, name, key agreement (role and id), AEAD, KDF and sizes.
 * {@code PublishedRowsTest} fails if a row of the registry has no line for its (id, role) or suite
 * id, if that line differs from the row in any of these fields, or if the ledger holds a line twice
 * or two lines for one (id, role) or suite id. So a row of this registry cannot change its name or
 * composition under a published id. Whether a line was edited or deleted relative to an earlier
 * release is not checked (that needs the previous release's ledger); rows may leave the registry,
 * their lines stay. The ledger also has one line per root profile, whose id and name are each
 * unique, and one per published value of a policy limit: a limit is never below any of its lines.
 *
 * <p>Regenerate after changing {@link StandardSuites} or an adapter's lengths:
 *
 * <pre>{@code
 * mvn -q -DskipTests package
 * java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry
 * }</pre>
 *
 * <p>and append a line to {@value #PUBLISHED_PATH} for every new row, root profile or policy limit
 * value (by hand; never edit or delete a line).
 */
public final class CryptoRegistry {

  /** Paths of the generated files inside the repository, relative to the project directory. */
  public static final String MARKDOWN_PATH = "src/main/resources/crypto-registry.md";

  public static final String JSON_PATH = "src/main/resources/crypto-registry.json";

  /** The append-only ledger of published rows; maintained by hand, not generated. */
  public static final String PUBLISHED_PATH = "src/main/resources/crypto-registry-published.txt";

  /** Class path locations of the same files, for tests and runtime lookups. */
  public static final String MARKDOWN_RESOURCE = "/crypto-registry.md";

  public static final String JSON_RESOURCE = "/crypto-registry.json";

  public static final String PUBLISHED_RESOURCE = "/crypto-registry-published.txt";

  /** How to regenerate; shown in the generated files and by the drift test. */
  public static final String REGENERATE_COMMAND =
      "mvn -q -DskipTests package && java -cp target/redpanda.jar "
          + CryptoRegistry.class.getName();

  /**
   * Version of the JSON layout. Raised when a field is renamed, removed or changes meaning; adding
   * a field or a row does not raise it. Version 2 (SPEC-crypto-agility §8) adds the role {@code
   * KEM} and the {@code values} section; the spec fixes the number, so a mirror can tell a registry
   * that may hold KEM rows from one that cannot.
   */
  static final int FORMAT_VERSION = 2;

  /** The objects of the top-level {@code values} section, in file order. */
  static final List<String> VALUE_SECTIONS =
      List.of("limits", "lifetimes", "signatureSets", "anchorSets", "fixedPurpose", "rootProfiles");

  /**
   * The registry phase: 1 while the suite rows were those protocol 23 runs (MS-CA phase 1); 2 since
   * the protocol-24 suite rows L-H1, L-H2 and O-C2 are registered (MS-CA phase 2, T216), although
   * nothing uses them before protocol 24.
   */
  static final int PHASE = 2;

  /**
   * How a signature of a {@link SignatureScheme} is encoded: the signer's output as it is, no
   * {@code SignatureBlock} around it. {@code CryptoRegistryTest} checks that against the scheme.
   */
  static final String SIGNATURE_ENCODING_RAW = "raw";

  /** {@code use} of a root profile of the rotation and of a testnet profile. */
  static final String USE_ROTATION = "rotation";

  static final String USE_TESTNET = "testnet";

  private CryptoRegistry() {}

  /**
   * The notes at the top of both files. Ids, names and lists of rows in the notes are read from the
   * registry (and from {@link SuiteId} for the id layout). The prose around them is fixed text, and
   * some of it makes claims about the rows: the LINK note says that the DH LINK rows it lists are
   * the link of protocol 23 over raw X25519, that the KEM LINK rows are unused until protocol 24
   * and that the reserved L-C1 and L-C2 are not shipped. {@code CryptoRegistryTest} asserts each
   * such claim against the registry (no algorithm {@code 0x0101} in use, no suite {@code 0x0101} or
   * {@code 0x0102}, the DH LINK rows are protocol 23's link over raw X25519, every other LINK row
   * is over a KEM, the rows in use are exactly the ones {@link Protocol23Suites} answers,
   * signatures are the signer's raw output, the test-only range is contiguous), so a row that
   * falsifies a note fails that test until the note is rewritten.
   */
  static List<String> notes(SuiteRegistry registry) {
    StringJoiner dhAlgorithms = new StringJoiner(", ");
    StringJoiner kemAlgorithms = new StringJoiner(", ");
    Set<String> seen = new LinkedHashSet<>();
    for (Suite suite : registry.suites()) {
      RegistryAlgorithms.Row row = RegistryAlgorithms.keyAgreementRowOf(suite);
      if (seen.add(row.role() + " " + hex(row.id()))) {
        String entry = hex(row.id()) + " " + nameOf(registry, row.id());
        (row.role().equals(RegistryAlgorithms.ROLE_KEM) ? kemAlgorithms : dhAlgorithms).add(entry);
      }
    }
    StringJoiner e2eRows = new StringJoiner(", ");
    for (Suite suite : registry.suites()) {
      if (suite.layer() == Layer.E2E) {
        e2eRows.add(suite.name());
      }
    }
    StringJoiner protocol23Links = new StringJoiner(", ");
    StringJoiner kemLinks = new StringJoiner(", ");
    for (Suite suite : registry.suites()) {
      if (suite instanceof LinkSuite link && !suite.id().isTestOnly()) {
        (link.usesKem() ? kemLinks : protocol23Links).add(hex(suite.id()) + " " + suite.name());
      }
    }
    StringJoiner inUse = new StringJoiner(", ");
    StringJoiner unused = new StringJoiner(", ");
    for (Suite suite : registry.suites()) {
      if (!suite.id().isTestOnly()) {
        (StandardSuites.PROTOCOL_23_ROWS.contains(suite.id()) ? inUse : unused).add(suite.name());
      }
    }
    StringJoiner layers = new StringJoiner(", ");
    for (int highByte = 0; highByte <= 0xFF; highByte++) {
      String prefix = String.format("0x%02X ", highByte);
      SuiteId.of(highByte << 8).layer().ifPresent(layer -> layers.add(prefix + layer.name()));
    }
    return List.of(
        "Registry phase "
            + PHASE
            + ": the suites "
            + inUse
            + " and the signature scheme are what the node runs today under protocol 23 (MS-CA"
            + " phase 1, crypto core). The protocol-24 suites "
            + unused
            + ", the protocol-24 signature sets and the anchor sets in values (MS-CA phase 2) are"
            + " registered but unused until protocol 24; the algorithms they need are rows of the"
            + " algorithm table. Further post-quantum and drill rows arrive with their phases.",
        keyAgreementNote(dhAlgorithms, kemAlgorithms),
        "The signature scheme "
            + registry.signature().name()
            + " is one algorithm producing "
            + SIGNATURE_ENCODING_RAW
            + " signatures over the message as given (protocol 23). The composite signature"
            + " prefix \""
            + SignatureSet.ENCODING
            + "\" of SPEC-crypto-agility 2.4 is not applied to it; the signature sets and anchor"
            + " sets in values use it.",
        "The node does not run end-to-end crypto itself; "
            + e2eRows
            + " is listed because the registry is shared with the clients.",
        "Ids are unsigned 16-bit numbers written as 0xNNNN (four upper-case hex digits). The"
            + " high byte of a suite id is the layer: "
            + layers
            + ".",
        "All lengths and sizes are in bytes. Algorithm lengths are read from the port"
            + " implementations, not written down in the registry.",
        "Suite ids "
            + hex(firstTestOnlySuiteId())
            + "-"
            + hex(lastTestOnlySuiteId())
            + " are test-only; production registries reject them and they never appear in this"
            + " file.",
        "The LINK row "
            + protocol23Links
            + " is the link of protocol 23 (raw X25519) and is removed with protocol 23 at the"
            + " flag day. L-C1 (0x0101) and L-C2 (0x0102) are reserved ids in SPEC-crypto-agility"
            + " 2.3 and are not shipped; protocol 24 uses "
            + kemLinks
            + " over the KEM of the key agreement note, registered but unused until protocol 24."
            + " A registry id is never redefined.",
        "Algorithms are addressed by the pair (id, role), suites by id. Algorithm ids and suite"
            + " ids are separate namespaces"
            + sharedNumberExample(registry)
            + ".",
        "The prose fields notes, purpose and usedFor are informative; a mirror of this registry"
            + " must not compare them.",
        "Values (JSON values, format 2) hold registry values that are not rows: "
            + String.join(", ", VALUE_SECTIONS)
            + ". Keys are lower camel case, algorithm ids are 0xNNNN strings. Integers in limits"
            + " are counts, bytes or bits and in lifetimes seconds, as the name says. A name with"
            + " Max is an inclusive upper bound, and a name that starts with node is the node's"
            + " default for its own stores, not a rule both sides must share. A mirror compares"
            + " values exactly and fails on an unknown key; a new key inside values does not raise"
            + " formatVersion but needs a mirror sync.",
        "values.signatureSets (protocol 24, SPEC-crypto-agility 2.3) and values.anchorSets"
            + " (3.1) map a set name to its algorithm ids, ascending. Every member signs with the"
            + " encoding "
            + SignatureSet.ENCODING
            + " of SPEC-crypto-agility 2.4: \""
            + SignatureSet.ENCODING
            + "\" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ... u16(alg_id_n) ||"
            + " message, with the set's complete id list; a signature block holds exactly one"
            + " signature per member. Set names are a namespace of their own, apart from the"
            + " signature scheme"
            + sharedSchemeNameExample(registry)
            + ".",
        "Identity key bundles (SPEC-crypto-agility 3.2), the limits and lifetimes whose names"
            + " contain bundle, Bundle or pow: powNonceBytes is an exact length and"
            + " powLeadingZeroBits the least number of zero bits. A bundle has at least one sig key,"
            + " and its seq and not_after are 1 to 2^63-1. A receiver rejects it once now >="
            + " not_after, and accepts a not_after up to and including now +"
            + " bundleMaxLifetimeSeconds + bundleNotAfterToleranceSeconds. bundleRenewAfterSeconds"
            + " is a rule for the issuer of a bundle only; no receiver checks it.",
        "values.rootProfiles (SPEC-crypto-agility 7) maps the name of a root profile to its id,"
            + " its algorithm ids and its use. Ids 1..0x7FFF are the rotation, 0x8000..0xFFFF"
            + " are testnet profiles, every other value is invalid. Every member signs a crypto policy over \""
            + new String(RootPurpose.POLICY.signedBytes(new byte[0]), StandardCharsets.US_ASCII)
            + "\" || policy bytes, without the id list and context of "
            + SignatureSet.ENCODING
            + ". The values.limits whose names contain policy or Policy are the limits of a signed"
            + " policy; policyMaxSigSetAlgorithms bounds both the algorithms of one node signature"
            + " set and the entries of root_sigs. None of these limits is ever lowered below a published value, and a published root profile"
            + " id is never redefined.",
        "Protocol 24 handshake (SPEC-crypto-agility 4.1, 4.2), the limits and lifetimes whose names"
            + " start with handshake: handshakeIdentityMaxBytes, handshakeVerifyMaxBytes,"
            + " handshakeOfferMaxBytes (PolicyOffer) and handshakeAlertMaxBytes are the largest"
            + " length field of a frame of that message, handshakeMessageMaxBytes that of every"
            + " other handshake message; length counts the body as sent, with the tag if it is"
            + " encrypted. handshakeEarlyFramesMaxBytes bounds the traffic frames a dialer sends"
            + " before it has opened the first traffic frame of the node; this binds nodes and light"
            + " clients that dial. Each traffic frame counts as its 5-byte header plus its length"
            + " (tag included), so the largest single one has a length of the value minus 5. The"
            + " Identity with the bundle that answers NeedBundle is no traffic frame and does not"
            + " count. A node holds such frames unopened until it has verified the dialer and closes"
            + " the connection if they exceed the value. handshakeDeadlineSeconds runs from the"
            + " moment the dialer starts to connect, at the node from accepting the connection. It"
            + " ends when the peer's Verify has verified; a node that waits for a bundle is still"
            + " inside it. At the node, for a light client, it ends when the client's Finished is"
            + " accepted. A dialing node keeps it until it has opened the first traffic frame of the"
            + " node. A connection that is still inside the deadline when it passes is closed. None of"
            + " the handshake limits is ever lowered below a published value, and the deadline is"
            + " never shortened.",
        "Key bundle exchange (protocol 24, SPEC-crypto-agility 3.2): bundleFetchesPerConnectionAndDay"
            + " is the most key bundles a node hands out on one connection within a day. A day is a"
            + " period of 24 h counted from the establishment of the connection; the count starts"
            + " again with each period. An answer with an empty bundle hands out none and does not"
            + " count; above the value every answer of that period is such an empty one. A light"
            + " client asks for no further bundle once it has received that many in a period. The"
            + " value is never lowered below a published one.",
        "DHT records (protocol 24, SPEC-crypto-agility 3.3): the content of a channel record is"
            + " exactly dhtChannelRecordBytes long, that of a mailbox announce record exactly"
            + " dhtMailboxRecordBytes.");
  }

  /**
   * The example for the set-name note: the scheme's name if a signature set has it too, else
   * nothing.
   */
  private static String sharedSchemeNameExample(SuiteRegistry registry) {
    String name = registry.signature().name();
    if (registry.signatureSet(name).isEmpty()) {
      return "";
    }
    return ": the signature set "
        + name
        + " ("
        + SignatureSet.ENCODING
        + ") is not the signature scheme "
        + name
        + " ("
        + SIGNATURE_ENCODING_RAW
        + ")";
  }

  /**
   * The key agreement note, split by role: the DH algorithms of the DH rows and, only if a row uses
   * a KEM, the KEM algorithms of the KEM rows.
   */
  private static String keyAgreementNote(StringJoiner dhAlgorithms, StringJoiner kemAlgorithms) {
    if (kemAlgorithms.length() == 0) {
      return "Key agreement of every suite is a raw Diffie-Hellman whose shared secret always goes"
          + " through the suite's KDF: algorithm "
          + dhAlgorithms
          + ". No suite uses a KEM yet (format 2 has the role KEM for the protocol-24 rows); in"
          + " particular the X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped.";
    }
    String kemSentence =
        "Key agreement of every KEM row is a KEM whose shared secret always goes through the"
            + " suite's KDF: algorithm "
            + kemAlgorithms
            + ". The X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped.";
    if (dhAlgorithms.length() == 0) {
      return kemSentence;
    }
    return "Key agreement of every DH row is a raw Diffie-Hellman whose shared secret always goes"
        + " through the suite's KDF: algorithm "
        + dhAlgorithms
        + ". "
        + kemSentence;
  }

  /** The first suite whose number is also an algorithm's number, as an example clause, or "". */
  private static String sharedNumberExample(SuiteRegistry registry) {
    for (Suite suite : registry.suites()) {
      for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(registry)) {
        if (hex(row.id()).equals(hex(suite.id()))) {
          return ", so one number can name both: "
              + hex(suite.id())
              + " is "
              + nameOf(registry, row.id())
              + " in the algorithm table and "
              + suite.name()
              + " in the suite table";
        }
      }
    }
    return "";
  }

  /** The lowest suite id {@link SuiteId#isTestOnly()} accepts. */
  static SuiteId firstTestOnlySuiteId() {
    return IntStream.rangeClosed(0, 0xFFFF)
        .mapToObj(SuiteId::of)
        .filter(SuiteId::isTestOnly)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("SuiteId accepts no test-only suite id"));
  }

  /** The highest suite id {@link SuiteId#isTestOnly()} accepts. */
  static SuiteId lastTestOnlySuiteId() {
    return IntStream.iterate(0xFFFF, value -> value >= 0, value -> value - 1)
        .mapToObj(SuiteId::of)
        .filter(SuiteId::isTestOnly)
        .findFirst()
        .orElseThrow(() -> new IllegalStateException("SuiteId accepts no test-only suite id"));
  }

  /**
   * Regenerates both files from the standard registry.
   *
   * @param args optional: {@code [0]} project directory (default: the working directory)
   */
  public static void main(String[] args) throws IOException {
    Path projectDir = Path.of(args.length > 0 ? args[0] : ".");
    SuiteRegistry registry = Protocol23Suites.registry();
    write(projectDir.resolve(MARKDOWN_PATH), renderMarkdown(registry));
    write(projectDir.resolve(JSON_PATH), renderJson(registry));
  }

  private static void write(Path target, String content) throws IOException {
    Files.writeString(target, content, StandardCharsets.UTF_8);
    System.out.println("wrote " + target.toAbsolutePath().normalize());
  }

  /** Renders the Markdown document for a registry. */
  public static String renderMarkdown(SuiteRegistry registry) {
    StringBuilder sb = new StringBuilder();
    sb.append("<!-- Redpanda crypto registry - GENERATED FILE, do not edit by hand.\n");
    sb.append("     Source: ").append(StandardSuites.class.getName()).append("\n");
    sb.append("     Regenerate: ").append(REGENERATE_COMMAND).append("\n");
    sb.append("     Verified by: im.redpanda.crypto.suite.CryptoRegistryTest\n");
    sb.append("     Published rows: ").append(PUBLISHED_PATH).append(" (append-only, by hand)\n");
    sb.append("     Machine-readable twin: crypto-registry.json (format version ")
        .append(FORMAT_VERSION)
        .append(") -->\n\n");

    sb.append("## Notes\n\n");
    for (String note : notes(registry)) {
      sb.append("- ").append(note).append("\n");
    }

    sb.append("\n## Algorithms\n\n");
    sb.append("| AlgId | Algorithm | Role | Lengths (bytes) |\n");
    sb.append("| --- | --- | --- | --- |\n");
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(registry)) {
      StringJoiner lengths = new StringJoiner(", ");
      row.lengths().forEach((name, value) -> lengths.add(name + " " + value));
      sb.append("| `")
          .append(hex(row.id()))
          .append("` | ")
          .append(cell(nameOf(registry, row.id())))
          .append(" | ")
          .append(row.role())
          .append(" | ")
          .append(lengths)
          .append(" |\n");
    }

    sb.append("\n## Suites\n\n");
    sb.append("| SuiteId | Name | Layer | Key agreement | AEAD | KDF / hash | Sizes (bytes) |");
    sb.append(" Purpose |\n");
    sb.append("| --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for (Suite suite : registry.suites()) {
      StringJoiner sizes = new StringJoiner(", ");
      RegistryAlgorithms.sizesOf(suite).forEach((name, value) -> sizes.add(name + " " + value));
      sb.append("| `")
          .append(hex(suite.id()))
          .append("` | ")
          .append(cell(suite.name()))
          .append(" | ")
          .append(suite.layer().name())
          .append(" | ")
          .append(RegistryAlgorithms.keyAgreementRowOf(suite).role())
          .append(" `")
          .append(hex(RegistryAlgorithms.keyAgreementRowOf(suite).id()))
          .append("` | `")
          .append(hex(RegistryAlgorithms.aeadOf(suite).algId()))
          .append("` | `")
          .append(hex(RegistryAlgorithms.kdfOf(suite).algId()))
          .append("` | ")
          .append(sizes.length() == 0 ? "-" : sizes.toString())
          .append(" | ")
          .append(cell(suite.purpose()))
          .append(" |\n");
    }

    SignatureScheme signature = registry.signature();
    sb.append("\n## Signature schemes\n\n");
    sb.append("| Name | Algorithms | Signature encoding | Used for |\n");
    sb.append("| --- | --- | --- | --- |\n");
    sb.append("| ")
        .append(cell(signature.name()))
        .append(" | `")
        .append(hex(signature.algId()))
        .append("` | ")
        .append(SIGNATURE_ENCODING_RAW)
        .append(" | ")
        .append(cell(signature.purpose()))
        .append(" |\n");

    sb.append("\n## Values\n\n");
    for (String section : VALUE_SECTIONS) {
      StringJoiner text = new StringJoiner(", ");
      valueSection(registry, section, id -> "`" + id + "`", " ", key -> key + " ")
          .forEach((name, value) -> text.add(name + " " + value));
      sb.append("- ")
          .append(section)
          .append(": ")
          .append(text.length() == 0 ? "none yet" : text.toString())
          .append("\n");
    }
    return sb.toString();
  }

  /**
   * Renders the JSON document for a registry. Written by hand because this package depends on the
   * JDK and the ports only; the output is plain ASCII.
   */
  public static String renderJson(SuiteRegistry registry) {
    StringBuilder sb = new StringBuilder();
    sb.append("{\n");
    sb.append("  \"formatVersion\": ").append(FORMAT_VERSION).append(",\n");
    sb.append("  \"generatedFrom\": ").append(quote(StandardSuites.class.getName())).append(",\n");
    sb.append("  \"phase\": ").append(PHASE).append(",\n");

    List<String> notes = notes(registry);
    sb.append("  \"notes\": [\n");
    for (int i = 0; i < notes.size(); i++) {
      sb.append("    ").append(quote(notes.get(i))).append(separator(i, notes.size()));
    }
    sb.append("  ],\n");

    sb.append("  \"testOnlySuiteIds\": {\"first\": ")
        .append(quote(hex(firstTestOnlySuiteId())))
        .append(", \"last\": ")
        .append(quote(hex(lastTestOnlySuiteId())))
        .append("},\n");

    List<RegistryAlgorithms.Row> algorithms = RegistryAlgorithms.of(registry);
    sb.append("  \"algorithms\": [\n");
    for (int i = 0; i < algorithms.size(); i++) {
      RegistryAlgorithms.Row row = algorithms.get(i);
      sb.append("    {\"id\": ")
          .append(quote(hex(row.id())))
          .append(", \"name\": ")
          .append(quote(nameOf(registry, row.id())))
          .append(", \"role\": ")
          .append(quote(row.role()))
          .append(", \"lengths\": ")
          .append(object(row.lengths()))
          .append("}")
          .append(separator(i, algorithms.size()));
    }
    sb.append("  ],\n");

    List<Suite> suites = registry.suites();
    sb.append("  \"suites\": [\n");
    for (int i = 0; i < suites.size(); i++) {
      Suite suite = suites.get(i);
      sb.append("    {\"id\": ")
          .append(quote(hex(suite.id())))
          .append(", \"name\": ")
          .append(quote(suite.name()))
          .append(", \"layer\": ")
          .append(quote(suite.layer().name()))
          .append(", \"keyAgreement\": {\"role\": ")
          .append(quote(RegistryAlgorithms.keyAgreementRowOf(suite).role()))
          .append(", \"algorithms\": [")
          .append(quote(hex(RegistryAlgorithms.keyAgreementRowOf(suite).id())))
          .append("]}, \"aead\": ")
          .append(quote(hex(RegistryAlgorithms.aeadOf(suite).algId())))
          .append(", \"kdf\": ")
          .append(quote(hex(RegistryAlgorithms.kdfOf(suite).algId())))
          .append(", \"sizes\": ")
          .append(object(RegistryAlgorithms.sizesOf(suite)))
          .append(", \"purpose\": ")
          .append(quote(suite.purpose()))
          .append("}")
          .append(separator(i, suites.size()));
    }
    sb.append("  ],\n");

    SignatureScheme signature = registry.signature();
    sb.append("  \"signatureSchemes\": [\n");
    sb.append("    {\"name\": ")
        .append(quote(signature.name()))
        .append(", \"algorithms\": [")
        .append(quote(hex(signature.algId())))
        .append("], \"signatureEncoding\": ")
        .append(quote(SIGNATURE_ENCODING_RAW))
        .append(", \"usedFor\": ")
        .append(quote(signature.purpose()))
        .append("}\n");
    sb.append("  ],\n");

    StringJoiner values = new StringJoiner(", ", "{", "}");
    for (String section : VALUE_SECTIONS) {
      StringJoiner entries = new StringJoiner(", ", "{", "}");
      valueSection(registry, section, CryptoRegistry::quote, ", ", key -> quote(key) + ": ")
          .forEach((name, value) -> entries.add(quote(name) + ": " + value));
      values.add(quote(section) + ": " + entries);
    }
    sb.append("  \"values\": ").append(values).append("\n");
    sb.append("}\n");
    return sb.toString();
  }

  /**
   * The entries of one object of the {@code values} section, in file order, each value already in
   * the target format: a number, an algorithm id, a list of algorithm ids or a root profile.
   *
   * @param id writes one algorithm id (or other string)
   * @param listSeparator stands between the ids of a list
   * @param field writes what stands before the value of an object's field
   */
  private static Map<String, String> valueSection(
      SuiteRegistry registry,
      String section,
      Function<String, String> id,
      String listSeparator,
      Function<String, String> field) {
    Map<String, String> entries = new LinkedHashMap<>();
    switch (section) {
      case "limits" -> {
        BundleLimits limits = registry.bundleLimits();
        entries.put("signedKeyBundleMaxBytes", String.valueOf(limits.maxSignedBundleBytes()));
        entries.put("powNonceBytes", String.valueOf(limits.powNonceLength()));
        entries.put("powLeadingZeroBits", String.valueOf(limits.powLeadingZeroBits()));
        entries.put("bundleMaxKemKeys", String.valueOf(limits.maxKemKeys()));
        entries.put("bundleMaxSigKeys", String.valueOf(limits.maxSigKeys()));
        entries.put("bundleMaxAnchorSigs", String.valueOf(limits.maxAnchorSigs()));
        entries.put("bundleMaxSuites", String.valueOf(limits.maxSuites()));
        entries.put("nodeBundleCacheMaxEntries", String.valueOf(limits.bundleCacheEntries()));
        entries.put("nodeBundleTombstoneMaxEntries", String.valueOf(limits.tombstoneEntries()));
        entries.put(
            "nodeBundleNegativeCacheMaxEntries", String.valueOf(limits.negativeCacheEntries()));
        PolicyLimits policy = registry.policyLimits();
        entries.put("signedPolicyMaxBytes", String.valueOf(policy.maxSignedPolicyBytes()));
        entries.put("policyMaxRules", String.valueOf(policy.maxRules()));
        entries.put("policyMaxSigSets", String.valueOf(policy.maxSigSets()));
        entries.put("policyMaxSigSetAlgorithms", String.valueOf(policy.maxSigSetAlgorithms()));
        HandshakeLimits handshake = HandshakeLimits.STANDARD;
        entries.put("handshakeIdentityMaxBytes", String.valueOf(handshake.identityMaxBytes()));
        entries.put("handshakeVerifyMaxBytes", String.valueOf(handshake.verifyMaxBytes()));
        entries.put("handshakeOfferMaxBytes", String.valueOf(handshake.policyOfferMaxBytes()));
        entries.put("handshakeAlertMaxBytes", String.valueOf(handshake.alertMaxBytes()));
        entries.put("handshakeMessageMaxBytes", String.valueOf(handshake.messageMaxBytes()));
        entries.put(
            "handshakeEarlyFramesMaxBytes", String.valueOf(handshake.earlyFramesMaxBytes()));
        entries.put(
            "bundleFetchesPerConnectionAndDay",
            String.valueOf(BundleFetchLimits.STANDARD.bundlesPerConnectionAndDay()));
        DhtRecordLimits dht = DhtRecordLimits.STANDARD;
        entries.put("dhtChannelRecordBytes", String.valueOf(dht.channelRecordBytes()));
        entries.put("dhtMailboxRecordBytes", String.valueOf(dht.mailboxRecordBytes()));
      }
      case "lifetimes" -> {
        BundleLimits limits = registry.bundleLimits();
        entries.put("bundleMaxLifetimeSeconds", String.valueOf(limits.maxLifetimeSeconds()));
        entries.put(
            "bundleNotAfterToleranceSeconds", String.valueOf(limits.notAfterToleranceSeconds()));
        entries.put("bundleRenewAfterSeconds", String.valueOf(limits.renewAfterSeconds()));
        entries.put(
            "nodeBundleNegativeCacheSeconds", String.valueOf(limits.negativeCacheSeconds()));
        entries.put(
            "handshakeDeadlineSeconds", String.valueOf(HandshakeLimits.STANDARD.deadlineSeconds()));
        entries.put(
            "returnPathMaxLifetimeSeconds",
            String.valueOf(registry.maxReturnPathLifetimeSeconds()));
      }
      case "fixedPurpose" ->
          registry
              .fixedPurposeDigests()
              .forEach((purpose, digest) -> entries.put(purpose, id.apply(hex(digest.algId()))));
      case "signatureSets" ->
          registry
              .signatureSets()
              .forEach((name, set) -> entries.put(name, idList(set.algIds(), id, listSeparator)));
      case "anchorSets" ->
          registry
              .anchorSets()
              .forEach((name, set) -> entries.put(name, idList(set.algIds(), id, listSeparator)));
      case "rootProfiles" ->
          registry
              .rootProfiles()
              .values()
              .forEach(
                  profile ->
                      entries.put(profile.name(), rootProfile(profile, id, listSeparator, field)));
      default -> throw new IllegalStateException("unknown values section " + section);
    }
    return entries;
  }

  private static String idList(
      List<AlgId> algIds, Function<String, String> id, String listSeparator) {
    StringJoiner list = new StringJoiner(listSeparator, "[", "]");
    algIds.forEach(algId -> list.add(id.apply(hex(algId))));
    return list.toString();
  }

  private static String rootProfile(
      RootSignatureSet profile,
      Function<String, String> id,
      String listSeparator,
      Function<String, String> field) {
    return new StringJoiner(", ", "{", "}")
        .add(field.apply("id") + id.apply(String.format("0x%04X", profile.profileId())))
        .add(field.apply("algorithms") + idList(profile.algIds(), id, listSeparator))
        .add(field.apply("use") + id.apply(profile.testnet() ? USE_TESTNET : USE_ROTATION))
        .toString();
  }

  private static String nameOf(SuiteRegistry registry, AlgId algId) {
    // SuiteRegistry.Builder.build() guarantees a name for every algorithm a row uses.
    return registry
        .algorithmName(algId)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    "crypto registry: no name registered for algorithm " + hex(algId)));
  }

  private static String separator(int index, int size) {
    return index < size - 1 ? ",\n" : "\n";
  }

  private static String object(Map<String, Integer> values) {
    StringJoiner joiner = new StringJoiner(", ", "{", "}");
    values.forEach((name, value) -> joiner.add(quote(name) + ": " + value));
    return joiner.toString();
  }

  /** A JSON string literal; everything outside printable ASCII is written as {@code \\uXXXX}. */
  static String quote(String text) {
    StringBuilder sb = new StringBuilder(text.length() + 2).append('"');
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c == '"' || c == '\\') {
        sb.append('\\').append(c);
      } else if (c < 0x20 || c > 0x7E) {
        sb.append(String.format("\\u%04x", (int) c));
      } else {
        sb.append(c);
      }
    }
    return sb.append('"').toString();
  }

  /** Text for a Markdown table cell: no cell separators, no line breaks. */
  private static String cell(String text) {
    return text.replace("|", "\\|").replace('\n', ' ').replace('\r', ' ');
  }
}
