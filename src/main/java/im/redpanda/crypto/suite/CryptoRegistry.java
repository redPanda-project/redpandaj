package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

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
 * <p>Regenerate after changing {@link StandardSuites} or an adapter's lengths:
 *
 * <pre>{@code
 * mvn -q -DskipTests package
 * java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry
 * }</pre>
 */
public final class CryptoRegistry {

  /** Paths of the generated files inside the repository, relative to the project directory. */
  public static final String MARKDOWN_PATH = "src/main/resources/crypto-registry.md";

  public static final String JSON_PATH = "src/main/resources/crypto-registry.json";

  /** Class path locations of the same files, for tests and runtime lookups. */
  public static final String MARKDOWN_RESOURCE = "/crypto-registry.md";

  public static final String JSON_RESOURCE = "/crypto-registry.json";

  /** How to regenerate; shown in the generated files and by the drift test. */
  public static final String REGENERATE_COMMAND =
      "mvn -q -DskipTests package && java -cp target/redpanda.jar "
          + CryptoRegistry.class.getName();

  /**
   * Version of the JSON layout. Raised when a field is renamed, removed or changes meaning; adding
   * a field or a row does not raise it.
   */
  static final int FORMAT_VERSION = 1;

  /** The MS-CA phase whose content the standard registry holds. */
  private static final int PHASE = 1;

  private static final List<String> NOTES =
      List.of(
          "MS-CA phase 1 (crypto core): this registry lists exactly what the node ships today under"
              + " protocol 23. Reserved, drill and post-quantum rows arrive with their phases.",
          "Key agreement of every suite is raw X25519 Diffie-Hellman (algorithm 0x0181), not the"
              + " X25519 DHKEM (0x0101); the shared secret always goes through the suite's KDF.",
          "The signature scheme S-C is one algorithm producing raw signatures over the message as"
              + " given. The composite signature prefix \"rp-sig-v1\" of SPEC-crypto-agility 2.4 is"
              + " not applied in phase 1.",
          "The node does not run end-to-end crypto itself; E-C1 is listed because the registry is"
              + " shared with the clients.",
          "Ids are unsigned 16-bit numbers written as 0xNNNN (four upper-case hex digits). The"
              + " high byte of a suite id is the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.",
          "All lengths and sizes are in bytes. Algorithm lengths are read from the port"
              + " implementations, not written down in the registry.",
          "Suite ids 0xFF00-0xFFFF are test-only; production registries reject them and they never"
              + " appear in this file.");

  private CryptoRegistry() {}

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
    sb.append("     Machine-readable twin: crypto-registry.json (format version ")
        .append(FORMAT_VERSION)
        .append(") -->\n\n");

    sb.append("## Notes\n\n");
    for (String note : NOTES) {
      sb.append("- ").append(note).append("\n");
    }

    sb.append("\n## Algorithms\n\n");
    sb.append("| AlgId | Algorithm | Role | Lengths (bytes) |\n");
    sb.append("| --- | --- | --- | --- |\n");
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(registry)) {
      StringJoiner lengths = new StringJoiner(", ");
      row.lengths().forEach((name, value) -> lengths.add(name + " " + value));
      sb.append("| `")
          .append(row.id())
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
      sorted(suite.sizes()).forEach((name, value) -> sizes.add(name + " " + value));
      sb.append("| `")
          .append(suite.id())
          .append("` | ")
          .append(cell(suite.name()))
          .append(" | ")
          .append(suite.layer().name())
          .append(" | ")
          .append(RegistryAlgorithms.ROLE_DH)
          .append(" `")
          .append(RegistryAlgorithms.keyAgreementOf(suite).algId())
          .append("` | `")
          .append(RegistryAlgorithms.aeadOf(suite).algId())
          .append("` | `")
          .append(RegistryAlgorithms.kdfOf(suite).algId())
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
        .append(signature.algId())
        .append("` | raw | ")
        .append(cell(signature.purpose()))
        .append(" |\n");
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

    sb.append("  \"notes\": [\n");
    for (int i = 0; i < NOTES.size(); i++) {
      sb.append("    ").append(quote(NOTES.get(i))).append(separator(i, NOTES.size()));
    }
    sb.append("  ],\n");

    sb.append("  \"testOnlySuiteIds\": {\"first\": \"0xFF00\", \"last\": \"0xFFFF\"},\n");

    List<RegistryAlgorithms.Row> algorithms = RegistryAlgorithms.of(registry);
    sb.append("  \"algorithms\": [\n");
    for (int i = 0; i < algorithms.size(); i++) {
      RegistryAlgorithms.Row row = algorithms.get(i);
      sb.append("    {\"id\": ")
          .append(quote(row.id().toString()))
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
          .append(quote(suite.id().toString()))
          .append(", \"name\": ")
          .append(quote(suite.name()))
          .append(", \"layer\": ")
          .append(quote(suite.layer().name()))
          .append(", \"keyAgreement\": {\"role\": ")
          .append(quote(RegistryAlgorithms.ROLE_DH))
          .append(", \"algorithms\": [")
          .append(quote(RegistryAlgorithms.keyAgreementOf(suite).algId().toString()))
          .append("]}, \"aead\": ")
          .append(quote(RegistryAlgorithms.aeadOf(suite).algId().toString()))
          .append(", \"kdf\": ")
          .append(quote(RegistryAlgorithms.kdfOf(suite).algId().toString()))
          .append(", \"sizes\": ")
          .append(object(sorted(suite.sizes())))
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
        .append(quote(signature.algId().toString()))
        .append("], \"signatureEncoding\": \"raw\", \"usedFor\": ")
        .append(quote(signature.purpose()))
        .append("}\n");
    sb.append("  ]\n");
    sb.append("}\n");
    return sb.toString();
  }

  private static String nameOf(SuiteRegistry registry, AlgId algId) {
    // SuiteRegistry.Builder.build() guarantees a name for every algorithm a row uses.
    return registry.algorithmName(algId).orElseThrow();
  }

  private static Map<String, Integer> sorted(Map<String, Integer> sizes) {
    return new TreeMap<>(sizes);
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
