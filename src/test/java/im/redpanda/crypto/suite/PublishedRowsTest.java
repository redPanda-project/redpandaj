package im.redpanda.crypto.suite;

import static im.redpanda.crypto.suite.RegistryAlgorithms.hex;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Guard for "a registry id is never redefined": every row of the production registry has its line
 * in the append-only ledger {@code crypto-registry-published.txt}, with the same role or layer and
 * the same name, and the ledger never gives one id two meanings. Ledger lines without a row are
 * fine — rows leave the registry (L-P23 at the flag day), their lines stay.
 */
class PublishedRowsTest {

  @Test
  void everyRowOfTheRegistryIsInTheLedgerAndTheLedgerIsConsistent() throws IOException {
    assertThat(problems(TestSuites.standardRegistry(), ledger()))
        .as("fix the registry or APPEND to " + CryptoRegistry.PUBLISHED_PATH)
        .isEmpty();
  }

  @Test
  void theLedgerHoldsTodaysRows() throws IOException {
    assertThat(ledger())
        .containsExactly(
            "alg DH 0x0181 X25519 Diffie-Hellman (raw, RFC 7748)",
            "alg SIG 0x0201 Ed25519 (RFC 8032)",
            "alg AEAD 0x0301 AES-256-GCM",
            "alg KDF 0x0401 HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash)",
            "suite LINK 0x0100 L-P23",
            "suite ONION 0x0201 O-C1",
            "suite E2E 0x0301 E-C1");
  }

  @Test
  void aRenamedRowIsCaught() throws IOException {
    List<String> renamedSuite = new ArrayList<>();
    List<String> renamedAlgorithm = new ArrayList<>();
    for (String line : ledger()) {
      renamedSuite.add(line.replace("suite LINK 0x0100 L-P23", "suite LINK 0x0100 L-OLD"));
      renamedAlgorithm.add(line.replace("alg AEAD 0x0301 AES-256-GCM", "alg AEAD 0x0301 AES-GCM"));
    }

    assertThat(problems(TestSuites.standardRegistry(), renamedSuite))
        .containsExactly("registry row not in the ledger: suite LINK 0x0100 L-P23");
    assertThat(problems(TestSuites.standardRegistry(), renamedAlgorithm))
        .containsExactly("registry row not in the ledger: alg AEAD 0x0301 AES-256-GCM");
  }

  @Test
  void aRedefinedIdInTheLedgerIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite LINK 0x0100 L-NEW");
    lines.add("suite ONION 0x0100 L-P23");
    lines.add("alg AEAD 0x0301 Another AEAD");
    lines.add("alg KDF 0x0301 AES-256-GCM as KDF");

    assertThat(problems(TestSuites.standardRegistry(), lines))
        .containsExactly(
            "ledger redefines suite 0x0100: 'suite LINK 0x0100 L-P23' and 'suite LINK 0x0100"
                + " L-NEW'",
            "ledger redefines suite 0x0100: 'suite LINK 0x0100 L-P23' and 'suite ONION 0x0100"
                + " L-P23'",
            "ledger redefines alg 0x0301 AEAD: 'alg AEAD 0x0301 AES-256-GCM' and 'alg AEAD 0x0301"
                + " Another AEAD'");
  }

  @Test
  void aLedgerLineWithoutARowIsAllowed() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite LINK 0x0199 L-RETIRED");

    assertThat(problems(TestSuites.standardRegistry(), lines)).isEmpty();
  }

  /**
   * What is wrong with a ledger for a registry, empty if nothing. Line format: {@code alg <ROLE>
   * 0xNNNN <name>} or {@code suite <LAYER> 0xNNNN <name>}.
   */
  private static List<String> problems(SuiteRegistry registry, List<String> ledger) {
    List<String> problems = new ArrayList<>();
    Map<String, String> byKey = new HashMap<>();
    for (String line : ledger) {
      String[] parts = line.split(" ", 4);
      if (parts.length != 4
          || !(parts[0].equals("alg") || parts[0].equals("suite"))
          || !parts[2].matches("0x[0-9A-F]{4}")) {
        problems.add("malformed ledger line: '" + line + "'");
        continue;
      }
      // An algorithm is addressed by (id, role), a suite by its id alone.
      String key =
          parts[0].equals("alg") ? "alg " + parts[2] + " " + parts[1] : "suite " + parts[2];
      String previous = byKey.putIfAbsent(key, line);
      if (previous != null && !previous.equals(line)) {
        problems.add("ledger redefines " + key + ": '" + previous + "' and '" + line + "'");
      }
    }
    for (String row : rows(registry)) {
      if (!ledger.contains(row)) {
        problems.add("registry row not in the ledger: " + row);
      }
    }
    return problems;
  }

  /** The rows of a registry as ledger lines. */
  private static List<String> rows(SuiteRegistry registry) {
    List<String> rows = new ArrayList<>();
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(registry)) {
      rows.add(
          "alg "
              + row.role()
              + " "
              + hex(row.id())
              + " "
              + registry.algorithmName(row.id()).orElseThrow());
    }
    for (Suite suite : registry.suites()) {
      rows.add("suite " + suite.layer().name() + " " + hex(suite.id()) + " " + suite.name());
    }
    return rows;
  }

  private static List<String> ledger() throws IOException {
    try (InputStream in =
        PublishedRowsTest.class.getResourceAsStream(CryptoRegistry.PUBLISHED_RESOURCE)) {
      assertThat(in).as(CryptoRegistry.PUBLISHED_RESOURCE).isNotNull();
      return new String(in.readAllBytes(), StandardCharsets.UTF_8)
          .lines()
          .filter(line -> !line.isBlank() && !line.startsWith("#"))
          .toList();
    }
  }
}
