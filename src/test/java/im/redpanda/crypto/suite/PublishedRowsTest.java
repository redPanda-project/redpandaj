package im.redpanda.crypto.suite;

import static im.redpanda.crypto.suite.RegistryAlgorithms.hex;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Guard for "a registry id is never redefined": every row of the production registry has its line
 * in the ledger {@code crypto-registry-published.txt}, and that line matches the row exactly — name
 * and composition (lengths of an algorithm; key agreement, AEAD, KDF and sizes of a suite;
 * algorithms and encoding of the signature scheme, of every signature set and of every anchor set).
 * The ledger never gives one algorithm id (in any role), suite id, scheme name, signature set name
 * or anchor set name two lines, and holds no line twice: an algorithm id names one algorithm in one
 * role, for good (SPEC §2.2 has one AlgId table). Scheme, signature set and anchor set names are
 * separate namespaces with their own keywords: the protocol-23 scheme S-C ({@code raw}) and the
 * protocol-24 signature set S-C ({@code rp-sig-v1}) each have their line. Ledger lines without a
 * row are fine — rows leave the registry (L-P23 at the flag day), their lines stay. Whether a line
 * was edited or deleted since an earlier release is not checked here.
 */
class PublishedRowsTest {

  /** {@code <kind> <ROLE|LAYER> 0xNNNN <name> | <composition>}; the composition has no '|'. */
  private static final Pattern LINE =
      Pattern.compile("(alg|suite) ([A-Z0-9]+) (0x[0-9A-F]{4}) (.+) \\| ([^|]+)");

  /**
   * {@code scheme|sigset|anchorset <name> | <composition>}: the signature scheme, a signature set
   * or an anchor set; the name has no space.
   */
  private static final Pattern NAMED_LINE =
      Pattern.compile("(scheme|sigset|anchorset) ([^ |]+) \\| ([^|]+)");

  private final SuiteRegistry standard = TestSuites.standardRegistry();

  @Test
  void everyRowOfTheRegistryIsInTheLedgerAndTheLedgerIsConsistent() throws IOException {
    assertThat(problems(standard, ledger()))
        .as("fix the registry or APPEND to " + CryptoRegistry.PUBLISHED_PATH)
        .isEmpty();
  }

  @Test
  void theLedgerHoldsTodaysRows() throws IOException {
    assertThat(ledger())
        .containsExactly(
            "alg DH 0x0181 X25519 Diffie-Hellman (raw, RFC 7748) | publicKey=32 privateKey=32"
                + " seed=32 sharedSecret=32",
            "alg SIG 0x0201 Ed25519 (RFC 8032) | publicKey=32 privateKey=32 seed=32 signature=64",
            "alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12 tag=16",
            "alg KDF 0x0401 HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash) | hash=32"
                + " maxExpand=8160",
            "suite LINK 0x0100 L-P23 | ka=DH:0x0181 aead=0x0301 kdf=0x0401",
            "suite ONION 0x0201 O-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401 cellSize=2048",
            "suite E2E 0x0301 E-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401",
            "scheme S-C | algorithms=0x0201 encoding=raw",
            "alg HASH 0x0501 SHA-256 (FIPS 180-4) | hash=32",
            "alg HASH 0x0502 SHA-512 (FIPS 180-4) | hash=64",
            "alg SIG 0x0203 ML-DSA-87 (FIPS 204) | publicKey=2592 privateKey=32 seed=32"
                + " signature=4627",
            "alg SIG 0x0210 SLH-DSA-SHA2-256s (FIPS 205) | publicKey=64 privateKey=96 seed=96"
                + " signature=29792",
            "sigset S-C | algorithms=0x0201 encoding=rp-sig-v1",
            "sigset S-H | algorithms=0x0201,0x0203 encoding=rp-sig-v1",
            "anchorset anchor-node-v1 | algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1",
            "alg KEM 0x0120 RP-MLKEM1024-X25519 (named hybrid KEM, ML-KEM-1024 + raw X25519) |"
                + " publicKey=1600 privateKey=32 seed=32 ciphertext=1600 sharedSecret=32",
            "alg AEAD 0x0302 ChaCha20-Poly1305 (RFC 8439) | key=32 nonce=12 tag=16",
            "alg KDF 0x0402 HKDF-SHA-512 (RFC 5869; SHA-512 is the suite's hash) | hash=64"
                + " maxExpand=16320",
            "suite LINK 0x0111 L-H1 | ka=KEM:0x0120 aead=0x0301 kdf=0x0402",
            "suite LINK 0x0112 L-H2 | ka=KEM:0x0120 aead=0x0302 kdf=0x0402",
            "suite ONION 0x0202 O-C2 | ka=DH:0x0181 aead=0x0302 kdf=0x0402 cellSize=2048");
  }

  @Test
  void theExpectedLinesAreDerivedFromTheRegistry() {
    assertThat(rows(standard))
        .contains(
            "suite ONION 0x0201 O-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401 cellSize=2048",
            "alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12 tag=16",
            "scheme S-C | algorithms=0x0201 encoding=raw",
            "alg SIG 0x0203 ML-DSA-87 (FIPS 204) | publicKey=2592 privateKey=32 seed=32"
                + " signature=4627",
            "alg SIG 0x0210 SLH-DSA-SHA2-256s (FIPS 205) | publicKey=64 privateKey=96 seed=96"
                + " signature=29792",
            "sigset S-C | algorithms=0x0201 encoding=rp-sig-v1",
            "sigset S-H | algorithms=0x0201,0x0203 encoding=rp-sig-v1",
            "anchorset anchor-node-v1 | algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1",
            "suite LINK 0x0111 L-H1 | ka=KEM:0x0120 aead=0x0301 kdf=0x0402",
            "suite LINK 0x0112 L-H2 | ka=KEM:0x0120 aead=0x0302 kdf=0x0402",
            "suite ONION 0x0202 O-C2 | ka=DH:0x0181 aead=0x0302 kdf=0x0402 cellSize=2048");
  }

  /**
   * Review 08 finding 1: S-H changed under its name (here without ML-DSA-87) fails even if every
   * hard-coded expectation elsewhere is changed with it.
   */
  @Test
  void aSignatureSetWithAnotherCompositionUnderTheSameNameIsCaught() throws IOException {
    SignatureSet sh = standard.signatureSet(StandardSuites.SIGNATURE_SET_S_H).orElseThrow();
    SignatureSet edOnly = new SignatureSet(sh.name(), List.of(sh.members().get(0)));

    assertThat(problems(withSet(edOnly), ledger()))
        .containsExactly(
            "registry row differs from its ledger line: registry 'sigset S-H |"
                + " algorithms=0x0201 encoding=rp-sig-v1', ledger 'sigset S-H |"
                + " algorithms=0x0201,0x0203 encoding=rp-sig-v1'");
  }

  /** Review 08 finding 1: anchor-node-v1 changed under its name (here without SLH-DSA). */
  @Test
  void anAnchorSetWithAnotherCompositionUnderTheSameNameIsCaught() throws IOException {
    SignatureSet anchor = standard.anchorSet(StandardSuites.ANCHOR_SET_NODE_V1).orElseThrow();
    SignatureSet withoutSlhDsa = new SignatureSet(anchor.name(), anchor.members().subList(0, 2));

    assertThat(problems(withSet(withoutSlhDsa), ledger()))
        .containsExactly(
            "registry row differs from its ledger line: registry 'anchorset anchor-node-v1 |"
                + " algorithms=0x0201,0x0203 encoding=rp-sig-v1', ledger 'anchorset"
                + " anchor-node-v1 | algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1'");
  }

  /** A set without its line (a new set added without appending to the ledger) is caught. */
  @Test
  void aSetWithoutALedgerLineIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.remove("anchorset anchor-node-v1 | algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1");
    lines.remove("sigset S-C | algorithms=0x0201 encoding=rp-sig-v1");

    assertThat(problems(standard, lines))
        .containsExactly(
            "registry row not in the ledger: sigset S-C | algorithms=0x0201 encoding=rp-sig-v1",
            "registry row not in the ledger: anchorset anchor-node-v1 |"
                + " algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1");
  }

  /**
   * Review 08 finding 2: the keywords keep the namespaces apart. A second line per kind and name is
   * a redefinition; the scheme S-C and the signature set S-C, and a signature set and an anchor set
   * of one name, are not.
   */
  @Test
  void aRedefinedSetInTheLedgerIsCaughtPerKind() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("sigset S-H | algorithms=0x0201,0x0210 encoding=rp-sig-v1");
    lines.add("anchorset anchor-node-v1 | algorithms=0x0201,0x0203 encoding=rp-sig-v1");
    lines.add("anchorset anchor-node-v1 | algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1");

    assertThat(problems(standard, lines))
        .containsExactly(
            "ledger redefines sigset S-H: 'sigset S-H | algorithms=0x0201,0x0203"
                + " encoding=rp-sig-v1' and 'sigset S-H | algorithms=0x0201,0x0210"
                + " encoding=rp-sig-v1'",
            "ledger redefines anchorset anchor-node-v1: 'anchorset anchor-node-v1 |"
                + " algorithms=0x0201,0x0203,0x0210 encoding=rp-sig-v1' and 'anchorset"
                + " anchor-node-v1 | algorithms=0x0201,0x0203 encoding=rp-sig-v1'",
            "ledger repeats a line: 'anchorset anchor-node-v1 | algorithms=0x0201,0x0203,0x0210"
                + " encoding=rp-sig-v1'");

    List<String> otherKinds = new ArrayList<>(ledger());
    otherKinds.add("anchorset S-H | algorithms=0x0201 encoding=rp-sig-v1");
    otherKinds.add("scheme S-H | algorithms=0x0203 encoding=raw");
    assertThat(problems(standard, otherKinds)).isEmpty();
  }

  /** Review pass 2, finding 2: the signature scheme's composition is compared exactly. */
  @Test
  void aChangedSignatureSchemeIsCaught() throws IOException {
    List<String> lines = new ArrayList<>();
    for (String line : ledger()) {
      lines.add(line.replace("encoding=raw", "encoding=prefixed"));
    }

    assertThat(problems(standard, lines))
        .containsExactly(
            "registry row differs from its ledger line: registry 'scheme S-C | algorithms=0x0201"
                + " encoding=raw', ledger 'scheme S-C | algorithms=0x0201 encoding=prefixed'");
  }

  @Test
  void aRedefinedSignatureSchemeInTheLedgerIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("scheme S-C | algorithms=0x0201,0x0202 encoding=raw");

    assertThat(problems(standard, lines))
        .containsExactly(
            "ledger redefines scheme S-C: 'scheme S-C | algorithms=0x0201 encoding=raw' and"
                + " 'scheme S-C | algorithms=0x0201,0x0202 encoding=raw'");
  }

  /** Review pass 2, finding 1: a retired algorithm id must not come back under another role. */
  @Test
  void anAlgorithmIdReusedUnderAnotherRoleIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("alg KEM 0x0181 X25519 DHKEM | publicKey=32 privateKey=32 ciphertext=32");

    assertThat(problems(standard, lines))
        .containsExactly(
            "ledger redefines alg 0x0181: 'alg DH 0x0181 X25519 Diffie-Hellman (raw, RFC 7748) |"
                + " publicKey=32 privateKey=32 seed=32 sharedSecret=32' and 'alg KEM 0x0181 X25519"
                + " DHKEM | publicKey=32 privateKey=32 ciphertext=32'");
  }

  @Test
  void aRenamedRowIsCaught() throws IOException {
    List<String> renamedSuite = new ArrayList<>();
    List<String> renamedAlgorithm = new ArrayList<>();
    for (String line : ledger()) {
      renamedSuite.add(line.replace("suite LINK 0x0100 L-P23 |", "suite LINK 0x0100 L-OLD |"));
      renamedAlgorithm.add(
          line.replace("alg AEAD 0x0301 AES-256-GCM |", "alg AEAD 0x0301 AES-GCM |"));
    }

    assertThat(problems(standard, renamedSuite))
        .containsExactly(
            "registry row differs from its ledger line: registry 'suite LINK 0x0100 L-P23 |"
                + " ka=DH:0x0181 aead=0x0301 kdf=0x0401', ledger 'suite LINK 0x0100 L-OLD |"
                + " ka=DH:0x0181 aead=0x0301 kdf=0x0401'");
    assertThat(problems(standard, renamedAlgorithm))
        .containsExactly(
            "registry row differs from its ledger line: registry 'alg AEAD 0x0301 AES-256-GCM |"
                + " key=32 nonce=12 tag=16', ledger 'alg AEAD 0x0301 AES-GCM | key=32 nonce=12"
                + " tag=16'");
  }

  /** Review finding 1: the same name with another composition is a redefinition. */
  @Test
  void aRowRedefinedUnderTheSameNameIsCaught() throws IOException {
    OnionSuite oC1 = standard.onion(StandardSuites.O_C1).orElseThrow();
    OnionSuite biggerCell =
        new OnionSuite(
            oC1.id(), oC1.name(), oC1.keyAgreement(), oC1.aead(), oC1.kdf(), 4096, oC1.purpose());
    OnionSuite otherAead =
        new OnionSuite(
            oC1.id(),
            oC1.name(),
            oC1.keyAgreement(),
            TestSuites.FAKE_AEAD,
            oC1.kdf(),
            oC1.cellSize(),
            oC1.purpose());

    assertThat(problems(withOnion(biggerCell), ledger()))
        .containsExactly(
            "registry row differs from its ledger line: registry 'suite ONION 0x0201 O-C1 |"
                + " ka=DH:0x0181 aead=0x0301 kdf=0x0401 cellSize=4096', ledger 'suite ONION 0x0201"
                + " O-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401 cellSize=2048'");
    assertThat(problems(withOnion(otherAead), ledger()))
        .contains(
            "registry row differs from its ledger line: registry 'suite ONION 0x0201 O-C1 |"
                + " ka=DH:0x0181 aead=0xFF31 kdf=0x0401 cellSize=2048', ledger 'suite ONION 0x0201"
                + " O-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401 cellSize=2048'");
  }

  @Test
  void aChangedLengthOfAnAlgorithmIsCaught() throws IOException {
    List<String> lines = new ArrayList<>();
    for (String line : ledger()) {
      lines.add(line.replace("AES-256-GCM | key=32 nonce=12 tag=16", "AES-256-GCM | key=32"));
    }

    assertThat(problems(standard, lines))
        .containsExactly(
            "registry row differs from its ledger line: registry 'alg AEAD 0x0301 AES-256-GCM |"
                + " key=32 nonce=12 tag=16', ledger 'alg AEAD 0x0301 AES-256-GCM | key=32'");
  }

  @Test
  void aRedefinedIdInTheLedgerIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite LINK 0x0100 L-NEW | ka=DH:0x0181 aead=0x0301 kdf=0x0401");
    lines.add("suite ONION 0x0100 L-P23 | ka=DH:0x0181 aead=0x0301 kdf=0x0401");
    lines.add("alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12 tag=8");
    lines.add("alg KDF 0x0301 AES-256-GCM as KDF | hash=32");

    assertThat(problems(standard, lines))
        .containsExactly(
            "ledger redefines suite 0x0100: 'suite LINK 0x0100 L-P23 | ka=DH:0x0181 aead=0x0301"
                + " kdf=0x0401' and 'suite LINK 0x0100 L-NEW | ka=DH:0x0181 aead=0x0301"
                + " kdf=0x0401'",
            "ledger redefines suite 0x0100: 'suite LINK 0x0100 L-P23 | ka=DH:0x0181 aead=0x0301"
                + " kdf=0x0401' and 'suite ONION 0x0100 L-P23 | ka=DH:0x0181 aead=0x0301"
                + " kdf=0x0401'",
            "ledger redefines alg 0x0301: 'alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12"
                + " tag=16' and 'alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12 tag=8'",
            "ledger redefines alg 0x0301: 'alg AEAD 0x0301 AES-256-GCM | key=32 nonce=12"
                + " tag=16' and 'alg KDF 0x0301 AES-256-GCM as KDF | hash=32'");
  }

  @Test
  void aDuplicateLineIsCaught() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite E2E 0x0301 E-C1 | ka=DH:0x0181 aead=0x0301 kdf=0x0401");

    assertThat(problems(standard, lines))
        .containsExactly(
            "ledger repeats a line: 'suite E2E 0x0301 E-C1 | ka=DH:0x0181 aead=0x0301"
                + " kdf=0x0401'");
  }

  @Test
  void aLineWithoutCompositionIsMalformed() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite LINK 0x0199 L-RETIRED");

    assertThat(problems(standard, lines))
        .containsExactly("malformed ledger line: 'suite LINK 0x0199 L-RETIRED'");
  }

  @Test
  void aLedgerLineWithoutARowIsAllowed() throws IOException {
    List<String> lines = new ArrayList<>(ledger());
    lines.add("suite LINK 0x0199 L-RETIRED | ka=DH:0x0181 aead=0x0301 kdf=0x0401");

    assertThat(problems(standard, lines)).isEmpty();
  }

  /** The standard registry with its ONION row replaced. */
  private SuiteRegistry withOnion(OnionSuite onion) {
    SuiteRegistry.Builder builder = SuiteRegistry.builder();
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(standard)) {
      builder.algorithm(row.id(), standard.algorithmName(row.id()).orElseThrow());
    }
    builder.algorithm(TestSuites.FAKE_AEAD.algId(), "Fake AEAD (test-only)");
    standard.suites().stream()
        .filter(suite -> suite instanceof LinkSuite)
        .forEach(suite -> builder.link((LinkSuite) suite));
    standard.suites().stream()
        .filter(suite -> suite instanceof E2eSuite)
        .forEach(suite -> builder.e2e((E2eSuite) suite));
    return builder.onion(onion).signature(standard.signature()).build();
  }

  /** The standard registry with the signature or anchor set of the replacement's name replaced. */
  private SuiteRegistry withSet(SignatureSet replacement) {
    SuiteRegistry.Builder builder = SuiteRegistry.builder();
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(standard)) {
      builder.algorithm(row.id(), standard.algorithmName(row.id()).orElseThrow());
    }
    standard.suites().stream()
        .filter(suite -> suite instanceof LinkSuite)
        .forEach(suite -> builder.link((LinkSuite) suite));
    standard.suites().stream()
        .filter(suite -> suite instanceof OnionSuite)
        .forEach(suite -> builder.onion((OnionSuite) suite));
    standard.suites().stream()
        .filter(suite -> suite instanceof E2eSuite)
        .forEach(suite -> builder.e2e((E2eSuite) suite));
    assertThat(
            standard.signatureSets().containsKey(replacement.name())
                || standard.anchorSets().containsKey(replacement.name()))
        .as("no set named %s to replace", replacement.name())
        .isTrue();
    standard
        .signatureSets()
        .forEach(
            (name, set) ->
                builder.signatureSet(name.equals(replacement.name()) ? replacement : set));
    standard
        .anchorSets()
        .forEach(
            (name, set) -> builder.anchorSet(name.equals(replacement.name()) ? replacement : set));
    return builder.signature(standard.signature()).build();
  }

  /**
   * What is wrong with a ledger for a registry, empty if nothing: malformed lines, repeated lines,
   * two lines for one key, and registry rows whose key has no line or whose line differs from the
   * row. The key of an algorithm is its id (whatever the role), of a suite its id, of a signature
   * scheme, signature set or anchor set its keyword and name.
   */
  private static List<String> problems(SuiteRegistry registry, List<String> ledger) {
    List<String> problems = new ArrayList<>();
    Map<String, String> byKey = new HashMap<>();
    Set<String> seenLines = new HashSet<>();
    for (String line : ledger) {
      String key = key(line);
      if (key == null) {
        problems.add("malformed ledger line: '" + line + "'");
        continue;
      }
      if (!seenLines.add(line)) {
        problems.add("ledger repeats a line: '" + line + "'");
        continue;
      }
      String previous = byKey.putIfAbsent(key, line);
      if (previous != null) {
        problems.add("ledger redefines " + key + ": '" + previous + "' and '" + line + "'");
      }
    }
    for (String row : rows(registry)) {
      String key = key(row);
      if (key == null) {
        throw new IllegalStateException("registry row renders as a malformed line: " + row);
      }
      String line = byKey.get(key);
      if (line == null) {
        problems.add("registry row not in the ledger: " + row);
      } else if (!line.equals(row)) {
        problems.add(
            "registry row differs from its ledger line: registry '"
                + row
                + "', ledger '"
                + line
                + "'");
      }
    }
    return problems;
  }

  /**
   * The key of a line, null if the line is malformed: an algorithm by its id alone (an AlgId names
   * one algorithm in one role, for good), a suite by its id, a signature scheme, signature set or
   * anchor set by its keyword and name (three namespaces).
   */
  private static String key(String line) {
    Matcher matcher = LINE.matcher(line);
    if (matcher.matches()) {
      return matcher.group(1) + " " + matcher.group(3);
    }
    Matcher named = NAMED_LINE.matcher(line);
    return named.matches() ? named.group(1) + " " + named.group(2) : null;
  }

  /**
   * The rows of a registry as ledger lines, built from the same {@link RegistryAlgorithms} views
   * the JSON and Markdown renderers use.
   */
  private static List<String> rows(SuiteRegistry registry) {
    List<String> rows = new ArrayList<>();
    for (RegistryAlgorithms.Row row : RegistryAlgorithms.of(registry)) {
      rows.add(
          "alg "
              + row.role()
              + " "
              + hex(row.id())
              + " "
              + registry.algorithmName(row.id()).orElseThrow()
              + " | "
              + keyValues(row.lengths()));
    }
    for (Suite suite : registry.suites()) {
      RegistryAlgorithms.Row keyAgreement = RegistryAlgorithms.keyAgreementRowOf(suite);
      StringJoiner composition = new StringJoiner(" ");
      composition.add("ka=" + keyAgreement.role() + ":" + hex(keyAgreement.id()));
      composition.add("aead=" + hex(RegistryAlgorithms.aeadOf(suite).algId()));
      composition.add("kdf=" + hex(RegistryAlgorithms.kdfOf(suite).algId()));
      String sizes = keyValues(RegistryAlgorithms.sizesOf(suite));
      if (!sizes.isEmpty()) {
        composition.add(sizes);
      }
      rows.add(
          "suite "
              + suite.layer().name()
              + " "
              + hex(suite.id())
              + " "
              + suite.name()
              + " | "
              + composition);
    }
    SignatureScheme scheme = registry.signature();
    rows.add(
        "scheme "
            + scheme.name()
            + " | algorithms="
            + hex(scheme.algId())
            + " encoding="
            + CryptoRegistry.SIGNATURE_ENCODING_RAW);
    registry.signatureSets().values().forEach(set -> rows.add(setRow("sigset", set)));
    registry.anchorSets().values().forEach(set -> rows.add(setRow("anchorset", set)));
    return rows;
  }

  /** {@code <keyword> <name> | algorithms=0xNNNN[,0xNNNN ...] encoding=rp-sig-v1}, ascending. */
  private static String setRow(String keyword, SignatureSet set) {
    StringJoiner algorithms = new StringJoiner(",");
    set.algIds().forEach(algId -> algorithms.add(hex(algId)));
    return keyword
        + " "
        + set.name()
        + " | algorithms="
        + algorithms
        + " encoding="
        + SignatureSet.ENCODING;
  }

  /** {@code key=value} pairs in the map's order, separated by single spaces. */
  private static String keyValues(Map<String, Integer> values) {
    StringJoiner joiner = new StringJoiner(" ");
    values.forEach((name, value) -> joiner.add(name + "=" + value));
    return joiner.toString();
  }

  private static List<String> ledger() throws IOException {
    try (InputStream in =
        PublishedRowsTest.class.getResourceAsStream(CryptoRegistry.PUBLISHED_RESOURCE)) {
      assertThat(in).as("ledger " + CryptoRegistry.PUBLISHED_RESOURCE).isNotNull();
      return new String(in.readAllBytes(), StandardCharsets.UTF_8)
          .lines()
          .filter(line -> !line.isBlank() && !line.startsWith("#"))
          .toList();
    }
  }
}
