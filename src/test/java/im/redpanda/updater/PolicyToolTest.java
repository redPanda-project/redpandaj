package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyContent;
import im.redpanda.crypto.policy.PolicyDraft;
import im.redpanda.crypto.policy.PolicyEnvelope;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TestRoots;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.suite.CountingRootRegistry;
import im.redpanda.crypto.suite.E2eSuite;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootPurpose;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.StringJoiner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The operator's tool, with TEST KEYS ONLY ({@link TestRoots}, no secrets). SLH-DSA is faked in all
 * tests but {@link #signsAndFollowsWithTheRealAlgorithms()}, which signs twice.
 */
class PolicyToolTest {

  private static final long NOW = 1_800_000_000L;
  private static final Clock CLOCK = Clock.fixed(Instant.ofEpochSecond(NOW), ZoneOffset.UTC);

  private static final List<String> BASE =
      List.of("L-H1 PREFERRED", "L-H2 ACTIVE", "O-C1 PREFERRED", "O-C2 ACTIVE", "E-C1 PREFERRED");

  @TempDir Path directory;

  private final CountingRootRegistry counting = new CountingRootRegistry(true);
  private final SuiteRegistry registry = withSuites(counting, 0);

  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();

  /** The standard suites and sets over the counting root profiles, plus further LINK rows. */
  private static SuiteRegistry withSuites(CountingRootRegistry counting, int extraLinkSuites) {
    SuiteRegistry real = Protocol24Suites.registry();
    var builder =
        SuiteRegistry.builder()
            .signature(real.signature())
            .policyLimits(real.policyLimits())
            .signatureSet(real.signatureSet("S-C").orElseThrow())
            .signatureSet(real.signatureSet("S-H").orElseThrow())
            .rootProfile(counting.profile(TestRoots.TESTNET.profileId()))
            .rootProfile(counting.profile(TestRoots.PRODUCTION.profileId()));
    for (int i = 0; i <= 0xFFFF; i++) {
      AlgId algId = AlgId.of(i);
      real.algorithmName(algId).ifPresent(name -> builder.algorithm(algId, name));
    }
    for (Suite suite : real.suites()) {
      if (suite instanceof LinkSuite link) {
        builder.link(link);
      } else if (suite instanceof OnionSuite onion) {
        builder.onion(onion);
      } else {
        builder.e2e((E2eSuite) suite);
      }
    }
    LinkSuite hybrid =
        real.suites().stream()
            .filter(suite -> suite.name().equals("L-H1"))
            .map(LinkSuite.class::cast)
            .findFirst()
            .orElseThrow();
    for (int i = 1; i <= extraLinkSuites; i++) {
      builder.link(
          LinkSuite.overKem(
              SuiteId.of(0x0180 + i),
              "L-X" + i,
              hybrid.kem(),
              hybrid.aead(),
              hybrid.kdf(),
              "test row"));
    }
    return builder.build();
  }

  private int run(SuiteRegistry suites, Object... args) {
    out.reset();
    err.reset();
    String[] strings = new String[args.length];
    for (int i = 0; i < args.length; i++) {
      strings[i] = args[i].toString();
    }
    return PolicyTool.run(strings, suites, stream(out), stream(err), CLOCK);
  }

  private static PrintStream stream(ByteArrayOutputStream bytes) {
    return new PrintStream(bytes, true, StandardCharsets.UTF_8);
  }

  private String text(ByteArrayOutputStream bytes) {
    return bytes.toString(StandardCharsets.UTF_8);
  }

  private static List<String> base64Keys(TestRoots.TestRoot root) {
    return root.privateKeys().values().stream()
        .map(key -> Base64.getEncoder().encodeToString(key.bytes()))
        .toList();
  }

  private static String keyJson(int profile, List<String> keys) {
    StringJoiner quoted = new StringJoiner("\",\"", "[\"", "\"]");
    keys.forEach(quoted::add);
    return "{\"format\":\"redpanda-root-keys\",\"version\":1,\"rootProfile\":"
        + profile
        + ",\"privateKeys\":"
        + quoted
        + "}";
  }

  private Path file(String name, String content) throws IOException {
    Path file = directory.resolve(name);
    Files.writeString(file, content);
    Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
    return file;
  }

  private Path keys(TestRoots.TestRoot root) throws IOException {
    return file(
        "test-root-keys-" + root.profileId() + ".json",
        keyJson(root.profileId(), base64Keys(root)));
  }

  private static String draftJson(long epoch, List<String> rules, String... sets) {
    StringJoiner entries = new StringJoiner(",");
    for (String rule : rules) {
      String[] parts = rule.split(" ");
      entries.add("{\"suite\":\"" + parts[0] + "\",\"state\":\"" + parts[1] + "\"}");
    }
    StringJoiner names = new StringJoiner(",");
    for (String set : sets) {
      names.add("\"" + set + "\"");
    }
    return "{\"format\":\"redpanda-policy-draft\",\"version\":1,\"epoch\":"
        + epoch
        + ",\"rules\":["
        + entries
        + "],\"nodeSignatureSets\":["
        + names
        + "]}";
  }

  private static List<String> with(List<String> rules, String... changed) {
    List<String> result = new ArrayList<>(rules);
    for (String change : changed) {
      String suite = change.substring(0, change.indexOf(' ') + 1);
      result.removeIf(rule -> rule.startsWith(suite));
      result.add(change);
    }
    return result;
  }

  private int signNext(SuiteRegistry suites, String draft, Path previous, Path target)
      throws IOException {
    return run(
        suites,
        "sign",
        "--draft",
        file("draft.json", draft),
        "--keys",
        keys(TestRoots.TESTNET),
        "--previous",
        previous,
        "--out",
        target);
  }

  private Path first(SuiteRegistry suites, String draft) throws IOException {
    Path target = directory.resolve("first.bin");
    Files.deleteIfExists(target);
    int code =
        run(
            suites,
            "sign",
            "--draft",
            file("first.json", draft),
            "--keys",
            keys(TestRoots.TESTNET),
            "--first",
            "--out",
            target);
    assertThat(code).as(text(err)).isZero();
    return target;
  }

  @Test
  void theBaselineIsThatOfTheSpec() throws Exception {
    PolicyDraft draft = PolicyTool.draft("baseline");

    assertThat(draft)
        .isEqualTo(
            new PolicyDraft(
                1,
                List.of(
                    new PolicyDraft.Rule("L-H1", "PREFERRED", 0),
                    new PolicyDraft.Rule("L-H2", "ACTIVE", 0),
                    new PolicyDraft.Rule("O-C1", "PREFERRED", 0),
                    new PolicyDraft.Rule("O-C2", "ACTIVE", 0),
                    new PolicyDraft.Rule("E-C1", "PREFERRED", 0)),
                List.of("S-H")));
  }

  @Test
  void theSignedBaselineYieldsTheseStatesAtAReceiver() throws Exception {
    Path target = directory.resolve("baseline.bin");
    int code =
        run(
            registry,
            "sign",
            "--draft",
            "baseline",
            "--keys",
            keys(TestRoots.TESTNET),
            "--first",
            "--out",
            target);
    assertThat(code).as(text(err)).isZero();
    assertThat(text(err)).isEmpty();
    byte[] signed = Files.readAllBytes(target);

    PolicyService service =
        new PolicyService(
            registry,
            new TrustedRoot(
                RootProfile.of(
                    registry, TestRoots.TESTNET.profileId(), TestRoots.TESTNET.encodedPublicKeys()),
                1,
                signed),
            new MemoryPolicyStore());

    assertThat(service.epoch()).isEqualTo(1);
    assertThat(service.preferenceOrder(Layer.LINK))
        .containsExactly(SuiteId.of(0x0111), SuiteId.of(0x0112));
    assertThat(service.preferenceOrder(Layer.ONION))
        .containsExactly(SuiteId.of(0x0201), SuiteId.of(0x0202));
    assertThat(service.preferenceOrder(Layer.E2E)).containsExactly(SuiteId.of(0x0301));
    assertThat(service.stateOf(SuiteId.of(0x0111))).isEqualTo(SuiteState.PREFERRED);
    assertThat(service.stateOf(SuiteId.of(0x0112))).isEqualTo(SuiteState.ACTIVE);
    assertThat(service.stateOf(SuiteId.of(0x0202))).isEqualTo(SuiteState.ACTIVE);
    assertThat(service.stateOf(SuiteId.of(0x0100))).isEqualTo(SuiteState.FORBIDDEN);
    assertThat(service.acceptsSigSet(List.of(AlgId.of(0x0201), AlgId.of(0x0203)))).isTrue();
    assertThat(service.acceptsSigSet(List.of(AlgId.of(0x0201)))).isFalse();
    assertThat(PolicyContent.decode(registry, PolicyEnvelope.decode(registry, signed).policy()))
        .extracting(PolicyContent::issuedAt)
        .isEqualTo(NOW);
  }

  @Test
  void signsAndFollowsWithTheRealAlgorithms() throws Exception {
    SuiteRegistry real = Protocol24Suites.registry();
    Path one = first(real, draftJson(1, BASE, "S-H"));
    Path two = directory.resolve("two.bin");

    assertThat(signNext(real, draftJson(2, BASE, "S-H"), one, two)).as(text(err)).isZero();

    PolicyEnvelope envelope = PolicyEnvelope.decode(real, Files.readAllBytes(two));
    assertThat(
            TestRoots.TESTNET
                .profile()
                .verify(RootPurpose.POLICY, envelope.policy(), envelope.rootSigs()))
        .isTrue();
  }

  @Test
  void showListsThePolicyAndChecksItAgainstKeys() throws Exception {
    Path policy = first(registry, draftJson(7, BASE, "S-H", "S-C"));

    assertThat(run(registry, "show", "--policy", policy)).isZero();
    assertThat(text(out))
        .contains(
            "root profile: 32769 (root-testnet)",
            "epoch: 7",
            "issued at (unix seconds): " + NOW,
            "  L-H1 PREFERRED",
            "  O-C2 ACTIVE",
            "  S-H",
            "  S-C",
            "root signatures: not checked");

    assertThat(run(registry, "show", "--policy", policy, "--keys", keys(TestRoots.TESTNET)))
        .isZero();
    assertThat(text(out)).contains("root signatures: valid");

    assertThat(run(registry, "show", "--policy", policy, "--keys", keys(TestRoots.PRODUCTION)))
        .isEqualTo(1);
    assertThat(text(out)).contains("root signatures: INVALID");
  }

  @Test
  void anExistingOutputFileIsNeverOverwritten() throws Exception {
    Path target = file("taken.bin", "keep");

    int code =
        run(
            registry,
            "sign",
            "--draft",
            "baseline",
            "--keys",
            keys(TestRoots.TESTNET),
            "--first",
            "--out",
            target);

    assertThat(code).isEqualTo(1);
    assertThat(text(err)).contains("not overwritten");
    assertThat(Files.readString(target)).isEqualTo("keep");
    assertThat(counting.signed).isEmpty();
  }

  private void assertRefused(Path previous, String draft, String message) throws IOException {
    assertRefused(registry, previous, draft, message);
  }

  private void assertRefused(SuiteRegistry suites, Path previous, String draft, String message)
      throws IOException {
    Path target = directory.resolve("refused.bin");
    int signed = counting.signed.size();

    assertThat(signNext(suites, draft, previous, target)).as(message).isEqualTo(1);

    assertThat(text(err)).contains(message);
    assertThat(target).doesNotExist();
    assertThat(counting.signed).as("nothing was signed").hasSize(signed);
  }

  @Test
  void theEpochMustRise() throws Exception {
    Path previous = first(registry, draftJson(5, BASE, "S-H"));

    assertRefused(previous, draftJson(5, BASE, "S-H"), "epoch must be higher");
    assertRefused(previous, draftJson(4, BASE, "S-H"), "epoch must be higher");
    assertRefused(previous, draftJson(0, BASE, "S-H"), "epoch must be at least 1");
  }

  @Test
  void aSuiteBecomesPreferredOnlyAfterBeingOffered() throws Exception {
    for (String before : List.of("SUNSET", "FORBIDDEN", "EXPERIMENTAL")) {
      Path previous = first(registry, draftJson(1, with(BASE, "L-H2 " + before), "S-H"));

      assertRefused(
          previous,
          draftJson(2, with(BASE, "L-H2 PREFERRED"), "S-H"),
          "L-H2 becomes PREFERRED but was not ACTIVE or PREFERRED");
    }
    Path active = first(registry, draftJson(1, BASE, "S-H"));
    assertThat(
            signNext(
                registry,
                draftJson(2, with(BASE, "L-H2 PREFERRED", "L-H1 SUNSET"), "S-H"),
                active,
                directory.resolve("switched.bin")))
        .as(text(err))
        .isZero();
  }

  @Test
  void eachLayerOffersOneToThreeSuites() throws Exception {
    SuiteRegistry wide = withSuites(counting, 2);
    List<String> three = with(BASE, "L-X1 ACTIVE", "L-X2 SUNSET");
    Path previous = first(wide, draftJson(1, three, "S-H"));

    assertRefused(
        wide,
        previous,
        draftJson(2, with(BASE, "L-X1 ACTIVE", "L-X2 ACTIVE"), "S-H"),
        "more than 3 LINK suites");
    assertRefused(
        wide,
        previous,
        draftJson(2, with(three, "O-C1 SUNSET", "O-C2 EXPERIMENTAL"), "S-H"),
        "no ONION suite is PREFERRED or ACTIVE");
    assertRefused(
        wide,
        previous,
        draftJson(2, with(three, "E-C1 SUNSET"), "S-H"),
        "no E2E suite is PREFERRED or ACTIVE");
  }

  @Test
  void noShippedE2eSuiteIsForbidden() throws Exception {
    Path previous = first(registry, draftJson(1, BASE, "S-H"));

    assertRefused(
        previous,
        draftJson(2, with(BASE, "E-C1 FORBIDDEN"), "S-H"),
        "E2E suite E-C1 must not be FORBIDDEN");
  }

  @Test
  void namesAreResolvedOrRefused() throws Exception {
    Path previous = first(registry, draftJson(1, BASE, "S-H"));

    assertRefused(previous, draftJson(2, with(BASE, "L-Z9 ACTIVE"), "S-H"), "unknown suite 'L-Z9'");
    List<String> twice = new ArrayList<>(BASE);
    twice.add("L-H1 ACTIVE");
    assertRefused(previous, draftJson(2, twice, "S-H"), "suite named twice: 'L-H1'");
    assertRefused(previous, draftJson(2, BASE.subList(0, 4), "S-H"), "no rule for suite 'E-C1'");
    assertRefused(
        previous,
        draftJson(2, with(BASE, "L-H1 PREFERED"), "S-H"),
        "missing or unknown state of suite 'L-H1'");
    assertRefused(previous, draftJson(2, with(BASE, "L-P23 SUNSET"), "S-H"), "protocol 23 link");
    assertRefused(previous, draftJson(2, BASE, "S-X"), "unknown signature set 'S-X'");
    assertRefused(previous, draftJson(2, BASE, "S-H", "S-H"), "signature set named twice");
    assertRefused(previous, draftJson(2, BASE), "no signature set");
    assertRefused(
        previous,
        draftJson(2, BASE, "S-H").replace("\"epoch\":2", "\"epoch\":2.5"),
        "cannot read the draft");
    assertRefused(
        previous,
        draftJson(2, BASE, "S-H").replace("\"epoch\":2", "\"epoch\":18446744073709551618"),
        "cannot read the draft");
    assertRefused(
        previous,
        draftJson(2, BASE, "S-H").replace("\"epoch\":2", "\"epoch\":2,\"sunset\":1"),
        "cannot read the draft");
  }

  @Test
  void thePreviousPolicyMustBeOfTheSameRoot() throws Exception {
    Path previous = first(registry, draftJson(1, BASE, "S-H"));
    byte[] tampered = Files.readAllBytes(previous);
    tampered[tampered.length - 1] ^= 1;
    Path broken = directory.resolve("tampered.bin");
    Files.write(broken, tampered);

    assertRefused(broken, draftJson(2, BASE, "S-H"), "not signed by this root");

    Path other = directory.resolve("other.bin");
    assertThat(
            run(
                registry,
                "sign",
                "--draft",
                "baseline",
                "--keys",
                keys(TestRoots.PRODUCTION),
                "--first",
                "--out",
                other))
        .isZero();
    assertRefused(other, draftJson(2, BASE, "S-H"), "not signed by this root");
    assertRefused(file("junk.bin", "junk"), draftJson(2, BASE, "S-H"), "not a signed policy");
  }

  @Test
  void experimentalIsWarnedAboutOutsideATestnet() throws Exception {
    String draft = draftJson(1, with(BASE, "L-H2 EXPERIMENTAL"), "S-H");

    first(registry, draft);
    assertThat(text(err)).isEmpty();

    assertThat(
            run(
                registry,
                "sign",
                "--draft",
                file("experimental.json", draft),
                "--keys",
                keys(TestRoots.PRODUCTION),
                "--first",
                "--out",
                directory.resolve("production.bin")))
        .isZero();
    assertThat(text(err)).contains("warning: EXPERIMENTAL");
  }

  @Test
  void aKeyFileOthersCanReadIsWarnedAbout() throws Exception {
    Path policy = first(registry, draftJson(1, BASE, "S-H"));
    Path keys = keys(TestRoots.TESTNET);
    for (String permissions : List.of("rw-r-----", "rw----r--")) {
      Files.setPosixFilePermissions(keys, PosixFilePermissions.fromString(permissions));

      assertThat(run(registry, "show", "--policy", policy, "--keys", keys)).isZero();

      assertThat(text(err)).contains("readable by others");
    }
  }

  /** Every way to write a part of a key that could show up somewhere. */
  private static List<String> traces(TestRoots.TestRoot root) {
    List<String> traces = new ArrayList<>();
    for (PrivateKey key : root.privateKeys().values()) {
      byte[] bytes = key.bytes();
      String base64 = Base64.getEncoder().encodeToString(bytes);
      String hex = HexFormat.of().formatHex(bytes);
      for (int i = 0; i + 12 <= base64.length(); i += 4) {
        traces.add(base64.substring(i, i + 12));
      }
      for (int i = 0; i + 16 <= hex.length(); i += 2) {
        traces.add(hex.substring(i, i + 16));
        traces.add(hex.substring(i, i + 16).toUpperCase(java.util.Locale.ROOT));
      }
      for (int i = 0; i + 8 <= bytes.length; i++) {
        traces.add(new String(bytes, i, 8, StandardCharsets.ISO_8859_1));
        traces.add(new String(bytes, i, 8, StandardCharsets.UTF_8));
        StringJoiner list = new StringJoiner(", ");
        for (int j = i; j < i + 4; j++) {
          list.add(Byte.toString(bytes[j]));
        }
        traces.add(list.toString());
      }
    }
    return traces;
  }

  private void assertNoKeyIn(String text) {
    assertThat(traces(TestRoots.TESTNET)).noneMatch(text::contains);
  }

  @Test
  void noOutputCarriesAPartOfAPrivateKey() throws Exception {
    Path policy = first(registry, draftJson(1, BASE, "S-H"));
    assertNoKeyIn(text(out) + text(err));
    List<String> keys = base64Keys(TestRoots.TESTNET);
    String good = keyJson(TestRoots.TESTNET.profileId(), keys);
    String first = keys.get(0);
    List<String> broken =
        List.of(
            good.substring(0, good.length() - 1),
            good.substring(0, good.indexOf(first) + 20),
            good.replace("[\"", "[").replace("\"]", "]"),
            good.replace("\",\"", "\" \""),
            good.replace(first, first + "!"),
            good.replace("\"redpanda-root-keys\"", "\"" + first + "\""),
            good.replace("\"version\":1", "\"version\":\"" + first + "\""),
            good.replace("\"rootProfile\":32769", "\"rootProfile\":\"" + first + "\""),
            good.replace("\"rootProfile\":32769", "\"rootProfile\":7"),
            good.replace("\"privateKeys\":[", "\"privateKeys\":[null,"),
            good.replace("\"privateKeys\"", "\"keys\""),
            keyJson(TestRoots.TESTNET.profileId(), keys.reversed()),
            keyJson(TestRoots.TESTNET.profileId(), List.of(first)),
            keyJson(TestRoots.TESTNET.profileId(), List.of(first, first)),
            first,
            "[\"" + first + "\"]");
    for (int i = 0; i < broken.size(); i++) {
      Path file = file("broken.json", broken.get(i));

      int code = run(registry, "show", "--policy", policy, "--keys", file);

      assertThat(code).as("case " + i).isEqualTo(1);
      assertThat(text(err)).as("case " + i).startsWith("error: ");
      assertNoKeyIn(text(out) + text(err));
      // a key file handed in where the draft belongs
      assertThat(
              run(
                  registry,
                  "sign",
                  "--draft",
                  file,
                  "--keys",
                  file,
                  "--first",
                  "--out",
                  directory.resolve("never.bin")))
          .isEqualTo(1);
      assertNoKeyIn(text(out) + text(err));
    }
    // a key where a name belongs
    Path draft = file("key-as-name.json", draftJson(1, BASE, first));
    assertThat(
            run(
                registry,
                "sign",
                "--draft",
                draft,
                "--keys",
                keys(TestRoots.TESTNET),
                "--first",
                "--out",
                directory.resolve("never.bin")))
        .isEqualTo(1);
    assertNoKeyIn(text(out) + text(err));
  }

  @Test
  void noExceptionOfTheSigningRulesCarriesAPartOfAPrivateKey() {
    List<byte[]> keys =
        TestRoots.TESTNET.privateKeys().values().stream().map(PrivateKey::bytes).toList();
    byte[] shortened = java.util.Arrays.copyOf(keys.get(1), keys.get(1).length - 1);
    for (List<byte[]> wrong :
        List.of(keys.reversed(), List.of(keys.get(0), shortened), keys.subList(0, 1))) {
      assertThatThrownBy(
              () ->
                  PolicySigning.sign(
                      registry,
                      TestRoots.TESTNET.profileId(),
                      wrong,
                      PolicyTool.draft("baseline"),
                      NOW,
                      Optional.empty()))
          .isInstanceOf(IllegalArgumentException.class)
          .satisfies(
              e -> {
                StringWriter trace = new StringWriter();
                e.printStackTrace(new PrintWriter(trace));
                assertNoKeyIn(trace.toString());
                assertThat(e).hasNoCause();
              });
    }
  }

  @Test
  void aWrongCallExitsWithTwoAndRepeatsNothing() throws Exception {
    String key = base64Keys(TestRoots.TESTNET).get(0);
    List<Object[]> calls =
        List.of(
            new Object[] {},
            new Object[] {"generate"},
            new Object[] {"show"},
            new Object[] {"show", "--policy"},
            new Object[] {"show", key},
            new Object[] {"show", "--policy", "a", "--root", "b"},
            new Object[] {"show", "--policy", "a", "--policy", "a"},
            new Object[] {"sign", "--draft", "baseline", "--keys", "k", "--out", "o"},
            new Object[] {
              "sign",
              "--draft",
              "baseline",
              "--keys",
              "k",
              "--first",
              "--previous",
              "p",
              "--out",
              "o"
            },
            new Object[] {"sign", "--draft", "baseline", "--keys", "k", "--first", "--x", key});
    for (Object[] call : calls) {
      assertThat(run(registry, call)).isEqualTo(2);
      assertThat(text(err)).startsWith("usage:").doesNotContain(key);
    }
  }

  @Test
  void aMissingFileIsNamed() {
    File missing = directory.resolve("missing.bin").toFile();

    assertThat(run(registry, "show", "--policy", missing)).isEqualTo(1);
    assertThat(text(err)).contains("missing.bin", "NoSuchFileException");
  }
}
