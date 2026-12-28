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
import java.io.IOException;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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

  private static String keyJson(int profile, List<String> privateKeys, List<String> publicKeys) {
    return "{\"format\":\"redpanda-root-keys\",\"version\":1,\"rootProfile\":"
        + profile
        + ",\"privateKeys\":"
        + jsonList(privateKeys)
        + ",\"publicKeys\":"
        + jsonList(publicKeys)
        + "}";
  }

  private Path file(String name, String content) throws IOException {
    Path file = directory.resolve(name);
    Files.writeString(file, content);
    Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
    return file;
  }

  private Path keys(TestRoots.TestRoot root) throws IOException {
    return file("test-root-keys-" + root.profileId() + ".json", keyJson(root, base64Keys(root)));
  }

  private static List<String> base64PublicKeys(TestRoots.TestRoot root) {
    return root.encodedPublicKeys().stream()
        .map(key -> Base64.getEncoder().encodeToString(key))
        .toList();
  }

  private static String keyJson(TestRoots.TestRoot root, List<String> privateKeys) {
    return keyJson(root.profileId(), privateKeys, base64PublicKeys(root));
  }

  private static String rootJson(TestRoots.TestRoot root, List<String> publicKeys) {
    return rootJson(root, publicKeys, 1);
  }

  private static String rootJson(
      TestRoots.TestRoot root, List<String> publicKeys, long minPolicyEpoch) {
    return "{\"format\":\"redpanda-policy-root\",\"version\":1,\"rootProfile\":"
        + root.profileId()
        + ",\"minPolicyEpoch\":"
        + minPolicyEpoch
        + ",\"publicKeys\":"
        + jsonList(publicKeys)
        + "}";
  }

  /** The name the tool gives the log of these keys, without the ending. */
  private static String logName(TestRoots.TestRoot root) {
    try {
      MessageDigest sha = MessageDigest.getInstance("SHA-256");
      root.encodedPublicKeys().forEach(sha::update);
      return "policy-log-" + root.profileId() + "-" + HexFormat.of().formatHex(sha.digest(), 0, 8);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private Path recordOf(TestRoots.TestRoot root) throws IOException {
    return directory.toRealPath().resolve(logName(root) + ".bin");
  }

  /** As if the test root had never signed. */
  private void forget(TestRoots.TestRoot root) throws IOException {
    Files.deleteIfExists(recordOf(root));
  }

  private static String jsonList(List<String> values) {
    StringJoiner quoted = new StringJoiner("\",\"", "[\"", "\"]");
    values.forEach(quoted::add);
    return quoted.toString();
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
    forget(TestRoots.TESTNET);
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
    assertThat(text(err)).startsWith("warning: no policy is recorded");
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
    Path policy = directory.resolve("shown.bin");
    assertThat(
            signWithRecord(
                draftJson(7, BASE, "S-H", "S-C"), policy, "--first", "--allow-reserve-set"))
        .as(text(err))
        .isZero();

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

    TestRoots.TestRoot root = TestRoots.TESTNET;
    Path own = file("root.json", rootJson(root, base64PublicKeys(root)));
    assertThat(run(registry, "show", "--policy", policy, "--root", own)).as(text(err)).isZero();
    assertThat(text(out)).contains("root signatures: valid");

    Path other = file("other-root.json", rootJson(root, base64PublicKeys(TestRoots.PRODUCTION)));
    assertThat(run(registry, "show", "--policy", policy, "--root", other)).isEqualTo(1);
    assertThat(text(out)).contains("root signatures: INVALID");

    assertThat(run(registry, "show", "--policy", policy, "--root", keys(root))).isEqualTo(1);
    assertThat(text(err)).contains("cannot read the file given with --root");
    assertNoKeyIn(text(out) + text(err));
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

    String sameEpoch = draftJson(5, with(BASE, "L-H2 SUNSET"), "S-H");
    assertRefused(previous, sameEpoch, "epoch must be higher");
    assertRefused(previous, draftJson(4, BASE, "S-H"), "epoch must be higher");
    assertRefused(previous, draftJson(0, BASE, "S-H"), "epoch must be at least 1");
    // the same without a record
    forget(TestRoots.TESTNET);
    assertRefused(previous, sameEpoch, "epoch must be higher");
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
    // a testnet root offers experimental suites as well
    assertRefused(
        wide,
        previous,
        draftJson(2, with(BASE, "L-X1 ACTIVE", "L-X2 EXPERIMENTAL"), "S-H"),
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
    forget(TestRoots.TESTNET);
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
    assertThat(text(err)).doesNotContain("EXPERIMENTAL");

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

      signNext(keys, policy);

      assertThat(text(err)).contains("readable by others");
    }
  }

  /** A run that signs nothing new, with the key file as it is. */
  private void signNext(Path keys, Path previous) {
    run(
        registry,
        "sign",
        "--draft",
        "baseline",
        "--keys",
        keys,
        "--previous",
        previous,
        "--out",
        directory.resolve("warned-" + System.nanoTime() + ".bin"));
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
    forget(TestRoots.TESTNET);
    List<String> keys = base64Keys(TestRoots.TESTNET);
    String good = keyJson(TestRoots.TESTNET, keys);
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
            good.replace("\"rootProfile\":32769", "\"rootProfile\":32769.9"),
            good.replace("\"rootProfile\":32769", "\"rootProfile\":18446744073709584385"),
            good.replace("\"rootProfile\":32769", "\"rootProfile\":4294999297"),
            good.replace("\"version\":1", "\"version\":1.5"),
            good.replace("\"privateKeys\":[", "\"privateKeys\":[null,"),
            good.replace("\"privateKeys\"", "\"keys\""),
            good.replace("\"version\":1", "\"version\":1,\"note\":1"),
            good.replace("\"version\":1", "\"version\":1,\"rootProfile\":32769"),
            keyJson(TestRoots.TESTNET, keys.reversed()),
            keyJson(TestRoots.TESTNET, List.of(first)),
            keyJson(TestRoots.TESTNET, List.of(first, first)),
            first,
            "[\"" + first + "\"]");
    for (int i = 0; i < broken.size(); i++) {
      Path file = file("broken.json", broken.get(i));

      int code =
          run(
              registry,
              "sign",
              "--draft",
              "baseline",
              "--keys",
              file,
              "--first",
              "--out",
              directory.resolve("never.bin"));

      assertThat(code).as("case " + i).isEqualTo(1);
      assertThat(text(err)).as("case " + i).contains("error: ");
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
    assertThat(directory.resolve("never.bin")).doesNotExist();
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
                      new PolicySigning.RootKeys(
                          TestRoots.TESTNET.profileId(),
                          wrong,
                          TestRoots.TESTNET.encodedPublicKeys()),
                      new PolicySigning.Request(
                          PolicyTool.draft("baseline"),
                          NOW,
                          Optional.empty(),
                          Optional.empty(),
                          Optional.empty(),
                          true,
                          PolicyTool.draft("baseline"),
                          0,
                          false,
                          false)))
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
            new Object[] {"show", "--policy", "a", "--keys", "b"},
            new Object[] {"show", "--policy", "a", "--policy", "a"},
            new Object[] {"sign", "--draft", "baseline", "--keys", "k", "--first"},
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
            new Object[] {"sign", "--draft", "baseline", "--keys", "k", "--first", "--x", key},
            new Object[] {
              "sign", "--draft", "baseline", "--keys", "k", "--out", "o", "--previous-root", "r"
            },
            new Object[] {
              "show", "--policy", "a", "--log", "b",
            });
    for (Object[] call : calls) {
      assertThat(run(registry, call)).isEqualTo(2);
      assertThat(text(err)).startsWith("usage:").doesNotContain(key);
    }
  }

  @Test
  void aValueGivenInTheWrongPlaceIsNotRepeated() throws Exception {
    String key = base64Keys(TestRoots.TESTNET).get(0);
    Path policy = first(registry, draftJson(1, BASE, "S-H"));
    Path keys = keys(TestRoots.TESTNET);
    String target = directory.resolve("never.bin").toString();
    List<Object[]> calls =
        List.of(
            new Object[] {"sign", "--draft", "baseline", "--keys", key, "--out", target},
            new Object[] {"sign", "--draft", key, "--keys", keys, "--out", target},
            new Object[] {
              "sign", "--draft", "baseline", "--keys", keys, "--previous", key, "--out", target
            },
            new Object[] {"sign", "--draft", "baseline", "--keys", keys, "--out", "no/" + key},
            new Object[] {"show", "--policy", key},
            new Object[] {"show", "--policy", policy, "--root", key},
            new Object[] {"show", "--policy", "a\0" + key},
            new Object[] {
              "sign", "--draft", "baseline", "--keys", keys, "--out", target, "--root", key
            },
            new Object[] {
              "sign", "--draft", "baseline", "--keys", keys, "--out", target, "--log", "no/" + key
            },
            new Object[] {
              "sign",
              "--draft",
              "baseline",
              "--keys",
              keys,
              "--out",
              target,
              "--previous",
              policy,
              "--previous-root",
              key
            });
    for (Object[] call : calls) {
      assertThat(run(registry, call)).isEqualTo(1);
      assertThat(text(err)).contains("error: ", "--");
      assertNoKeyIn(text(out) + text(err));
    }
    assertThat(run(registry, "show", "--policy", "missing.bin")).isEqualTo(1);
    assertThat(text(err))
        .contains("cannot read the file given with --policy", "NoSuchFileException")
        .doesNotContain("missing.bin");
  }

  private int signWithRecord(String draft, Path target, String... more) throws IOException {
    List<Object> args =
        new ArrayList<>(
            List.of(
                "sign",
                "--draft",
                file("draft.json", draft),
                "--keys",
                keys(TestRoots.TESTNET),
                "--out",
                target));
    args.addAll(List.of(more));
    return run(registry, args.toArray());
  }

  @Test
  void aRepeatedRunHandsOutTheRecordedBytes() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path two = directory.resolve("two.bin");
    assertThat(signNext(registry, draftJson(2, BASE, "S-H"), one, two)).as(text(err)).isZero();
    assertThat(recordOf(TestRoots.TESTNET)).hasSameBinaryContentAs(two);
    int signed = counting.signed.size();
    Clock later = Clock.offset(CLOCK, java.time.Duration.ofHours(1));

    int i = 0;
    for (List<String> before :
        List.of(List.of("--first"), List.of("--previous", one.toString()), List.<String>of())) {
      Path again = directory.resolve("again-" + i++ + ".bin");
      List<String> args =
          new ArrayList<>(
              List.of(
                  "sign",
                  "--draft",
                  file("draft.json", draftJson(2, BASE, "S-H")).toString(),
                  "--keys",
                  keys(TestRoots.TESTNET).toString(),
                  "--out",
                  again.toString()));
      args.addAll(before);
      out.reset();
      assertThat(
              PolicyTool.run(
                  args.toArray(String[]::new), registry, stream(out), stream(err), later))
          .as(text(err))
          .isZero();
      assertThat(text(out)).contains("already signed");
      assertThat(again).hasSameBinaryContentAs(two);
    }
    assertThat(counting.signed).hasSize(signed);
  }

  @Test
  void theRecordIsThePredecessor() throws Exception {
    first(registry, draftJson(5, BASE, "S-H"));
    Path two = directory.resolve("two.bin");
    assertThat(signWithRecord(draftJson(6, BASE, "S-H"), two)).as(text(err)).isZero();
    assertThat(text(err))
        .doesNotContain("no policy is recorded")
        .contains("checked against the recorded policy of epoch 5; it must have been distributed");
    Path never = directory.resolve("never.bin");

    assertThat(signWithRecord(draftJson(7, BASE, "S-H"), never, "--first")).isEqualTo(1);
    assertThat(text(err)).contains("--first is refused", "epoch 6");
    for (String draft :
        List.of(
            draftJson(6, with(BASE, "L-H2 SUNSET"), "S-H"),
            draftJson(5, BASE, "S-H"),
            draftJson(4, BASE, "S-H"))) {
      assertThat(signWithRecord(draft, never)).isEqualTo(1);
      assertThat(text(err)).contains("epoch must be higher");
    }
    assertThat(never).doesNotExist();
    assertThat(signWithRecord(draftJson(7, BASE, "S-H"), never, "--previous", two.toString()))
        .as(text(err))
        .isZero();
    assertThat(text(err)).doesNotContain("distributed");
  }

  private int signWith(Path keyFile, String draft, Path target, String... more) throws IOException {
    List<Object> args =
        new ArrayList<>(
            List.of(
                "sign", "--draft", file("draft.json", draft), "--keys", keyFile, "--out", target));
    args.addAll(List.of(more));
    return run(registry, args.toArray());
  }

  private void assertSecondFirstRefused(Path keyFile, String... more) throws IOException {
    Path never = directory.resolve("never.bin");
    List<String> options = new ArrayList<>(List.of("--first"));
    options.addAll(List.of(more));
    int signed = counting.signed.size();

    assertThat(
            signWith(
                keyFile,
                draftJson(1, with(BASE, "L-H2 SUNSET"), "S-H"),
                never,
                options.toArray(String[]::new)))
        .isEqualTo(1);

    assertThat(text(err)).contains("--first is refused");
    assertThat(never).doesNotExist();
    assertThat(counting.signed).hasSize(signed);
  }

  @Test
  void theLogFollowsTheKeysNotTheFileName() throws Exception {
    Path keys = keys(TestRoots.TESTNET);
    assertThat(signWith(keys, draftJson(1, BASE, "S-H"), directory.resolve("one.bin"), "--first"))
        .as(text(err))
        .isZero();
    assertThat(recordOf(TestRoots.TESTNET)).exists();

    Path renamed = Files.move(keys, directory.resolve("kk.json"));
    assertSecondFirstRefused(renamed);
    Path linked = Files.createLink(directory.resolve("linked.json"), renamed);
    assertSecondFirstRefused(linked);
    Path copied = Files.copy(renamed, directory.resolve("copy.json"));
    assertSecondFirstRefused(copied);

    Path never = directory.resolve("never.bin");
    assertThat(signWith(renamed, draftJson(2, BASE, "S-H"), never)).as(text(err)).isZero();
  }

  @Test
  void aLogDirectoryHoldsForKeyFilesAnywhere() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path elsewhere = Files.createDirectory(directory.resolve("elsewhere"));
    Path keys = keys(TestRoots.TESTNET);
    assertThat(
            signWith(
                keys,
                draftJson(1, BASE, "S-H"),
                directory.resolve("one.bin"),
                "--first",
                "--log",
                log.toString()))
        .as(text(err))
        .isZero();
    assertThat(log.resolve(logName(TestRoots.TESTNET) + ".bin"))
        .hasSameBinaryContentAs(directory.resolve("one.bin"));
    assertThat(log.resolve(logName(TestRoots.TESTNET) + ".lock")).exists();
    assertThat(recordOf(TestRoots.TESTNET)).doesNotExist();

    Path linked = Files.createLink(elsewhere.resolve("k.json"), keys);
    assertSecondFirstRefused(linked, "--log", log.toString());

    Path never = directory.resolve("never.bin");
    assertThat(signWith(linked, draftJson(2, BASE, "S-H"), never)).isEqualTo(1);
    assertThat(text(err)).containsSubsequence("restore their log", "--previous or --first");
    assertThat(
            signWith(
                keys,
                draftJson(2, BASE, "S-H"),
                never,
                "--log",
                directory.resolve("missing").toString()))
        .isEqualTo(1);
    assertThat(text(err)).contains("cannot lock the log");
    assertThat(never).doesNotExist();
  }

  private Path keysIn(Path where) throws IOException {
    Path keys = Files.copy(keys(TestRoots.TESTNET), where.resolve("test-root-keys.json"));
    Files.setPosixFilePermissions(keys, PosixFilePermissions.fromString("rw-------"));
    return keys;
  }

  @Test
  void aLogBesideTheKeysCountsAlsoWithALogDirectory() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path logged = log.resolve(logName(TestRoots.TESTNET) + ".bin");
    Path keys = keys(TestRoots.TESTNET);
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path beside = recordOf(TestRoots.TESTNET);

    // the record beside the keys is found, although --log holds none yet
    assertSecondFirstRefused(keys, "--log", log.toString());
    assertThat(logged).doesNotExist();

    Path two = directory.resolve("two.bin");
    assertThat(signWith(keys, draftJson(2, BASE, "S-H"), two, "--log", log.toString()))
        .as(text(err))
        .isZero();
    assertThat(logged).hasSameBinaryContentAs(two);
    assertThat(beside).hasSameBinaryContentAs(two);

    // the higher epoch counts, whichever log holds it
    Files.copy(one, beside, StandardCopyOption.REPLACE_EXISTING);
    Path never = directory.resolve("never.bin");
    String other = draftJson(2, with(BASE, "L-H2 SUNSET"), "S-H");
    assertThat(signWith(keys, other, never, "--log", log.toString())).isEqualTo(1);
    assertThat(text(err)).contains("epoch must be higher", "2");
    Files.copy(one, logged, StandardCopyOption.REPLACE_EXISTING);
    Files.copy(two, beside, StandardCopyOption.REPLACE_EXISTING);
    assertThat(signWith(keys, other, never, "--log", log.toString())).isEqualTo(1);
    assertThat(text(err)).contains("epoch must be higher", "2");
    // a repeated run brings the older one up to date
    Path again = directory.resolve("again.bin");
    assertThat(signWith(keys, draftJson(2, BASE, "S-H"), again, "--log", log.toString()))
        .as(text(err))
        .isZero();
    assertThat(again).hasSameBinaryContentAs(two);
    assertThat(logged).hasSameBinaryContentAs(two);
    assertThat(never).doesNotExist();
  }

  @Test
  void twoDifferentPoliciesOfAnEpochInTheTwoLogsStopTheRun() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path keys = keys(TestRoots.TESTNET);
    first(registry, draftJson(1, BASE, "S-H"));
    Path beside = recordOf(TestRoots.TESTNET);
    byte[] one = Files.readAllBytes(beside);
    first(registry, draftJson(1, with(BASE, "L-H2 SUNSET"), "S-H"));
    Files.move(beside, log.resolve(beside.getFileName()));
    Files.write(beside, one);
    Path never = directory.resolve("never.bin");
    int signed = counting.signed.size();

    assertThat(signWith(keys, draftJson(2, BASE, "S-H"), never, "--log", log.toString()))
        .isEqualTo(1);

    assertThat(text(err)).contains("two different policies of epoch 1");
    assertThat(never).doesNotExist();
    assertThat(counting.signed).hasSize(signed);
    assertThat(beside).hasBinaryContent(one);
  }

  @Test
  void nothingIsRecordedIfTheLogBesideTheKeysCannotBeWritten() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path logged = log.resolve(logName(TestRoots.TESTNET) + ".bin");
    Path keys = keys(TestRoots.TESTNET);
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path beside = recordOf(TestRoots.TESTNET);
    // a link is read, but never replaced
    Files.delete(beside);
    Files.createSymbolicLink(beside, one);
    Path never = directory.resolve("never.bin");

    assertThat(signWith(keys, draftJson(2, BASE, "S-H"), never, "--log", log.toString()))
        .isEqualTo(1);

    assertThat(text(err)).contains("cannot write the record of these keys");
    assertThat(logged).doesNotExist();
    assertThat(never).doesNotExist();
  }

  @Test
  void aRunWithALogDirectoryHoldsTheLockBesideTheKeysToo() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path keys = keys(TestRoots.TESTNET);
    Path lock = directory.resolve(logName(TestRoots.TESTNET) + ".lock");
    Path never = directory.resolve("never.bin");
    try (FileChannel channel =
            FileChannel.open(lock, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        FileLock held = channel.lock()) {
      assertThat(
              signWith(keys, draftJson(1, BASE, "S-H"), never, "--first", "--log", log.toString()))
          .isEqualTo(1);
    }
    assertThat(text(err)).contains("another run is signing");
    assertThat(never).doesNotExist();

    // the key directory given as --log is one log, not two
    assertThat(
            signWith(
                keys,
                draftJson(1, BASE, "S-H"),
                never,
                "--first",
                "--log",
                directory.resolve("log/..").toString()))
        .as(text(err))
        .isZero();
  }

  @Test
  void aKeyDirectoryThatCannotBeWrittenNeedsNoLockWithALogDirectory() throws Exception {
    Path log = Files.createDirectory(directory.resolve("log"));
    Path vault = Files.createDirectory(directory.resolve("vault"));
    Path keys = keysIn(vault);
    Files.setPosixFilePermissions(vault, PosixFilePermissions.fromString("r-x------"));
    try {
      assertThat(
              signWith(
                  keys,
                  draftJson(1, BASE, "S-H"),
                  directory.resolve("one.bin"),
                  "--first",
                  "--log",
                  log.toString()))
          .as(text(err))
          .isZero();
    } finally {
      Files.setPosixFilePermissions(vault, PosixFilePermissions.fromString("rwx------"));
    }
  }

  @Test
  void aSymbolicLinkFromElsewhereFindsTheLog() throws Exception {
    Path keys = keys(TestRoots.TESTNET);
    first(registry, draftJson(1, BASE, "S-H"));
    Path elsewhere = Files.createDirectory(directory.resolve("elsewhere"));

    assertSecondFirstRefused(Files.createSymbolicLink(elsewhere.resolve("k.json"), keys));
  }

  @Test
  void aDamagedKeyFileLeavesNoLockBehind() throws Exception {
    TestRoots.TestRoot root = TestRoots.TESTNET;
    Path damaged =
        file(
            "damaged.json",
            keyJson(root.profileId(), base64Keys(root), base64PublicKeys(TestRoots.PRODUCTION)));

    assertThat(
            signWith(damaged, draftJson(1, BASE, "S-H"), directory.resolve("never.bin"), "--first"))
        .isEqualTo(1);

    assertThat(text(err)).contains("do not belong to its private keys");
    try (var files = Files.list(directory)) {
      assertThat(files.map(file -> file.getFileName().toString()))
          .noneMatch(name -> name.startsWith("policy-log-"));
    }
  }

  @Test
  void aRootFileThatDiffersInOneKeyOrTheProfileIsRefused() throws Exception {
    TestRoots.TestRoot root = TestRoots.TESTNET;
    List<String> own = base64PublicKeys(root);
    List<String> mixed = List.of(own.get(0), base64PublicKeys(TestRoots.PRODUCTION).get(1));
    String otherProfile =
        rootJson(root, own)
            .replace(
                "\"rootProfile\":" + root.profileId(),
                "\"rootProfile\":" + TestRoots.PRODUCTION.profileId());
    Path never = directory.resolve("never.bin");

    for (String wrong : List.of(rootJson(root, mixed), otherProfile)) {
      Path file = file("wrong-root.json", wrong);
      assertThat(
              signWithRecord(
                  draftJson(1, BASE, "S-H"), never, "--first", "--root", file.toString()))
          .isEqualTo(1);
      assertThat(text(err)).contains("not those of the root file");
    }
    assertThat(never).doesNotExist();
    assertThat(counting.signed).isEmpty();
  }

  @Test
  void aRepeatedRunDoesNotConfirmAHardCut() throws Exception {
    Path one = first(registry, draftJson(1, BEFORE_L_H2, "S-H"));
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), directory.resolve("two.bin")))
        .as(text(err))
        .isZero();
    String cut = draftJson(3, with(BASE, "L-H2 PREFERRED", "L-H1 FORBIDDEN"), "S-H");
    assertThat(signWithRecord(cut, directory.resolve("three.bin"))).as(text(err)).isZero();
    Path never = directory.resolve("never.bin");

    assertThat(signWithRecord(cut, never, "--previous", one.toString())).isEqualTo(1);

    assertThat(text(err)).contains("L-H2 becomes PREFERRED", "the previous policy");
    assertThat(never).doesNotExist();
  }

  @Test
  void aRepeatedRunIsRefusedBesideAnotherPolicyOfItsEpoch() throws Exception {
    Path other = directory.resolve("other.bin");
    Files.copy(first(registry, draftJson(1, BASE, "S-H")), other);
    String draft = draftJson(1, with(BASE, "L-H2 SUNSET"), "S-H");
    first(registry, draft);
    int signed = counting.signed.size();
    Path never = directory.resolve("never.bin");
    out.reset();

    assertThat(signWithRecord(draft, never, "--previous", other.toString())).isEqualTo(1);

    assertThat(text(err))
        .contains("two different policies of epoch 1; a higher epoch has to be distributed");
    assertThat(text(out)).isEmpty();
    assertThat(never).doesNotExist();
    assertThat(counting.signed).hasSize(signed);
  }

  @Test
  void aWeakerSetInPlaceOfTheOnlyOneTakesTheBreakSwitchAlone() throws Exception {
    first(registry, draftJson(1, BASE, "S-H"));

    assertThat(
            signWithRecord(
                draftJson(2, BASE, "S-C"), directory.resolve("two.bin"), "--allow-signature-break"))
        .as(text(err))
        .isZero();

    assertThat(text(err))
        .contains(
            "every bundle signed with S-H is rejected",
            "bundles signed with S-C alone are accepted");
    assertThat(run(registry)).isEqualTo(2);
    assertThat(text(err)).contains("also if a weaker one takes");
  }

  @Test
  void aReserveSetAndALockOutTakeDifferentSwitches() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path never = directory.resolve("never.bin");
    String reserve = draftJson(2, BASE, "S-H", "S-C");
    String alone = draftJson(2, BASE, "S-C");

    for (String[] flags : new String[][] {{}, {"--allow-signature-break"}}) {
      assertThat(signWithRecord(reserve, never, flags)).isEqualTo(1);
      assertThat(text(err))
          .contains("bundles signed with S-C alone are accepted", "--allow-reserve-set")
          .doesNotContain("rejected");
    }
    for (String[] flags : new String[][] {{}, {"--allow-reserve-set"}}) {
      assertThat(signWithRecord(alone, never, flags)).isEqualTo(1);
      assertThat(text(err))
          .contains("every bundle signed with S-H is rejected", "--allow-signature-break");
    }
    assertThat(never).doesNotExist();

    Path two = directory.resolve("two.bin");
    assertThat(signWithRecord(reserve, two, "--allow-reserve-set")).as(text(err)).isZero();
    assertThat(text(err)).contains("warning: compared with", "S-C alone are accepted");
    // taking the reserve away again rejects what was signed with it alone
    assertThat(signWithRecord(draftJson(3, BASE, "S-H"), never)).isEqualTo(1);
    assertThat(text(err)).contains("every bundle signed with S-C is rejected");
    assertThat(one).exists();
  }

  private Path signOld(String draft) throws IOException {
    Path target = directory.resolve("old-root.bin");
    assertThat(
            signWith(keys(TestRoots.PRODUCTION), draft, target, "--first", "--allow-reserve-set"))
        .as(text(err))
        .isZero();
    return target;
  }

  @Test
  void aChangeOfRootIsCheckedAgainstTheOldRootsPolicy() throws Exception {
    Path old = signOld(draftJson(5, with(BASE, "L-H2 FORBIDDEN"), "S-H"));
    Path oldRoot =
        file(
            "old-root.json",
            rootJson(TestRoots.PRODUCTION, base64PublicKeys(TestRoots.PRODUCTION)));
    String[] from = {"--previous", old.toString(), "--previous-root", oldRoot.toString()};
    Path never = directory.resolve("never.bin");
    String switched = draftJson(6, with(BASE, "L-H2 PREFERRED", "L-H1 FORBIDDEN"), "S-H");

    assertThat(signWithRecord(switched, never, "--previous", old.toString())).isEqualTo(1);
    assertThat(text(err)).contains("not signed by this root");
    assertThat(signWithRecord(switched, never, from)).isEqualTo(1);
    assertThat(text(err)).contains("L-H2 becomes PREFERRED", "the previous policy");
    assertThat(signWithRecord(draftJson(5, BASE, "S-H"), never, from)).isEqualTo(1);
    assertThat(text(err)).contains("epoch must be higher", "5");
    assertThat(never).doesNotExist();

    Path added = directory.resolve("added.bin");
    assertThat(signWithRecord(draftJson(6, BASE, "S-H"), added, from)).as(text(err)).isZero();
    assertThat(text(err)).contains("no policy is recorded").doesNotContain("earlier root");
    // only while nothing is recorded
    assertThat(signWithRecord(draftJson(7, BASE, "S-H"), never, from)).isEqualTo(1);
    assertThat(text(err)).contains("--previous-root is refused");

    forget(TestRoots.TESTNET);
    assertThat(signWithRecord(switched, directory.resolve("first-of-new.bin"), "--first"))
        .as(text(err))
        .isZero();
    assertThat(text(err)).contains("what was signed under an earlier root is not checked");
  }

  private static final List<String> BEFORE_L_H2 =
      List.of(
          "L-H1 PREFERRED", "L-H2 FORBIDDEN", "O-C1 PREFERRED", "O-C2 ACTIVE", "E-C1 PREFERRED");

  @Test
  void aPolicySignedButNotDistributedDoesNotCountAsAStep() throws Exception {
    Path one = first(registry, draftJson(1, BEFORE_L_H2, "S-H"));
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), directory.resolve("two.bin")))
        .as(text(err))
        .isZero();
    String cut = draftJson(3, with(BASE, "L-H2 PREFERRED", "L-H1 FORBIDDEN"), "S-H");
    Path never = directory.resolve("never.bin");

    assertThat(signWithRecord(cut, never, "--previous", one.toString())).isEqualTo(1);
    assertThat(text(err)).contains("L-H2 becomes PREFERRED", "the previous policy");
    // the epoch is still that of the log
    assertThat(
            signWithRecord(draftJson(2, BEFORE_L_H2, "S-H"), never, "--previous", one.toString()))
        .isEqualTo(1);
    assertThat(text(err)).contains("epoch must be higher", "2");
    assertThat(never).doesNotExist();

    assertThat(signWithRecord(cut, never)).as(text(err)).isZero();
    assertThat(text(err))
        .contains("checked against the recorded policy of epoch 2; it must have been distributed");
  }

  @Test
  void aMistakenPolicyThatWasNeverDistributedCanBeOvertaken() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    String mistake = draftJson(2, with(BASE, "L-H1 FORBIDDEN", "L-H2 PREFERRED"), "S-H");
    assertThat(signWithRecord(mistake, directory.resolve("two.bin"))).as(text(err)).isZero();
    Path three = directory.resolve("three.bin");

    assertThat(signWithRecord(draftJson(3, BASE, "S-H"), three)).isEqualTo(1);
    assertThat(signWithRecord(draftJson(3, BASE, "S-H"), three, "--previous", one.toString()))
        .as(text(err))
        .isZero();
    assertThat(text(err))
        .contains("previous policy of epoch 1", "up to epoch 2, must never be distributed");
  }

  @Test
  void aPreviousPolicyThatIsNotOfTheseKeysStopsTheRun() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path foreign = signOld(draftJson(1, BASE, "S-H"));
    byte[] tampered = Files.readAllBytes(one);
    tampered[tampered.length - 1] ^= 1;
    Path broken = directory.resolve("tampered.bin");
    Files.write(broken, tampered);
    Path junk = file("junk.bin", "junk");
    Path never = directory.resolve("never.bin");
    int signed = counting.signed.size();

    // also for a run that would only hand out the recorded bytes again
    for (long epoch : List.of(2L, 1L)) {
      String draft = draftJson(epoch, BASE, "S-H");
      assertThat(signWithRecord(draft, never, "--previous", junk.toString())).isEqualTo(1);
      assertThat(text(err)).contains("the previous policy is not a signed policy");
      for (Path wrong : List.of(broken, foreign)) {
        assertThat(signWithRecord(draft, never, "--previous", wrong.toString())).isEqualTo(1);
        assertThat(text(err)).contains("the previous policy is not signed by this root");
      }
    }
    assertThat(never).doesNotExist();
    assertThat(counting.signed).hasSize(signed);
    assertThat(recordOf(TestRoots.TESTNET)).hasSameBinaryContentAs(one);
  }

  @Test
  void twoPoliciesOfAnEpochAreWarnedAbout() throws Exception {
    first(registry, draftJson(1, BASE, "S-H"));
    Path two = directory.resolve("two.bin");
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), two)).as(text(err)).isZero();

    forget(TestRoots.TESTNET);
    Path other = first(registry, draftJson(2, with(BASE, "L-H2 SUNSET"), "S-H"));
    Files.write(recordOf(TestRoots.TESTNET), Files.readAllBytes(two));
    assertThat(
            signWithRecord(
                draftJson(3, BASE, "S-H"),
                directory.resolve("three.bin"),
                "--previous",
                other.toString()))
        .as(text(err))
        .isZero();
    assertThat(text(err)).contains("two different policies of epoch 2");

    // nodes may have either: a step that the recorded one does not allow is refused
    Files.write(recordOf(TestRoots.TESTNET), Files.readAllBytes(other));
    Path never = directory.resolve("never.bin");
    assertThat(
            signWithRecord(
                draftJson(3, with(BASE, "L-H2 PREFERRED"), "S-H"),
                never,
                "--previous",
                two.toString()))
        .isEqualTo(1);
    assertThat(text(err)).contains("L-H2 becomes PREFERRED");
    assertThat(never).doesNotExist();
  }

  @Test
  void anOldLogIsRecognisedAndBroughtUpToDate() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path two = directory.resolve("two.bin");
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), two)).as(text(err)).isZero();
    Path record = recordOf(TestRoots.TESTNET);
    Files.copy(one, record, StandardCopyOption.REPLACE_EXISTING);
    Path never = directory.resolve("never.bin");
    String other = draftJson(2, with(BASE, "L-H2 SUNSET"), "S-H");
    int signed = counting.signed.size();

    assertThat(signWithRecord(other, never, "--previous", two.toString())).isEqualTo(1);
    assertThat(text(err))
        .contains("the log is old: it has epoch 1", "has epoch 2", "epoch must be higher");
    assertThat(record).hasSameBinaryContentAs(two);
    // the floor holds from then on, also without the previous policy
    assertThat(signWithRecord(other, never)).isEqualTo(1);
    assertThat(never).doesNotExist();
    assertThat(counting.signed).hasSize(signed);

    Files.copy(one, record, StandardCopyOption.REPLACE_EXISTING);
    Path again = directory.resolve("again.bin");
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), again, "--previous", two.toString()))
        .as(text(err))
        .isZero();
    assertThat(again).hasSameBinaryContentAs(two);
    assertThat(record).hasSameBinaryContentAs(two);
  }

  @Test
  void aRootFileBoundsKeysAndEpochOfSigning() throws Exception {
    TestRoots.TestRoot root = TestRoots.TESTNET;
    Path floor = file("floor.json", rootJson(root, base64PublicKeys(root), 10));
    Path foreign = file("foreign.json", rootJson(root, base64PublicKeys(TestRoots.PRODUCTION), 1));
    Path never = directory.resolve("never.bin");

    assertThat(
            signWithRecord(draftJson(9, BASE, "S-H"), never, "--first", "--root", floor.toString()))
        .isEqualTo(1);
    assertThat(text(err)).contains("below the minPolicyEpoch of the root, 10");
    assertThat(
            signWithRecord(
                draftJson(10, BASE, "S-H"), never, "--first", "--root", foreign.toString()))
        .isEqualTo(1);
    assertThat(text(err)).contains("not those of the root file given with --root");
    assertThat(never).doesNotExist();
    assertThat(counting.signed).isEmpty();

    Path ten = directory.resolve("ten.bin");
    assertThat(
            signWithRecord(draftJson(10, BASE, "S-H"), ten, "--first", "--root", floor.toString()))
        .as(text(err))
        .isZero();
    assertThat(run(registry, "show", "--policy", ten, "--root", floor)).isZero();
    assertThat(text(out)).doesNotContain("BELOW");

    Path higher = file("higher.json", rootJson(root, base64PublicKeys(root), 11));
    assertThat(run(registry, "show", "--policy", ten, "--root", higher)).isEqualTo(1);
    assertThat(text(out))
        .contains("root signatures: valid", "BELOW the minPolicyEpoch of the root, 11");
  }

  @Test
  void theMissingRecordIsWarnedAboutWithAPreviousPolicyToo() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    forget(TestRoots.TESTNET);

    assertThat(signNext(registry, draftJson(2, BASE, "S-H"), one, directory.resolve("two.bin")))
        .as(text(err))
        .isZero();

    assertThat(text(err)).contains("warning: no policy is recorded");
  }

  @Test
  void experimentalSuitesDoNotCountUnderARootThatIsNotATestnet() throws Exception {
    SuiteRegistry wide = withSuites(counting, 2);

    int code =
        run(
            wide,
            "sign",
            "--draft",
            file("draft.json", draftJson(1, with(BASE, "L-X1 ACTIVE", "L-X2 EXPERIMENTAL"), "S-H")),
            "--keys",
            keys(TestRoots.PRODUCTION),
            "--first",
            "--out",
            directory.resolve("wide.bin"));

    assertThat(code).as(text(err)).isZero();
  }

  @Test
  void aRecordThatCannotBeTrustedStopsTheRun() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path record = recordOf(TestRoots.TESTNET);
    byte[] good = Files.readAllBytes(record);
    byte[] tampered = good.clone();
    tampered[tampered.length - 1] ^= 1;
    Path never = directory.resolve("never.bin");

    for (byte[] content : List.of(new byte[0], "junk".getBytes(), tampered)) {
      Files.write(record, content);
      assertThat(signWithRecord(draftJson(2, BASE, "S-H"), never, "--previous", one.toString()))
          .isEqualTo(1);
      assertThat(text(err)).contains("the policy recorded for these keys");
      assertThat(record).hasBinaryContent(content);
    }
    Files.delete(record);
    Files.createDirectory(record);
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), never, "--first")).isEqualTo(1);
    assertThat(text(err)).contains("cannot read the record");
    Files.delete(record);
    Files.createSymbolicLink(record, directory.resolve("nowhere"));
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), never, "--first")).isEqualTo(1);
    Files.delete(record);
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), never)).isEqualTo(1);
    assertThat(text(err)).contains("use --previous or --first");
    assertThat(never).doesNotExist();
  }

  @Test
  void aPolicyIsRecordedBeforeItIsHandedOut() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path record = recordOf(TestRoots.TESTNET);
    Path target = directory.resolve("two.bin");

    // the target appears while signing: it is kept, and the record has the new policy
    counting.duringNextSign = () -> write(target, "keep");
    assertThat(signNext(registry, draftJson(2, BASE, "S-H"), one, target)).isEqualTo(1);
    assertThat(text(err))
        .contains("--out exists and is not overwritten", "recorded; run again with another --out");
    assertThat(Files.readString(target)).isEqualTo("keep");
    assertThat(PolicySigning.describe(registry, Files.readAllBytes(record))).contains("epoch: 2");
    try (var files = Files.list(directory)) {
      assertThat(files.map(Path::toString)).noneMatch(name -> name.endsWith(".tmp"));
    }
    Path elsewhere = directory.resolve("two-again.bin");
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), elsewhere)).as(text(err)).isZero();
    assertThat(elsewhere).hasSameBinaryContentAs(record);

    // the record cannot be written: nothing is handed out
    Path three = directory.resolve("three.bin");
    Files.delete(record);
    counting.duringNextSign =
        () -> {
          write(record.resolve("in-the-way"), "");
        };
    assertThat(signWithRecord(draftJson(3, BASE, "S-H"), three, "--first")).isEqualTo(1);
    assertThat(text(err)).contains("cannot write the record");
    assertThat(three).doesNotExist();
  }

  private static void write(Path file, String content) {
    try {
      Files.createDirectories(file.getParent());
      Files.writeString(file, content);
    } catch (IOException e) {
      throw new java.io.UncheckedIOException(e);
    }
  }

  @Test
  void aSecondRunCannotSignAtTheSameTime() throws Exception {
    Path keys = keys(TestRoots.TESTNET);
    Path link = Files.createSymbolicLink(directory.resolve("linked-keys.json"), keys);
    ByteArrayOutputStream second = new ByteArrayOutputStream();
    int[] code = new int[1];
    counting.duringNextSign =
        () ->
            code[0] =
                PolicyTool.run(
                    new String[] {
                      "sign",
                      "--draft",
                      "baseline",
                      "--keys",
                      link.toString(),
                      "--first",
                      "--out",
                      directory.resolve("second.bin").toString()
                    },
                    registry,
                    stream(second),
                    stream(second),
                    CLOCK);
    Path target = directory.resolve("one.bin");

    assertThat(signWithRecord(draftJson(1, BASE, "S-H"), target, "--first")).isZero();

    assertThat(code[0]).isEqualTo(1);
    assertThat(text(second)).contains("another run is signing");
    assertThat(directory.resolve("second.bin")).doesNotExist();
    // released again
    assertThat(signWithRecord(draftJson(2, BASE, "S-H"), directory.resolve("two.bin")))
        .as(text(err))
        .isZero();
  }

  @Test
  void aSignatureThatDoesNotVerifyIsNeitherRecordedNorWritten() throws Exception {
    counting.wrongSignatures = true;
    Path target = directory.resolve("never.bin");

    assertThat(signWithRecord(draftJson(1, BASE, "S-H"), target, "--first")).isEqualTo(1);

    assertThat(text(err)).contains("do not verify");
    assertThat(target).doesNotExist();
    assertThat(recordOf(TestRoots.TESTNET)).doesNotExist();
  }

  @Test
  void nothingAnUnexpectedExceptionSaysIsPrinted() throws Exception {
    String key = base64Keys(TestRoots.TESTNET).get(0);
    Path target = directory.resolve("never.bin");

    counting.signFailure = new IllegalArgumentException(key);
    assertThat(signWithRecord(draftJson(1, BASE, "S-H"), target, "--first")).isEqualTo(1);
    assertThat(text(err)).contains("refused while signing");
    assertNoKeyIn(text(out) + text(err));

    Clock broken =
        new Clock() {
          @Override
          public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
          }

          @Override
          public Clock withZone(java.time.ZoneId zone) {
            return this;
          }

          @Override
          public Instant instant() {
            throw new IllegalStateException(key);
          }
        };
    err.reset();
    String[] args = {
      "sign",
      "--draft",
      "baseline",
      "--keys",
      keys(TestRoots.TESTNET).toString(),
      "--first",
      "--out",
      target.toString()
    };
    assertThat(PolicyTool.run(args, registry, stream(out), stream(err), broken)).isEqualTo(1);
    assertThat(text(err)).contains("error: IllegalStateException");
    assertNoKeyIn(text(out) + text(err));
  }

  @Test
  void theKeyFileMustHoldTheKeysItNames() throws Exception {
    TestRoots.TestRoot root = TestRoots.TESTNET;
    List<String> keys = base64Keys(root);
    byte[] flipped = Base64.getDecoder().decode(keys.get(0));
    flipped[0] ^= 1;
    List<String> damaged = List.of(Base64.getEncoder().encodeToString(flipped), keys.get(1));
    Path target = directory.resolve("never.bin");

    for (String content :
        List.of(
            keyJson(root, damaged),
            keyJson(root.profileId(), keys, base64PublicKeys(TestRoots.PRODUCTION)),
            keyJson(root.profileId(), keys, base64PublicKeys(root).subList(0, 1)))) {
      int code =
          run(
              registry,
              "sign",
              "--draft",
              "baseline",
              "--keys",
              file("damaged.json", content),
              "--first",
              "--out",
              target);
      assertThat(code).isEqualTo(1);
      assertThat(text(err)).contains("do not belong to its private keys");
    }
    assertThat(counting.signed).isEmpty();
  }

  @Test
  void theEpochRisesInSmallSteps() throws Exception {
    Path never = directory.resolve("never.bin");
    for (long epoch : new long[] {1_000_001, Long.MAX_VALUE}) {
      assertThat(signWithRecord(draftJson(epoch, BASE, "S-H"), never, "--first")).isEqualTo(1);
      assertThat(text(err)).contains("at most 1000000");
    }
    Path previous = first(registry, draftJson(1_000_000, BASE, "S-H"));
    assertRefused(previous, draftJson(1_001_001, BASE, "S-H"), "at most 1000 above");
    assertRefused(previous, draftJson(Long.MAX_VALUE, BASE, "S-H"), "at most 1000 above");
    assertThat(
            signNext(
                registry,
                draftJson(1_001_000, BASE, "S-H"),
                previous,
                directory.resolve("next.bin")))
        .as(text(err))
        .isZero();
  }

  private void assertNeedsSwitch(String flag, String[] before, String... after) throws IOException {
    Path previous = directory.resolve("before.bin");
    Files.deleteIfExists(previous);
    forget(TestRoots.TESTNET);
    assertThat(
            signWithRecord(
                draftJson(1, BASE, before),
                previous,
                "--first",
                "--allow-reserve-set",
                "--allow-signature-break"))
        .as(text(err))
        .isZero();

    assertRefused(previous, draftJson(2, BASE, after), flag);

    Path forced = directory.resolve("forced.bin");
    Files.deleteIfExists(forced);
    assertThat(signWithRecord(draftJson(2, BASE, after), forced, flag)).as(text(err)).isZero();
    assertThat(text(err)).contains("warning: compared with the previous policy, ");
  }

  @Test
  void signatureSetsDoNotChangeWithoutBeingAskedTo() throws Exception {
    String broken = "--allow-signature-break";
    // what nodes run is not accepted any more
    assertNeedsSwitch(broken, new String[] {"S-H"}, "S-C");
    assertNeedsSwitch(broken, new String[] {"S-H", "S-C"}, "S-C");
    assertNeedsSwitch(broken, new String[] {"S-C"}, "S-H");
    // an entry does without what every entry required
    assertNeedsSwitch("--allow-reserve-set", new String[] {"S-H"}, "S-H", "S-C");

    // the same compared with the built-in baseline
    forget(TestRoots.TESTNET);
    Path never = directory.resolve("never.bin");
    assertThat(signWithRecord(draftJson(1, BASE, "S-C"), never, "--first")).isEqualTo(1);
    assertThat(text(err)).contains("compared with the built-in baseline", broken);
    // a stronger set beside a weaker one needs no switch
    Path weak = directory.resolve("weak.bin");
    assertThat(signWithRecord(draftJson(1, BASE, "S-C"), weak, "--first", broken)).isZero();
    assertThat(signWithRecord(draftJson(2, BASE, "S-C", "S-H"), never)).as(text(err)).isZero();
  }

  @Test
  void theFirstSuiteOfALayerWasInUseBefore() throws Exception {
    List<String> before =
        List.of(
            "L-H1 PREFERRED",
            "L-H2 FORBIDDEN",
            "O-C1 PREFERRED",
            "O-C2 FORBIDDEN",
            "E-C1 PREFERRED");
    Path previous = first(registry, draftJson(1, before, "S-H"));

    assertRefused(
        previous,
        draftJson(2, with(before, "L-H1 FORBIDDEN", "L-H2 ACTIVE"), "S-H"),
        "L-H2 becomes the first LINK suite");
    assertRefused(
        previous,
        draftJson(2, with(before, "O-C1 SUNSET", "O-C2 ACTIVE"), "S-H"),
        "O-C2 becomes the first ONION suite");
    // offered beside the old one is the step before
    assertThat(
            signNext(
                registry,
                draftJson(2, with(before, "L-H2 ACTIVE"), "S-H"),
                previous,
                directory.resolve("added.bin")))
        .as(text(err))
        .isZero();
  }

  @Test
  void aFirstPolicyIsComparedWithTheBaseline() throws Exception {
    SuiteRegistry wide = withSuites(counting, 1);
    Path target = directory.resolve("never.bin");

    int code =
        run(
            wide,
            "sign",
            "--draft",
            file("draft.json", draftJson(7, with(BASE, "L-X1 PREFERRED"), "S-H")),
            "--keys",
            keys(TestRoots.TESTNET),
            "--first",
            "--out",
            target);

    assertThat(code).isEqualTo(1);
    assertThat(text(err)).contains("L-X1 becomes PREFERRED", "the built-in baseline");
    assertThat(counting.signed).isEmpty();
  }

  @Test
  void aNameTwiceIsRefused() throws Exception {
    String good = draftJson(2, BASE, "S-H");
    Path previous = first(registry, draftJson(1, BASE, "S-H"));

    assertRefused(
        previous, good.replace("\"epoch\":2", "\"epoch\":2,\"epoch\":77"), "cannot read the draft");
    assertRefused(
        previous,
        good.replace("\"state\":\"ACTIVE\"", "\"state\":\"ACTIVE\",\"state\":\"FORBIDDEN\""),
        "cannot read the draft");
    assertRefused(
        previous,
        good.replace("\"epoch\":2", "\"epoch\":2,\"epo\\u0063h\":3"),
        "cannot read the draft");
  }

  @Test
  void sunsetHintsAndTheClockAreChecked() throws Exception {
    Path previous = first(registry, draftJson(1, BASE, "S-H"));
    String sunset = draftJson(2, with(BASE, "L-H2 SUNSET"), "S-H");

    assertRefused(
        previous,
        sunset.replace("\"state\":\"SUNSET\"", "\"state\":\"SUNSET\",\"sunsetHint\":-5"),
        "negative sunsetHint of suite 'L-H2'");

    String misplaced =
        draftJson(2, BASE, "S-H")
            .replace("\"state\":\"ACTIVE\"", "\"state\":\"ACTIVE\",\"sunsetHint\":5");
    String[] args = {
      "sign",
      "--draft",
      file("draft.json", misplaced).toString(),
      "--keys",
      keys(TestRoots.TESTNET).toString(),
      "--out",
      directory.resolve("hinted.bin").toString()
    };
    err.reset();
    Clock earlier = Clock.offset(CLOCK, java.time.Duration.ofDays(-1));
    assertThat(PolicyTool.run(args, registry, stream(out), stream(err), earlier)).isZero();
    assertThat(text(err)).contains("sunsetHint on a suite that is not SUNSET", "check the clock");
  }

  /** The tool records a newer previous policy first; the signing rules refuse it on their own. */
  @Test
  void theSigningRulesRefuseAPreviousPolicyNewerThanTheRecord() throws Exception {
    Path one = first(registry, draftJson(1, BASE, "S-H"));
    Path five = directory.resolve("five.bin");
    assertThat(signNext(registry, draftJson(5, BASE, "S-H"), one, five)).as(text(err)).isZero();
    TestRoots.TestRoot root = TestRoots.TESTNET;
    PolicyDraft baseline = PolicyTool.draft("baseline");
    PolicySigning.Request request =
        new PolicySigning.Request(
            new PolicyDraft(6, baseline.rules(), baseline.signatureSets()),
            NOW,
            Optional.of(Files.readAllBytes(five)),
            Optional.empty(),
            Optional.of(Files.readAllBytes(one)),
            false,
            baseline,
            0,
            false,
            false);
    PolicySigning.RootKeys keys =
        new PolicySigning.RootKeys(
            root.profileId(),
            root.privateKeys().values().stream().map(PrivateKey::bytes).toList(),
            root.encodedPublicKeys());

    assertThatThrownBy(() -> PolicySigning.sign(registry, keys, request))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("the record is older than the previous policy");
  }
}
