package im.redpanda.architecture;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.methods;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noMethods;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.AccessTarget;
import com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget;
import com.tngtech.archunit.core.domain.AccessTarget.FieldAccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.properties.HasName;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.CompositeArchRule;
import im.redpanda.App;
import im.redpanda.CompositionRootCryptoFixture;
import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PortsDependencyFixture;
import im.redpanda.crypto.PortsIdLeakFixture;
import im.redpanda.crypto.PortsJdkFixture;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicIdConstantsFixture;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.provider.bc.AdapterContextFixture;
import im.redpanda.crypto.provider.bc.AdapterDependencyFixture;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.crypto.suite.CryptoRegistry;
import im.redpanda.crypto.suite.E2eSuite;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.SignatureScheme;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteDependencyFixture;
import im.redpanda.crypto.suite.SuiteIdLeakFixture;
import im.redpanda.crypto.suite.SuiteJdkFixture;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.IdentityAdapterFixture;
import im.redpanda.identity.IdentityContextFixture;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.IdentityCryptJcaFixture;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.ops.OpsCycleFixture;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.RoutingCryptoFixture;
import im.redpanda.transport.EntryPointSuiteFixture;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerInHandshake;
import im.redpanda.transport.TransportCryptoLibraryFixture;
import im.redpanda.transport.TransportHiddenCryptoFixture;
import im.redpanda.transport.TransportIdLeakFixture;
import im.redpanda.transport.TransportIdParameterFixture;
import im.redpanda.transport.TransportOpaqueIdFixture;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import shim.AesFacadeFixture;

/**
 * Pins the bounded-context package map of T118 (DDD review 2026-08-31 §3).
 *
 * <p>Before T118 the node was cut by technical layer ({@code core}, {@code jobs}, {@code store})
 * instead of by domain, with a {@code core → jobs → core} cycle in the middle. Each production
 * class now lives in exactly one context package, and the few directed edges that the context map
 * promises are checked here rather than described in a comment.
 *
 * <p>Only production classes are imported: test classes deliberately live in mirror packages plus a
 * few helper packages ({@code testutil}, {@code docs}, {@code e2e}, {@code architecture}) that are
 * not part of the context map. "Production classes" is every class file of the module's output
 * directory, whatever its package (see {@link #productionClassesRoot()}): a class outside {@code
 * im.redpanda} is then a finding of the context map instead of a class no rule ever looks at.
 */
class BoundedContextArchitectureTest {

  /**
   * The context map. {@code im.redpanda} holds the composition root ({@code App}) and {@code
   * im.redpanda.core} the published language (SK1: {@code Command}, {@code WireRegistry}) plus the
   * composition-root state ({@code ServerContext}, {@code Server}, {@code LocalSettings}, {@code
   * StateFormat}, {@code NodeIdCodec}) — neither is a bounded context, which is why they are named
   * separately here.
   */
  private static final String[] CONTEXT_PACKAGES = {
    "im.redpanda", // App, composition root
    "im.redpanda.core", // published language SK1 + composition-root state
    "im.redpanda.transport", // N-TRANSPORT
    "im.redpanda.routing", // N-ROUTING
    "im.redpanda.routing.graph", // N-ROUTING internal module (node graph, scores)
    "im.redpanda.mailbox", // N-MAILBOX
    "im.redpanda.dht", // N-DHT
    "im.redpanda.dht.nodeinfo", // N-DHT record schema
    "im.redpanda.identity", // N-IDENTITY
    "im.redpanda.identity.crypt", // N-IDENTITY supporting library
    "im.redpanda.crypto", // MS-CA crypto core: ports, AlgId/SuiteId, key handles (JDK only)
    "im.redpanda.crypto.suite", // MS-CA registry: suite types, SuiteRegistry, StandardSuites
    "im.redpanda.crypto.provider.bc", // MS-CA adapters: the one home of BouncyCastle/javax.crypto
    // MS-CA phase 2 adds im.redpanda.crypto.policy and im.redpanda.crypto.proto (spec §8.1 lists
    // five packages); they do not exist yet and get their entry together with their first class.
    "im.redpanda.ops", // N-OPS leaf utilities (Log, Settings, Job, JobScheduler, ...)
    "im.redpanda.ops.driver", // N-OPS drivers that reach into other contexts (console, autosave)
    "im.redpanda.updater", // N-UPDATER
    "im.redpanda.crypt.legacy", // frozen serialization tombstone, see LegacyNodeId
    "im.redpanda.proto", // generated, java_package of commands.proto
    "im.redpanda.outbound.v1", // generated, java_package of outbound.proto
  };

  /** Contexts that must not know the updater exists. */
  private static final String[] DOMAIN_PACKAGES = {
    "im.redpanda.routing..",
    "im.redpanda.mailbox..",
    "im.redpanda.dht..",
    "im.redpanda.identity..",
    "im.redpanda.ops..",
  };

  /**
   * Imported once for the whole class, on first use; {@code JavaClasses} is immutable. A holder
   * rather than a static field of the test class: if the import fails, the tests on fixtures still
   * run and the others fail with the one message of {@link #productionClassesRoot()}.
   */
  private static final class ProductionClasses {
    static final JavaClasses IMPORTED = allClassesUnder(productionClassesRoot());
  }

  private static JavaClasses productionClasses() {
    return ProductionClasses.IMPORTED;
  }

  /**
   * The directory the production classes were compiled to ({@code target/classes} under Maven),
   * found through the composition root rather than by name, so that an IDE's output directory works
   * as well. The test output directory is a different one, so no import option has to filter tests.
   */
  static Path productionClassesRoot() {
    URL location = App.class.getProtectionDomain().getCodeSource().getLocation();
    Path root;
    try {
      root = Path.of(location.toURI());
    } catch (URISyntaxException | IllegalArgumentException e) {
      throw new IllegalStateException(
          "the production classes must be a directory on the file system, but App comes from "
              + location,
          e);
    }
    if (!Files.isDirectory(root)) {
      throw new IllegalStateException(
          "the production classes are scanned as a directory tree (target/classes under Maven),"
              + " but App comes from "
              + root
              + ", which is not a directory (a jar?): run the architecture tests against the"
              + " compiled classes");
    }
    return root;
  }

  /**
   * Every class file below {@code root}, in whatever package. Importing by package name ({@code
   * importPackages("im.redpanda")}) would leave a production class of any other root package — a
   * facade {@code shim.Aes} around {@code javax.crypto.Cipher}, say — outside every rule.
   */
  static JavaClasses allClassesUnder(Path root) {
    return new ClassFileImporter().importPath(root);
  }

  static ArchRule everyClassLivesInAContextPackage() {
    return classes()
        .should()
        .resideInAnyPackage(CONTEXT_PACKAGES)
        .because(
            "T118 repackaged the node by bounded context; a class outside the map means the"
                + " map or the class is wrong");
  }

  @Test
  void everyProductionClassLivesInAContextPackage() {
    everyClassLivesInAContextPackage().check(productionClasses());
  }

  /**
   * The offender is a class of the root package {@code shim}. It is copied into an otherwise empty
   * directory and imported exactly the way the production classes are, so this fails if the import
   * ever goes back to a package name; the rules then see it like any other class.
   */
  @Test
  void aClassOutsideTheRootPackageIsImported_andRejectedByTheContextMapAndTheLibraryRule(
      @TempDir Path outputDirectory) throws IOException {
    String classFile = AesFacadeFixture.class.getName().replace('.', '/') + ".class";
    Path copy = outputDirectory.resolve(classFile);
    Files.createDirectories(copy.getParent());
    try (InputStream in = AesFacadeFixture.class.getClassLoader().getResourceAsStream(classFile)) {
      Files.copy(in, copy);
    }

    JavaClasses imported = allClassesUnder(outputDirectory);

    assertThat(imported.stream().map(JavaClass::getName))
        .containsExactly(AesFacadeFixture.class.getName());
    assertThatThrownBy(() -> everyClassLivesInAContextPackage().check(imported))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(AesFacadeFixture.class.getName());
    assertThatThrownBy(() -> cryptoLibrariesAreUsedInTheAdapterPackageOnly().check(imported))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("AesFacadeFixture.encrypt")
        .hasMessageContaining("javax.crypto.Cipher");
  }

  @Test
  void theProductionImportIsTheWholeOutputDirectory() {
    assertThat(productionClasses().stream().map(JavaClass::getName))
        .as("the composition root, a context class and a generated class are all in the set")
        .contains(App.class.getName(), Peer.class.getName())
        .anyMatch(name -> name.startsWith("im.redpanda.proto."))
        .as("and no test class is: the test output directory is a different one")
        .doesNotContain(
            BoundedContextArchitectureTest.class.getName(),
            TransportOpaqueIdFixture.class.getName(),
            AesFacadeFixture.class.getName());
  }

  @Test
  void theJobsPackageStaysDissolved() {
    ArchRule rule =
        noClasses()
            .should()
            .resideInAnyPackage("im.redpanda.jobs..")
            .because(
                "jobs are protocol sagas and belong to their domain; the package existing again"
                    + " would bring back the core <-> jobs cycle the DDD review found");

    rule.check(productionClasses());
  }

  /**
   * Identity is used by every other context, so it depends on none of them. The one edge it has is
   * the crypto core (SPEC-crypto-agility §8.1 "identity → crypto"): the key handles and ports of
   * {@code im.redpanda.crypto}, and {@code im.redpanda.crypto.suite} for the protocol-23 suite
   * accessor that names which ports those are. Never an adapter: {@code crypto.provider.bc} is
   * reached through the ports only. The edge cannot close a cycle, because {@link
   * #cryptoPackagesFollowTheirDependencyTable()} keeps all three crypto packages away from every
   * context, identity included.
   */
  static ArchRule identityDependsOnlyOnTheCryptoCore() {
    return noClasses()
        .that()
        .resideInAnyPackage("im.redpanda.identity..")
        .should()
        .dependOnClassesThat(
            resideInAPackage("im.redpanda..")
                .and(
                    not(
                        resideInAnyPackage(
                            "im.redpanda.identity..",
                            "im.redpanda.crypto",
                            "im.redpanda.crypto.suite"))))
        .because(
            "NodeId/KademliaId/crypt are used by every other context, so identity must not"
                + " depend on any of them; it may use the crypto ports and suites (MS-CA §8.1),"
                + " but no adapter");
  }

  @Test
  void identityIsALeafContext() {
    identityDependsOnlyOnTheCryptoCore().check(productionClasses());
  }

  @Test
  void identityRule_rejectsAnIdentityClassThatReachesIntoAnAdapterOrAContext() {
    JavaClasses adapterOffender =
        new ClassFileImporter()
            .importClasses(IdentityAdapterFixture.class, BcAlgorithmProvider.class);
    JavaClasses contextOffender =
        new ClassFileImporter().importClasses(IdentityContextFixture.class, Peer.class);

    assertThatThrownBy(() -> identityDependsOnlyOnTheCryptoCore().check(adapterOffender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("IdentityAdapterFixture");
    assertThatThrownBy(() -> identityDependsOnlyOnTheCryptoCore().check(contextOffender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("IdentityContextFixture");
  }

  /**
   * TD173: every context logs, reads settings and schedules jobs through {@code ops}, so an edge
   * from {@code ops} into another context (or into the composition root {@code App}) closes a
   * package cycle. {@code core} is allowed: the {@code ServerContext} hub cycle is the accepted
   * remainder of TD173, not something this rule can cut.
   */
  static ArchRule opsUtilitiesDependOnlyOnCoreAndIdentity() {
    return noClasses()
        .that()
        .resideInAPackage("im.redpanda.ops")
        .should()
        .dependOnClassesThat(
            resideInAPackage("im.redpanda..")
                .and(
                    not(
                        resideInAnyPackage(
                            "im.redpanda.ops", "im.redpanda.core", "im.redpanda.identity.."))))
        .because(
            "every context depends on ops, so an edge from ops into a context other than the"
                + " core hub is a package cycle (TD173); drivers that need other contexts live in"
                + " ops.driver");
  }

  @Test
  void opsUtilitiesDoNotReachIntoOtherContexts() {
    opsUtilitiesDependOnlyOnCoreAndIdentity().check(productionClasses());
  }

  @Test
  void opsRule_rejectsAnOpsClassThatReachesIntoAContext() {
    JavaClasses offender = new ClassFileImporter().importClasses(OpsCycleFixture.class, Peer.class);

    assertThatThrownBy(() -> opsUtilitiesDependOnlyOnCoreAndIdentity().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("OpsCycleFixture");
  }

  // ===============================================================================================
  // MS-CA phase 1 (T189) — the crypto core, SPEC-crypto-agility §8.1 and §8.2.
  //
  // Which rule enforces which sentence of the spec:
  //
  //  §8.1 "org.bouncycastle.. and javax.crypto.. only in crypto.provider.bc"
  //         -> cryptoLibrariesAreUsedInTheAdapterPackageOnly()
  //  §8.1 "java.security.MessageDigest/SecureRandom only there and in identity.crypt";
  //       "the Security.addProvider calls move to the composition root"
  //         -> javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly() (all of java.security but its
  //            exception types, so Security, Signature, KeyFactory, Provider, spec.. as well),
  //            identityCryptTakesDigestAndRandomOfJavaSecurityOnly() (the second home gets the two
  //            classes the spec names, not the package; only the adapters have all of it)
  //  §8.1 package table, column "May depend on"
  //         -> cryptoPackagesFollowTheirDependencyTable(), onlyTheCompositionRootKnowsTheAdapters()
  //  §8.1 "identityIsALeafContext: allow identity -> crypto"
  //         -> identityDependsOnlyOnTheCryptoCore() (further up, next to the other context rules)
  //  §8.2 "SuiteId and AlgId are opaque types that offer only writeTo/readFrom to codecs"
  //         -> idsAreNamedByNumberInTheCryptoCoreOnly(), idsAreNotOnTheWireInPhaseOne()
  //  §8.2 "access to StandardSuites and to algorithm id constants is forbidden outside
  //       crypto.suite and the composition root"
  //         -> suitesAndRegistriesAreComposedInCryptoSuiteOnly(), isPackagePrivate(StandardSuites)
  //            (the constants live in StandardSuites; AlgId and SuiteId have none),
  //            idsDoNotLeaveTheCryptoCore() (no field or method of crypto.. that yields an id is
  //            used from outside), idTypesAreUnknownOutsideTheCryptoCore() (nor is an id handed
  //            out as a parameter: no class outside crypto.. references AlgId or SuiteId at all),
  //            idFieldsOfTheCryptoCoreAreClosedByVisibility() (and none is offered: never public,
  //            private in the ports package)
  //  §8.2 "switch over them is forbidden (no $SwitchMap synthetic for these types)"
  //         -> protocolCodeDoesNotAskASuiteWhatItIs(),
  //            nothingOutsideTheCryptoCoreBranchesOnTheLayer()
  //  §8 "protocol code depends on ports only", PLAN §2.9 "only the outer entry points call
  //       Protocol23Suites; codecs get their suite as a parameter"
  //         -> classesThatPickTheirSuiteThemselves() against PROTOCOL_23_ENTRY_POINTS,
  //            entryPointsKeepTheirSuiteToThemselves() (an entry point does not pass its suite on)
  //  §8.1 "one adapter class per algorithm" in crypto.provider.bc, reached through the ports
  //         -> portsAreImplementedInTheAdapterPackageOnly(),
  //            reflectionIsConfinedToTheWireRegistry() (no Proxy, no lookup by name)
  //  §8.1 "crypto packages ... only in crypto.provider.bc", for libraries that wrap crypto
  //         -> contextsUseTheLibrariesTheyUseToday() (whitelist; Guava's hashing is not on it)
  //  §8.2 "SuiteId and AlgId are opaque", for an id handed out under another type (Object, bytes,
  //       text, a number) whatever the member is called
  //         -> theCryptoCoreIsUsedThroughThePinnedMembersOnly() (outside crypto.. only the members
  //            of CRYPTO_MEMBERS_USED_OUTSIDE are accessed; the id and introspection rules above
  //            say what may never go on that list)
  //  §8.1 "CryptoUtils is dissolved"
  //         -> doesNotExist(CryptoUtils), hasNoMethodNamed(NodeId, the two BouncyCastle views)
  //
  // The spec lists five crypto packages; crypto.policy and crypto.proto arrive in phase 2 and are
  // deliberately not in CONTEXT_PACKAGES yet (an entry without classes would only hide a typo).
  //
  // All rules run on the production classes: every class file of the output directory, in whatever
  // package (allClassesUnder(productionClassesRoot())), so a facade around a crypto library in a
  // root package of its own (shim.Aes) is checked like any other class and is not in the context
  // map either. Tests are not imported: the golden test helpers and the adapter tests use
  // BouncyCastle on purpose, as the independent side of a comparison.
  //
  // What no rule here can see, because ArchUnit reads bytecode references and nothing else:
  //  - comments and javadoc;
  //  - what a string names: a lookup by name is not a reference. The doors are closed instead:
  //    reflectionIsConfinedToTheWireRegistry() forbids java.lang.reflect (Proxy, Method.invoke)
  //    and java.lang.invoke (MethodHandles) outside the one class that needs reflection, and
  //    Class.forName/ClassLoader.loadClass everywhere; the java.security rules keep Security and
  //    Provider out of protocol code, and portsAreImplementedInTheAdapterPackageOnly() keeps port
  //    classes in the adapters. What remains unseen: the name inside a META-INF/services file (a
  //    resource, not a class; the class it names must implement AlgorithmProvider, so the port
  //    rule catches it unless it lives in the adapters), what the reflection home itself does,
  //    and code that is not a class file of this module (see "what a library does inside").
  //  - branching that leaves no reference: an if/else chain over equals(), a Map keyed by id, and
  //    comparisons of toString() values. AlgId, SuiteId and the suite records have a toString()
  //    and a hashCode() like every object (the ids' toString() shows the raw value; their
  //    hashCode() mixes it, see AlgId/SuiteId). A call through a crypto type
  //    (`linkSuite.toString()`) names that type and fails theCryptoCoreIsUsedThroughThePinned-
  //    MembersOnly(), but one through Object (`Object o = suite; o.toString()`), String.valueOf
  //    (Object), Objects.hashCode(Object) or string concatenation (invokedynamic) does not name
  //    its receiver's type, so `String.valueOf(suite).contains("X25519")` passes every rule. A new
  //    member of the crypto core that hands out an id under another type — `Object idObject()`,
  //    `byte[] idBytes()`, `String name(Suite)`, `int idLength(Suite)` — is caught on its first
  //    use from outside, whatever it returns and whatever it is called: only the members of
  //    CRYPTO_MEMBERS_USED_OUTSIDE may be accessed there.
  //  - ids encoded as other types: a public enum, int or String constant in im.redpanda.crypto
  //    that stands for an algorithm or a suite. javac inlines int and String constants, so their
  //    use leaves no reference at all; an enum constant is a reference, but to a type no rule
  //    knows as an id. The one exception is a switch over such an enum outside the crypto core: its
  //    $SwitchMap$im$redpanda$crypto$... synthetic is caught by
  //    nothingOutsideTheCryptoCoreBranchesOnTheLayer().
  //  - instanceof and pattern matching on the suite record types (`suite instanceof LinkSuite`).
  //    Tolerated on purpose: the record types are the public vocabulary of protocol code, the
  //    layer of a suite is its type (see nothingOutsideTheCryptoCoreBranchesOnTheLayer()), and a
  //    type test tells the layer — which the static type said already — but not the algorithm or
  //    the registry row; all rows of one layer share one record type. A rule against it would
  //    forbid the type and so the port access the type exists for.
  //  - what a library does inside: the rules see which library classes production names, not what
  //    those classes do. The crypto packages are held to the whitelists of
  //    cryptoPackagesFollowTheirDependencyTable(), everything else to the third-party packages it
  //    uses today (contextsUseTheLibrariesTheyUseToday()): a transitive jar that is on the compile
  //    class path anyway (Guava's com.google.common.hash via mapdb, kotlin.random, commons-lang3)
  //    fails the rule on first use, not only a pom.xml change. What would pass is crypto offered
  //    in a listed package; none offers any today (Guava's com.google.common.io.ByteSource.hash
  //    takes a com.google.common.hash.HashFunction, which is not listed).
  //  - the JDK's own hashing outside java.security: UUID.nameUUIDFromBytes (MD5) is closed like
  //    MessageDigest (javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()); java.util.zip's
  //    CRC32/Adler32 are checksums, not crypto, and stay allowed.
  // ===============================================================================================

  private static final String CRYPTO_CORE = "im.redpanda.crypto..";
  private static final String ADAPTERS = "im.redpanda.crypto.provider.bc..";
  private static final String IDENTITY_CRYPT = "im.redpanda.identity.crypt..";

  /** The composition-root classes that may name an adapter: {@code App} and its nested classes. */
  private static final String COMPOSITION_ROOT = "im\\.redpanda\\.App(\\$.*)?";

  /**
   * The part of the JDK the pure crypto packages may use (MS-CA §8.1 "JDK", narrowed): the language
   * itself ({@code java.lang} without {@code reflect}/{@code invoke}/{@code ref}), collections and
   * {@code ServiceLoader} ({@code java.util..}) without its random number generators ({@code
   * Random}, {@code ThreadLocalRandom}, {@code SplittableRandom}, {@code java.util.random..}),
   * buffers ({@code java.nio}) and {@code java.nio.charset} — not channels, sockets or files — and
   * from {@code java.security} only the checked exception types the ports declare ({@code
   * GeneralSecurityException}, {@code InvalidKeyException}, ...). Everything that computes crypto
   * or makes randomness in the JDK — {@code MessageDigest}, {@code SecureRandom}, {@code
   * Signature}, {@code KeyAgreement}, {@code KeyPairGenerator}, {@code javax.crypto}, the
   * generators of {@code java.util} — and reflection stay out: they belong to an adapter.
   */
  private static final DescribedPredicate<JavaClass> PURE_JDK =
      resideInAnyPackage("java.lang", "java.util..", "java.nio", "java.nio.charset")
          .and(not(resideInAPackage("java.util.random..")))
          .and(not(assignableTo(java.util.random.RandomGenerator.class)))
          .or(resideInAPackage("java.security").and(assignableTo(Throwable.class)))
          .as(
              "the pure JDK (java.lang, java.util.. without its random generators, java.nio,"
                  + " java.nio.charset, java.security exceptions)");

  /**
   * What the registry generator {@code CryptoRegistry} (its {@code main}) needs beyond {@link
   * #PURE_JDK}: it writes the two registry files with {@code java.nio.file} ({@code Files}, {@code
   * Path}, {@code OpenOption}), whose {@code Files.writeString} throws {@code IOException}, and
   * prints their paths to {@code System.out}. Nothing else of {@code java.io}, and for that one
   * class only: the rest of {@code crypto.suite} touches no file.
   */
  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR_IO =
      belongToAnyOf(IOException.class, PrintStream.class).or(resideInAPackage("java.nio.file"));

  /** The registry generator, with nested classes. */
  private static final String REGISTRY_GENERATOR =
      "im\\.redpanda\\.crypto\\.suite\\.CryptoRegistry(\\$.*)?";

  /**
   * The dependency table of the crypto packages (SPEC-crypto-agility §8.1), as far as the packages
   * exist: the ports know only the pure JDK ({@link #PURE_JDK}), the registry only the ports, the
   * adapters only the ports (and their libraries). {@code crypto.suite} in particular must not see
   * an adapter: port implementations reach it through the {@code AlgorithmProvider} SPI.
   *
   * <p>Written as whitelists: whatever is not listed is forbidden, so a new library on the class
   * path (a JSON library in the registry generator, a logging facade in a port) fails the rule
   * without anybody having to think of it first. Ports and registry get the narrowed {@link
   * #PURE_JDK} (no {@code MessageDigest}, {@code SecureRandom}, {@code Signature}, {@code
   * KeyAgreement}, {@code KeyPairGenerator}, no reflection); only the adapters may use all of
   * {@code java..}, and {@code javax.crypto..} is named for them alone. {@link
   * #javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()} holds for the crypto packages as for
   * everybody else.
   */
  static ArchRule cryptoPackagesFollowTheirDependencyTable() {
    String libraries = "the libraries are reached through im.redpanda.crypto.provider.bc only";
    ArchRule ports =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto")
            .should()
            .onlyDependOnClassesThat(resideInAPackage("im.redpanda.crypto").or(PURE_JDK))
            .because("the crypto ports depend on the JDK only (MS-CA §8.1); " + libraries);
    String registry =
        "the registry is pure composition over the ports (MS-CA §8.1): no adapter, no other"
            + " context, no library; "
            + libraries;
    ArchRule suites =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.suite")
            .and()
            .haveNameNotMatching(REGISTRY_GENERATOR)
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.suite").or(PURE_JDK))
            .because(registry);
    ArchRule generator =
        classes()
            .that()
            .haveNameMatching(REGISTRY_GENERATOR)
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.suite")
                    .or(PURE_JDK)
                    .or(REGISTRY_GENERATOR_IO))
            .because(registry + "; the generator writes the registry files");
    ArchRule adapters =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.provider.bc")
            .should()
            .onlyDependOnClassesThat()
            .resideInAnyPackage(
                "im.redpanda.crypto",
                "im.redpanda.crypto.provider.bc",
                "java..",
                "javax.crypto..",
                "org.bouncycastle..")
            .because(
                "an adapter implements ports and wraps a library (MS-CA §8.1); it knows neither"
                    + " the registry nor any context");
    return CompositeArchRule.of(ports).and(suites).and(generator).and(adapters);
  }

  /**
   * SPEC-crypto-agility §8.1 and acceptance criterion 2: no class outside {@code
   * crypto.provider.bc} refers to BouncyCastle or {@code javax.crypto}.
   */
  static ArchRule cryptoLibrariesAreUsedInTheAdapterPackageOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(ADAPTERS)
        .should()
        .dependOnClassesThat()
        .resideInAnyPackage("org.bouncycastle..", "javax.crypto..")
        .because(
            "BouncyCastle and javax.crypto live in im.redpanda.crypto.provider.bc only (MS-CA"
                + " §8.1); everything else uses the ports of im.redpanda.crypto. ArchUnit reads"
                + " bytecode, so an import, a fully qualified name in code, a type in a signature"
                + " and a method reference are all the same to it");
  }

  /**
   * SPEC-crypto-agility §8.1 names {@code MessageDigest} and {@code SecureRandom}; this forbids the
   * whole of {@code java.security} except its exception types, which also keeps {@code
   * Security.addProvider}, {@code Signature}, {@code KeyFactory}, {@code KeyPairGenerator}, {@code
   * Provider} and {@code java.security.spec} out of protocol code. The exception types ({@code
   * GeneralSecurityException}, {@code InvalidKeyException}, ...) are the failure signalling of the
   * ports and therefore allowed everywhere. The rule also covers the ports package, the registry
   * and the composition root: none of them is exempt. What {@code identity.crypt} may take is the
   * subject of {@link #identityCryptTakesDigestAndRandomOfJavaSecurityOnly()}.
   *
   * <p>The JDK hashes in one place outside {@code java.security}: {@code UUID.nameUUIDFromBytes} is
   * MD5 behind a {@code java.util} name. Production does not use it, so it gets the same two homes
   * as {@code MessageDigest}.
   */
  static ArchRule javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackages(ADAPTERS, IDENTITY_CRYPT)
        .should()
        .dependOnClassesThat(
            resideInAPackage("java.security..").and(not(assignableTo(Throwable.class))))
        .orShould()
        .callMethod(UUID.class, "nameUUIDFromBytes", byte[].class)
        .because(
            "randomness and hashing have two homes, the adapters and identity.crypt"
                + " (SecureRandoms, Sha256Hash), and the JCA provider is installed by the adapter"
                + " package (MS-CA §8.1, TD320); outside them java.security is its exception"
                + " types and nothing else, and UUID.nameUUIDFromBytes (MD5) is hashing too");
  }

  /**
   * SPEC-crypto-agility §8.1 gives {@code identity.crypt} two classes of {@code java.security},
   * {@code MessageDigest} ({@code Sha256Hash}, {@code Utils}) and {@code SecureRandom} ({@code
   * SecureRandoms}) — not the package. Without this rule the exemption of {@link
   * #javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()} would let a class placed here install a
   * provider or make a {@code Signature} of its own. Only the adapter package has all of {@code
   * java.security}.
   *
   * <p>The two classes come with their default provider: the {@code getInstance} overloads that
   * name a provider ({@code MessageDigest.getInstance("SHA-256", "BC")}) would reach the adapters'
   * BouncyCastle by a string, so only the one-argument {@code MessageDigest.getInstance} is
   * allowed. Randomness is {@code new SecureRandom()} and nothing else (PLAN §2.8: no {@code
   * getInstanceStrong()}, no {@code getInstance("DRBG")} — the golden tests fix the random stream
   * through the default instance): every static {@code SecureRandom.getInstance*} and the seeding
   * constructor are closed. The overloads that take a {@code Provider} object are closed by the
   * type already.
   */
  private static final DescribedPredicate<JavaAccess<?>> NOT_THE_DEFAULT_DIGEST_OR_RANDOM =
      DescribedPredicate.describe(
          "MessageDigest.getInstance(.., provider), SecureRandom.getInstance*(..) or new"
              + " SecureRandom(seed)",
          access ->
              access.getTarget() instanceof CodeUnitAccessTarget target
                  && ((access.getTargetOwner().isEquivalentTo(java.security.MessageDigest.class)
                          && access.getName().equals("getInstance")
                          && target.getRawParameterTypes().size() > 1)
                      || (access.getTargetOwner().isEquivalentTo(java.security.SecureRandom.class)
                          && (access.getName().startsWith("getInstance")
                              || (access.getName().equals(JavaConstructor.CONSTRUCTOR_NAME)
                                  && !target.getRawParameterTypes().isEmpty())))));

  static ArchRule identityCryptTakesDigestAndRandomOfJavaSecurityOnly() {
    return noClasses()
        .that()
        .resideInAPackage(IDENTITY_CRYPT)
        .should()
        .dependOnClassesThat(
            resideInAPackage("java.security..")
                .and(not(assignableTo(Throwable.class)))
                .and(not(equivalentTo(java.security.MessageDigest.class)))
                .and(not(equivalentTo(java.security.SecureRandom.class))))
        .orShould()
        .accessTargetWhere(NOT_THE_DEFAULT_DIGEST_OR_RANDOM)
        .because(
            "identity.crypt is the home of hashing and randomness outside the adapters and of"
                + " nothing else (MS-CA §8.1): of java.security it takes MessageDigest,"
                + " SecureRandom and exception types, with the default provider and randomness"
                + " by new SecureRandom() only (PLAN §2.8); providers, signatures and key"
                + " factories belong to im.redpanda.crypto.provider.bc");
  }

  /** Both halves of the {@code java.security} sentence of §8.1, checked and reported together. */
  static ArchRule javaSecurityIsConfinedToItsTwoHomes() {
    return CompositeArchRule.of(javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly())
        .and(identityCryptTakesDigestAndRandomOfJavaSecurityOnly());
  }

  /**
   * TD320: the adapter package is named in exactly one place outside itself, the composition root
   * ({@code im.redpanda.App} installs the BouncyCastle provider through {@code
   * BcProviderRegistration}). Everybody else gets port implementations through the {@code
   * AlgorithmProvider} SPI, so swapping or adding a provider touches the root and nothing else.
   *
   * <p>The exemption is the class {@code App} (with its nested classes), not the package {@code
   * im.redpanda}: any other class put there would otherwise be a second root by location alone. A
   * new root class (a start check, say) goes into {@link #COMPOSITION_ROOT} on purpose.
   */
  static ArchRule onlyTheCompositionRootKnowsTheAdapters() {
    return noClasses()
        .that()
        .haveNameNotMatching(COMPOSITION_ROOT)
        .and()
        .resideOutsideOfPackage(ADAPTERS)
        .should()
        .dependOnClassesThat()
        .resideInAPackage(ADAPTERS)
        .because(
            "the adapters are wired in the composition root and nowhere else (MS-CA §8.1, TD320);"
                + " a context that names an adapter has bypassed the ports");
  }

  /**
   * An access to one of the named members of {@code type} or of a subtype of it. "Access" is
   * ArchUnit's {@link JavaAccess}: a method or constructor call, a method or constructor reference
   * ({@code AlgId::of} compiles to {@code invokedynamic}, which a rule on calls alone would miss)
   * or a field access. Subtypes matter because a call through a record ({@code linkSuite.name()})
   * targets the record, not the interface that declares the method.
   */
  private static DescribedPredicate<JavaAccess<?>> member(Class<?> type, String... names) {
    Set<String> wanted = Set.of(names);
    return DescribedPredicate.describe(
        type.getSimpleName() + "." + String.join("/", names),
        access ->
            wanted.contains(access.getName()) && access.getTargetOwner().isAssignableTo(type));
  }

  private static DescribedPredicate<JavaAccess<?>> constructorOf(Class<?> type) {
    return DescribedPredicate.describe(
        "new " + type.getSimpleName() + "(..)",
        access ->
            access.getName().equals(JavaConstructor.CONSTRUCTOR_NAME)
                && access.getTargetOwner().isEquivalentTo(type));
  }

  /** {@code algId()} of anything the crypto core declares: ports, key handles, the scheme. */
  private static final DescribedPredicate<JavaAccess<?>> ALG_ID_OF_A_CRYPTO_TYPE =
      DescribedPredicate.describe(
          "algId() of a port, a key handle or the signature scheme",
          access ->
              access.getName().equals("algId")
                  && Stream.of(
                          Stream.of(access.getTargetOwner()),
                          access.getTargetOwner().getAllRawSuperclasses().stream(),
                          access.getTargetOwner().getAllRawInterfaces().stream())
                      .flatMap(types -> types)
                      .anyMatch(resideInAPackage(CRYPTO_CORE)));

  /**
   * §8.2: an id is a token. Only the registry, the adapters and the ports package itself turn a
   * number into an {@code AlgId} or a {@code SuiteId}.
   */
  static ArchRule idsAreNamedByNumberInTheCryptoCoreOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(member(AlgId.class, "of").or(member(SuiteId.class, "of")))
        .because(
            "AlgId and SuiteId are opaque (MS-CA §8.2): protocol code gets a typed suite and never"
                + " names an algorithm or a suite by number — a new algorithm is one adapter and"
                + " one registry row. Calls and method references are both covered");
  }

  /**
   * §8.2 gives codecs {@code writeTo}/{@code readFrom}. Phase 1 has no codec that may use them:
   * protocol 23 carries no algorithm or suite id anywhere, and one appearing on the wire would
   * break "byte-identical". Phase 2 (protocol 24, suite-tagged formats) opens this rule for the
   * codecs that then carry an id — as a list of classes, like {@link #PROTOCOL_23_ENTRY_POINTS}.
   */
  static ArchRule idsAreNotOnTheWireInPhaseOne() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(
            member(AlgId.class, "readFrom", "writeTo")
                .or(member(SuiteId.class, "readFrom", "writeTo")))
        .because(
            "no wire format of protocol 23 carries an AlgId or a SuiteId (MS-CA phase 1 is"
                + " byte-identical); phase 2 opens this for the codecs of the suite-tagged"
                + " formats");
  }

  private static final DescribedPredicate<JavaClass> AN_ID_TYPE =
      equivalentTo(AlgId.class).or(equivalentTo(SuiteId.class));

  /**
   * A field whose type mentions {@code AlgId} or {@code SuiteId}: the type itself, an array of it
   * or a type argument ({@code List<AlgId>}, {@code Map<SuiteId, LinkSuite>}).
   */
  private static final DescribedPredicate<JavaField> HOLD_AN_ID =
      DescribedPredicate.describe(
          "hold an AlgId or a SuiteId",
          field -> field.getType().getAllInvolvedRawTypes().stream().anyMatch(AN_ID_TYPE));

  /**
   * A read of a field, or a call of or reference to a method, that a class of {@code
   * im.redpanda.crypto..} declares and that yields an {@code AlgId} or a {@code SuiteId} —
   * directly, as an array or as a type argument. The generic signature is only known where ArchUnit
   * can resolve the member; the raw type of the access is checked in any case.
   */
  private static final DescribedPredicate<JavaAccess<?>> AN_ID_HELD_BY_THE_CRYPTO_CORE =
      DescribedPredicate.describe(
          "a field or method of im.redpanda.crypto.. that yields an AlgId or a SuiteId",
          access -> {
            AccessTarget target = access.getTarget();
            JavaClass declaringClass =
                target.resolveMember().map(member -> member.getOwner()).orElse(target.getOwner());
            if (!resideInAPackage(CRYPTO_CORE).test(declaringClass)) {
              return false;
            }
            Stream<JavaClass> yielded;
            if (target instanceof FieldAccessTarget field) {
              yielded =
                  Stream.concat(
                      field.getRawType().getAllInvolvedRawTypes().stream(),
                      field.resolveMember().stream()
                          .flatMap(f -> f.getType().getAllInvolvedRawTypes().stream()));
            } else if (target instanceof CodeUnitAccessTarget codeUnit) {
              yielded =
                  Stream.concat(
                      codeUnit.getRawReturnType().getAllInvolvedRawTypes().stream(),
                      codeUnit.resolveMember().stream()
                          .flatMap(c -> c.getReturnType().getAllInvolvedRawTypes().stream()));
            } else {
              yielded = Stream.empty();
            }
            return yielded.anyMatch(AN_ID_TYPE);
          });

  /**
   * §8.2 "access to algorithm id constants is forbidden outside {@code crypto.suite}": the rules
   * above close the known doors ({@code of}, {@code readFrom}, {@code algId()}, {@code id()}) by
   * name. This one closes the doors that yield an id by type — a class in the crypto core that
   * publishes ids as constants ({@code CryptoIds.X25519}), in a collection, or through a method of
   * any name whose result type is or contains {@code AlgId}/{@code SuiteId}. Outside {@code
   * im.redpanda.crypto..} nobody reads such a field or calls such a method. An id handed out under
   * another static type ({@code Object}, {@code byte[]}, {@code String}, {@code int}) is no id by
   * type; that door is closed by {@link #theCryptoCoreIsUsedThroughThePinnedMembersOnly()}, and
   * this rule keeps an id-yielding member off its list.
   */
  static ArchRule idsDoNotLeaveTheCryptoCore() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(AN_ID_HELD_BY_THE_CRYPTO_CORE)
        .because(
            "outside im.redpanda.crypto.. nobody can name an algorithm or a suite id (MS-CA §8.2):"
                + " protocol code holds typed suites and ports, and an id it cannot get is an id"
                + " it cannot branch on");
  }

  /**
   * A call of or reference to a method of {@code im.redpanda.crypto..} that takes an {@code AlgId}
   * or a {@code SuiteId} in a parameter — directly, as an array or as a type argument ({@code
   * Consumer<AlgId>}). ArchUnit folds a lambda body into its enclosing method and does not report
   * the lambda's parameter types, so {@code each(id -> out.append(String.valueOf(id)))} names the
   * id type nowhere in the caller; the method it hands the lambda to does.
   */
  private static final DescribedPredicate<JavaAccess<?>> AN_ID_HANDED_OUT_BY_THE_CRYPTO_CORE =
      DescribedPredicate.describe(
          "a method of im.redpanda.crypto.. that takes an AlgId or a SuiteId in a parameter",
          access -> {
            if (!(access.getTarget() instanceof CodeUnitAccessTarget target)) {
              return false;
            }
            JavaClass declaringClass =
                target.resolveMember().map(member -> member.getOwner()).orElse(target.getOwner());
            if (!resideInAPackage(CRYPTO_CORE).test(declaringClass)) {
              return false;
            }
            return Stream.concat(
                    target.getRawParameterTypes().stream()
                        .flatMap(type -> type.getAllInvolvedRawTypes().stream()),
                    target.resolveMember().stream()
                        .flatMap(codeUnit -> codeUnit.getParameterTypes().stream())
                        .flatMap(type -> type.getAllInvolvedRawTypes().stream()))
                .anyMatch(AN_ID_TYPE);
          });

  /**
   * The rule above sees an id that a class takes out of the crypto core as a result. An id handed
   * out as a parameter — a visitor {@code IdVisitor.each(Consumer<AlgId>)} in the ports package
   * that transport uses to fill a {@code Map<AlgId, String>} — yields nothing and passes it. So
   * this one asks the plain question: outside {@code im.redpanda.crypto..} no class depends on
   * {@code AlgId} or {@code SuiteId} at all (field, parameter, return or local type, type argument,
   * access), and none calls a method of the crypto core that hands it one as a parameter (which
   * catches the lambda whose parameter ArchUnit does not report, see {@link
   * #AN_ID_HANDED_OUT_BY_THE_CRYPTO_CORE}). Phase 2 whitelists the codecs that write ids onto the
   * wire, like {@link #idsAreNotOnTheWireInPhaseOne()}.
   */
  static ArchRule idTypesAreUnknownOutsideTheCryptoCore() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .dependOnClassesThat(AN_ID_TYPE)
        .orShould()
        .accessTargetWhere(AN_ID_HANDED_OUT_BY_THE_CRYPTO_CORE)
        .because(
            "outside im.redpanda.crypto.. nobody holds an algorithm or a suite id (MS-CA §8.2),"
                + " however it got there; phase 2 opens this for the codecs that write ids");
  }

  /**
   * The same sentence from the side of the declaration, so that a published constant fails before
   * anybody uses it: no field of the crypto core that holds an id is public or protected, and in
   * the ports package {@code im.redpanda.crypto} such a field is private (today: the record
   * components of the key handles; fields javac generates, such as the {@code val$id} of an
   * anonymous class that captures an id, are not declarations and are left out). The registry and
   * the adapters keep their package-private constants ({@code StandardSuites.L_P23}, {@code
   * BcX25519.ALG_ID}); those packages are closed by {@link
   * #suitesAndRegistriesAreComposedInCryptoSuiteOnly()}, {@link #isPackagePrivate(String)} and
   * {@link #onlyTheCompositionRootKnowsTheAdapters()}.
   */
  static ArchRule idFieldsOfTheCryptoCoreAreClosedByVisibility() {
    String why =
        "an id constant of the crypto core is visible to its own package at most (MS-CA §8.2):"
            + " a public one would be a name for an algorithm that protocol code can branch on";
    ArchRule neverPublished =
        fields()
            .that()
            .areDeclaredInClassesThat()
            .resideInAPackage(CRYPTO_CORE)
            .and(HOLD_AN_ID)
            .should()
            .notBePublic()
            .andShould()
            .notBeProtected()
            .because(why);
    ArchRule privateInThePorts =
        fields()
            .that()
            .areDeclaredInClassesThat()
            .resideInAPackage("im.redpanda.crypto")
            .and(HOLD_AN_ID)
            .and()
            .doNotHaveModifier(JavaModifier.SYNTHETIC)
            .should()
            .bePrivate()
            .because(why);
    return CompositeArchRule.of(neverPublished).and(privateInThePorts);
  }

  /**
   * §8.2: the registry is the one place that composes algorithms into suites. A context that builds
   * a {@code LinkSuite} or a {@code SuiteRegistry} of its own has made its own registry row. (Tests
   * do exactly that for the fake suite {@code 0xFF01}; tests are not imported here.)
   */
  static ArchRule suitesAndRegistriesAreComposedInCryptoSuiteOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackage("im.redpanda.crypto.suite")
        .should()
        .accessTargetWhere(
            member(SuiteRegistry.class, "builder")
                .or(constructorOf(LinkSuite.class))
                .or(constructorOf(OnionSuite.class))
                .or(constructorOf(E2eSuite.class))
                .or(constructorOf(SignatureScheme.class)))
        .orShould()
        .dependOnClassesThat()
        .areAssignableTo(SuiteRegistry.Builder.class)
        .because(
            "suites and the registry are composed in im.redpanda.crypto.suite and nowhere else"
                + " (MS-CA §8.2); constructor calls and constructor references are both covered");
  }

  /**
   * §8.2 "access to {@code StandardSuites} is forbidden outside {@code crypto.suite}": the compiler
   * enforces it as long as the class is package-private, so that is what is pinned. (The spec also
   * lets the composition root in; with the {@code AlgorithmProvider} SPI of PLAN §2.3 it has no
   * need.) Reflection past the visibility ({@code setAccessible}) is closed by {@link
   * #reflectionIsConfinedToTheWireRegistry()}.
   */
  static ArchRule isPackagePrivate(String className) {
    return classes()
        .that()
        .haveFullyQualifiedName(className)
        .should()
        .bePackagePrivate()
        .because(
            "the registry rows and their id constants are closed by visibility (MS-CA §8.2):"
                + " protocol code asks Protocol23Suites for a typed suite");
  }

  /**
   * §8.2 "ArchUnit cannot see branching, so the rule is enforced structurally": what cannot be seen
   * is an {@code if} over what a suite is, so the questions themselves are closed. Protocol code
   * receives a typed suite and reads ports and lengths from it; it has no reason to ask for the
   * suite's id, name or layer, for the algorithm of a port or key, or for the list of shipped
   * suites (that is the selector's question in phase 2, inside {@code im.redpanda.crypto..}).
   */
  static ArchRule protocolCodeDoesNotAskASuiteWhatItIs() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(
            member(SuiteId.class, "layer", "isTestOnly")
                .or(member(Suite.class, "layer", "name", "id"))
                .or(member(SignatureScheme.class, "name"))
                .or(member(SuiteRegistry.class, "algorithmName", "shipped"))
                .or(ALG_ID_OF_A_CRYPTO_TYPE))
        .because(
            "protocol code gets a typed suite and must not branch on what it is (MS-CA §8.2); the"
                + " accessors that would let it are closed outside im.redpanda.crypto.. — which"
                + " also covers the branches ArchUnit cannot see (if chains, name comparisons)");
  }

  /**
   * §8.2 "no {@code $SwitchMap} synthetic for these types". {@code AlgId} and {@code SuiteId} are
   * final classes without constants, so {@code Layer} is the only crypto type a classic {@code
   * switch} can run over; javac compiles that to a synthetic class with a static field {@code
   * $SwitchMap$im$redpanda$crypto$Layer}.
   *
   * <p>That field alone would miss a Java 21 pattern switch ({@code case null}, guards, {@code case
   * Layer l}), which compiles to {@code invokedynamic} without a switch map. So the second half
   * forbids naming {@code Layer} at all: together with {@link
   * #protocolCodeDoesNotAskASuiteWhatItIs()}, which closes {@code Suite.layer()} and {@code
   * SuiteId.layer()}, protocol code has no way to get hold of a {@code Layer} value to branch on.
   */
  static ArchRule nothingOutsideTheCryptoCoreBranchesOnTheLayer() {
    String why =
        "the layer of a suite is given by its type (LinkSuite, OnionSuite, E2eSuite), never by a"
            + " switch (MS-CA §8.2). Not visible to ArchUnit: if/else chains, toString()"
            + " comparisons, and Java 21 pattern switches (invokedynamic, no $SwitchMap) — the"
            + " ban on the Layer type itself is what covers the latter";
    ArchRule noSwitchMap =
        noFields()
            .that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackage(CRYPTO_CORE)
            .should()
            .haveNameMatching("\\$SwitchMap\\$im\\$redpanda\\$crypto\\$.*")
            .because(why);
    ArchRule noLayer =
        noClasses()
            .that()
            .resideOutsideOfPackage(CRYPTO_CORE)
            .should()
            .dependOnClassesThat()
            .areAssignableTo(Layer.class)
            .because(why);
    return CompositeArchRule.of(noSwitchMap).and(noLayer);
  }

  /**
   * The classes that answer "which suite?" themselves while the node speaks protocol 23 (PLAN §2.4,
   * §2.9): the outer entry points of each context. Everything below them — the codecs and the key
   * schedule — receives its suite as a parameter, which is what lets the fake suite {@code 0xFF01}
   * run through the real codecs and what phase 2 needs when the suite depends on the peer.
   *
   * <p>Adding a class here is a decision, not a formality: prefer passing the suite down.
   */
  private static final List<String> PROTOCOL_23_ENTRY_POINTS =
      List.of(
          // the composition root: its start check builds the registry by asking for every suite
          // in use (06 round 1, App.touchCryptoRegistry); it passes no suite on
          "im.redpanda.App",
          "im.redpanda.identity.NodeId", // the identity's signature scheme and onion key agreement
          "im.redpanda.mailbox.OutboundAuth", // default constructor: the verifier of the scheme
          "im.redpanda.mailbox.ReturnPath", // key length of a hop descriptor
          "im.redpanda.routing.GarlicMessage", // constructors that build or parse for protocol 23
          "im.redpanda.routing.GarlicRouter", // peels flaschenpost layers
          "im.redpanda.routing.ReverseGarlic", // builds the reply onion
          "im.redpanda.transport.PeerInHandshake"); // the link suite of a handshake

  /** Codecs that take their suite as a parameter (PLAN §2.9) and so must never be entry points. */
  private static final List<String> SUITE_PARAMETERISED_CODECS =
      List.of(
          "im.redpanda.transport.GcmFramedStreams",
          "im.redpanda.transport.LinkKeySchedule",
          "im.redpanda.routing.FlaschenpostV2");

  /**
   * Top-level classes outside {@code crypto.suite} that refer to {@code Protocol23Suites} in any
   * way (call, method reference, class literal), nested classes counted under their top-level
   * class.
   */
  static SortedSet<String> classesThatPickTheirSuiteThemselves(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (javaClass.getPackageName().equals("im.redpanda.crypto.suite")) {
        continue;
      }
      boolean namesTheAccessor =
          javaClass.getDirectDependenciesFromSelf().stream()
              .anyMatch(
                  dependency -> dependency.getTargetClass().isEquivalentTo(Protocol23Suites.class));
      if (namesTheAccessor) {
        JavaClass topLevel = javaClass;
        while (topLevel.getEnclosingClass().isPresent()) {
          topLevel = topLevel.getEnclosingClass().get();
        }
        result.add(topLevel.getName());
      }
    }
    return result;
  }

  /** §8.1 "CryptoUtils is dissolved": what step 07 of T189 deleted stays deleted. */
  static ArchRule doesNotExist(String className) {
    return noClasses()
        .should()
        .haveFullyQualifiedName(className)
        .because(
            "it was dissolved into the crypto ports and their adapters (MS-CA §8.1); a class of"
                + " that name coming back means a second home for crypto primitives");
  }

  static ArchRule hasNoMethodNamed(Class<?> owner, String... names) {
    return noMethods()
        .that()
        .areDeclaredIn(owner)
        .should()
        .haveNameMatching(String.join("|", names))
        .because(
            owner.getSimpleName()
                + " hands out key handles of the crypto ports, not library key objects (MS-CA"
                + " §8.1); the BouncyCastle views were bridges that ended with phase 1");
  }

  private static final String DISSOLVED_CRYPTO_UTILS = "im.redpanda.identity.crypt.CryptoUtils";
  private static final String STANDARD_SUITES = "im.redpanda.crypto.suite.StandardSuites";

  @Test
  void theCryptoLibrariesAreUsedInTheAdapterPackageOnly() {
    cryptoLibrariesAreUsedInTheAdapterPackageOnly().check(productionClasses());
  }

  @Test
  void libraryRule_rejectsImportsAndFullyQualifiedNames_andLeavesTheAdaptersAlone() {
    JavaClasses offenders =
        new ClassFileImporter()
            .importClasses(
                TransportCryptoLibraryFixture.class,
                RoutingCryptoFixture.class,
                BcProviderRegistration.class,
                Peer.class);

    assertThatThrownBy(() -> cryptoLibrariesAreUsedInTheAdapterPackageOnly().check(offenders))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportCryptoLibraryFixture.javaxCrypto")
        .hasMessageContaining("TransportCryptoLibraryFixture.bouncyCastle()")
        .hasMessageContaining("TransportCryptoLibraryFixture.bouncyCastleByFullName")
        .hasMessageContaining("org.bouncycastle.util.Arrays")
        .hasMessageContaining("RoutingCryptoFixture.ownCipher")
        .hasMessageContaining("javax.crypto.Cipher")
        .hasMessageContaining("RoutingCryptoFixture.libraryKey")
        .hasMessageContaining("org.bouncycastle.crypto.params.X25519PublicKeyParameters")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the adapter package is where the libraries belong")
                    .doesNotContain("BcProviderRegistration")
                    .doesNotContain("TransportCryptoLibraryFixture.secureRandom")
                    .doesNotContain("TransportCryptoLibraryFixture.exceptionsAreFine"));
  }

  @Test
  void javaSecurityIsExceptionTypesOnlyOutsideTheAdaptersAndIdentityCrypt() {
    javaSecurityIsConfinedToItsTwoHomes().check(productionClasses());
  }

  /**
   * {@code identity.crypt} is exempt from the general rule and gets exactly its two classes; the
   * real {@code SecureRandoms} and {@code Sha256Hash} pass, and so does the adapter package with
   * {@code Security.addProvider}.
   */
  @Test
  void javaSecurityRule_givesIdentityCryptDigestAndRandomAndNothingElse() {
    JavaClasses offenders =
        new ClassFileImporter()
            .importClasses(
                IdentityCryptJcaFixture.class,
                SecureRandoms.class,
                Sha256Hash.class,
                BcProviderRegistration.class,
                Peer.class);

    javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly().check(offenders);
    assertThatThrownBy(() -> javaSecurityIsConfinedToItsTwoHomes().check(offenders))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("IdentityCryptJcaFixture.ownProvider")
        .hasMessageContaining("java.security.Security.addProvider")
        .hasMessageContaining("java.security.Provider")
        .hasMessageContaining("IdentityCryptJcaFixture.ownSignature")
        .hasMessageContaining("java.security.Signature.getInstance")
        .as("the default provider only: no provider named by a string")
        .hasMessageContaining("IdentityCryptJcaFixture.digestByProviderName")
        .hasMessageContaining("IdentityCryptJcaFixture.randomByProviderName")
        .as("randomness by new SecureRandom() only (PLAN §2.8)")
        .hasMessageContaining("IdentityCryptJcaFixture.strongRandom")
        .hasMessageContaining("java.security.SecureRandom.getInstanceStrong")
        .hasMessageContaining("IdentityCryptJcaFixture.drbgRandom")
        .hasMessageContaining("IdentityCryptJcaFixture.seededRandom")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the two allowances, exception types, real classes and the adapters")
                    .doesNotContain("allowedDigest")
                    .doesNotContain("allowedRandom")
                    .doesNotContain("GeneralSecurityException")
                    .doesNotContain("NoSuchAlgorithmException")
                    .doesNotContain("<im.redpanda.identity.crypt.SecureRandoms.")
                    .doesNotContain("<im.redpanda.identity.crypt.Sha256Hash.")
                    .doesNotContain("BcProviderRegistration"));
  }

  @Test
  void javaSecurityRule_rejectsRandomnessHashingAndProviders_andAllowsExceptionTypes() {
    JavaClasses offenders =
        new ClassFileImporter()
            .importClasses(
                TransportCryptoLibraryFixture.class,
                RoutingCryptoFixture.class,
                CompositionRootCryptoFixture.class,
                BcProviderRegistration.class,
                SecureRandoms.class);

    assertThatThrownBy(() -> javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly().check(offenders))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportCryptoLibraryFixture.secureRandom")
        .hasMessageContaining("java.security.SecureRandom")
        .hasMessageContaining("TransportCryptoLibraryFixture.messageDigest")
        .hasMessageContaining("java.security.MessageDigest")
        .hasMessageContaining("TransportCryptoLibraryFixture.jcaProviders")
        .hasMessageContaining("java.security.Security")
        .hasMessageContaining("RoutingCryptoFixture.ownRandom")
        .hasMessageContaining("RoutingCryptoFixture.ownDigest")
        .hasMessageContaining("CompositionRootCryptoFixture.ownRandom")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("exception types are allowed anywhere, everything in the two homes")
                    .doesNotContain("exceptionsAreFine")
                    .doesNotContain("NoSuchAlgorithmException")
                    .doesNotContain("GeneralSecurityException")
                    .doesNotContain("InvalidKeyException")
                    .doesNotContain("BcProviderRegistration")
                    .doesNotContain("<im.redpanda.identity.crypt.SecureRandoms."));
  }

  @Test
  void theCryptoPackagesFollowTheirDependencyTable() {
    cryptoPackagesFollowTheirDependencyTable().check(productionClasses());
  }

  /**
   * One real class per crypto package and the registry generator, so that no part of the rule is
   * vacuous, plus the offender and what it refers to.
   */
  private static JavaClasses cryptoClassesWith(Class<?>... offenderAndTargets) {
    List<Class<?>> classes =
        new ArrayList<>(
            List.of(AlgId.class, LinkSuite.class, CryptoRegistry.class, BcAlgorithmProvider.class));
    classes.addAll(List.of(offenderAndTargets));
    return new ClassFileImporter().importClasses(classes);
  }

  @Test
  void cryptoRule_theRealClassesAlonePassTheSelfTestSetup() {
    cryptoPackagesFollowTheirDependencyTable().check(cryptoClassesWith());
  }

  @Test
  void cryptoRule_rejectsAPortsClassThatUsesALibrary() {
    JavaClasses offender = cryptoClassesWith(PortsDependencyFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(PortsDependencyFixture.class.getName())
        .hasMessageContaining("com.google.gson.Gson");
  }

  @Test
  void cryptoRule_rejectsAPortsClassThatComputesCryptoOrReflects() {
    JavaClasses offender = cryptoClassesWith(PortsJdkFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(PortsJdkFixture.class.getName())
        .hasMessageContaining("java.security.MessageDigest")
        .hasMessageContaining("java.lang.reflect.Method")
        .as("java.util.. without its random generators, java.nio without channels")
        .hasMessageContaining("java.util.concurrent.ThreadLocalRandom")
        .hasMessageContaining("java.util.SplittableRandom")
        .hasMessageContaining("java.nio.channels.SocketChannel");
  }

  @Test
  void cryptoRule_rejectsASuiteClassThatReachesIntoAContext() {
    JavaClasses offender = cryptoClassesWith(SuiteDependencyFixture.class, FlaschenpostV2.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(SuiteDependencyFixture.class.getName())
        .hasMessageContaining(FlaschenpostV2.class.getName());
  }

  @Test
  void cryptoRule_rejectsASuiteClassThatComputesCryptoOrReflects() {
    JavaClasses offender = cryptoClassesWith(SuiteJdkFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(SuiteJdkFixture.class.getName())
        .hasMessageContaining("java.security.MessageDigest")
        .hasMessageContaining("java.lang.reflect.Method")
        .hasMessageContaining("java.util.Random")
        .hasMessageContaining("java.util.random.RandomGenerator")
        .as("java.nio.file is the registry generator's, not the package's")
        .hasMessageContaining("java.nio.file.Files")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<im.redpanda.crypto.suite.CryptoRegistry."));
  }

  @Test
  void cryptoRule_rejectsAnAdapterClassThatKnowsTheRegistry() {
    JavaClasses offender =
        cryptoClassesWith(AdapterDependencyFixture.class, Protocol23Suites.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(AdapterDependencyFixture.class.getName())
        .hasMessageContaining(Protocol23Suites.class.getName());
  }

  @Test
  void cryptoRule_rejectsAnAdapterClassThatKnowsAContext() {
    JavaClasses offender = cryptoClassesWith(AdapterContextFixture.class, Peer.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(AdapterContextFixture.class.getName())
        .hasMessageContaining(Peer.class.getName());
  }

  @Test
  void theAdaptersAreKnownToTheCompositionRootOnly() {
    onlyTheCompositionRootKnowsTheAdapters().check(productionClasses());
  }

  /**
   * The root, {@code App}, may name the adapter package (that is its job); any other class may not,
   * not even one in the root's package. {@code CompositionRootCryptoFixture} sits in {@code
   * im.redpanda} and registers the provider, and gets no randomness of its own either; {@code
   * RoutingCryptoFixture} and {@code TransportCryptoLibraryFixture} each name an adapter from a
   * context.
   */
  @Test
  void adapterRule_letsTheRootRegisterTheProviderAndNobodyElse() {
    // Peer: a class outside the root that names no adapter, so the adapter rule has a subject
    JavaClasses root =
        new ClassFileImporter().importClasses(App.class, BcProviderRegistration.class, Peer.class);
    JavaClasses besideTheRoot =
        new ClassFileImporter()
            .importClasses(
                CompositionRootCryptoFixture.class, BcProviderRegistration.class, Peer.class);
    JavaClasses context =
        new ClassFileImporter()
            .importClasses(
                RoutingCryptoFixture.class,
                TransportCryptoLibraryFixture.class,
                BcAlgorithmProvider.class,
                NodeId.class);

    onlyTheCompositionRootKnowsTheAdapters().check(root);
    assertThatThrownBy(() -> onlyTheCompositionRootKnowsTheAdapters().check(besideTheRoot))
        .isInstanceOf(AssertionError.class)
        .as("the package of the root is no exemption, App is")
        .hasMessageContaining("CompositionRootCryptoFixture.register")
        .hasMessageContaining(BcProviderRegistration.class.getName());
    assertThatThrownBy(
            () -> javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly().check(besideTheRoot))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("CompositionRootCryptoFixture.ownRandom")
        .hasMessageContaining("java.security.SecureRandom")
        .satisfies(
            e ->
                assertThat(e.getMessage()).doesNotContain("CompositionRootCryptoFixture.register"));
    assertThatThrownBy(() -> onlyTheCompositionRootKnowsTheAdapters().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("RoutingCryptoFixture.adapter")
        .hasMessageContaining("TransportCryptoLibraryFixture.adapter")
        .hasMessageContaining("im.redpanda.crypto.provider.bc.BcAlgorithmProvider");
  }

  @Test
  void idsAreOpaqueOutsideTheCryptoCore() {
    CompositeArchRule.of(idsAreNamedByNumberInTheCryptoCoreOnly())
        .and(idsAreNotOnTheWireInPhaseOne())
        .and(idsDoNotLeaveTheCryptoCore())
        .and(idTypesAreUnknownOutsideTheCryptoCore())
        .and(idFieldsOfTheCryptoCoreAreClosedByVisibility())
        .check(productionClasses());
  }

  @Test
  void suitesAndRegistriesAreComposedInCryptoSuiteOnly_andStandardSuitesIsClosed() {
    CompositeArchRule.of(suitesAndRegistriesAreComposedInCryptoSuiteOnly())
        .and(isPackagePrivate(STANDARD_SUITES))
        .check(productionClasses());
  }

  @Test
  void protocolCodeDoesNotAskASuiteWhatItIs_norBranchOnTheLayer() {
    CompositeArchRule.of(protocolCodeDoesNotAskASuiteWhatItIs())
        .and(nothingOutsideTheCryptoCoreBranchesOnTheLayer())
        .check(productionClasses());
  }

  /**
   * {@code TransportOpaqueIdFixture} with the synthetic class javac made for its {@code switch},
   * and one real class of the crypto core and of the registry, which the rules must leave alone
   * although they do all of this.
   */
  private static JavaClasses opaqueIdOffender() throws ClassNotFoundException {
    return new ClassFileImporter()
        .importClasses(
            TransportOpaqueIdFixture.class,
            Class.forName(TransportOpaqueIdFixture.class.getName() + "$1"),
            SuiteId.class,
            SuiteRegistry.class,
            Protocol23Suites.class,
            BcAlgorithmProvider.class);
  }

  @Test
  void opaqueIdRules_rejectNamingAnIdByNumberOrPuttingItOnTheWire() throws Exception {
    JavaClasses offender = opaqueIdOffender();

    assertThatThrownBy(() -> idsAreNamedByNumberInTheCryptoCoreOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture.algIdByNumber")
        .hasMessageContaining("TransportOpaqueIdFixture.suiteIdByNumber")
        .as("a method reference is not a call, and still an access")
        .hasMessageContaining("TransportOpaqueIdFixture.algIdByMethodReference")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("BcAlgorithmProvider"));
    assertThatThrownBy(() -> idsAreNotOnTheWireInPhaseOne().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture.algIdFromTheWire")
        .hasMessageContaining("TransportOpaqueIdFixture.algIdOntoTheWire")
        .hasMessageContaining("TransportOpaqueIdFixture.suiteIdFromTheWire")
        .hasMessageContaining("TransportOpaqueIdFixture.suiteIdOntoTheWire");
  }

  /**
   * The offender publishes ids from the ports package and a transport class takes them — without
   * {@code AlgId.of}, {@code readFrom} or any accessor the rules by name know.
   */
  @Test
  void opaqueIdRules_rejectAnIdPublishedByTheCryptoCoreAndItsUseOutside() throws Exception {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                TransportOpaqueIdFixture.class,
                PublicIdConstantsFixture.class,
                AlgId.class,
                PublicKey.class,
                SuiteRegistry.class,
                Class.forName(STANDARD_SUITES),
                BcAlgorithmProvider.class,
                Class.forName("im.redpanda.crypto.provider.bc.BcX25519"));

    assertThatThrownBy(() -> idsDoNotLeaveTheCryptoCore().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture.algIdConstantOfTheCore")
        .hasMessageContaining("PublicIdConstantsFixture.X25519")
        .hasMessageContaining("TransportOpaqueIdFixture.suiteIdConstantOfTheCore")
        .hasMessageContaining("PublicIdConstantsFixture.L_P23")
        .as("a List<AlgId> is an id by its generic signature only")
        .hasMessageContaining("TransportOpaqueIdFixture.idsInACollection")
        .hasMessageContaining("TransportOpaqueIdFixture.idFromAMethod")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the crypto core itself, and protocol code that reads ports from a suite")
                    .doesNotContain("Method <im.redpanda.crypto.")
                    .doesNotContain("Constructor <im.redpanda.crypto.")
                    .doesNotContain("TransportOpaqueIdFixture.suiteOfItsOwn"));
    assertThatThrownBy(() -> idFieldsOfTheCryptoCoreAreClosedByVisibility().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PublicIdConstantsFixture.X25519")
        .hasMessageContaining("PublicIdConstantsFixture.L_P23")
        .hasMessageContaining("PublicIdConstantsFixture.ALL")
        .hasMessageContaining("PublicIdConstantsFixture.AS_ARRAY")
        .hasMessageContaining("PublicIdConstantsFixture.PACKAGE_PRIVATE")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("private fields anywhere; package-private ones of registry and adapters")
                    .doesNotContain("PublicIdConstantsFixture.PRIVATE")
                    .doesNotContain("PublicKey.algId")
                    .doesNotContain("StandardSuites")
                    .doesNotContain("BcX25519")
                    .doesNotContain("SuiteRegistry"));
  }

  /**
   * The transport fixture gets its ids as a lambda parameter from a visitor of the ports package
   * and keeps them in a {@code Map<AlgId, String>}: nothing it reads or calls yields an id, so only
   * the reference to the type itself shows it.
   */
  @Test
  void idTypeRule_rejectsAnIdHandedOutAsAParameter() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                TransportIdParameterFixture.class, PublicIdConstantsFixture.class, AlgId.class);

    assertThatThrownBy(() -> idTypesAreUnknownOutsideTheCryptoCore().check(offender))
        .isInstanceOf(AssertionError.class)
        .as("a Map<AlgId, String> names the id type by its generic signature only")
        .hasMessageContaining("TransportIdParameterFixture.namesById")
        .as("a lambda's parameter is not reported; handing the lambda to the visitor is")
        .hasMessageContaining("TransportIdParameterFixture.collectNames()> calls method")
        .hasMessageContaining("TransportIdParameterFixture.printIds(java.lang.StringBuilder)>")
        .as("a parameter of its own")
        .hasMessageContaining("TransportIdParameterFixture.nameOf(im.redpanda.crypto.AlgId)>")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the crypto core itself may know its ids")
                    .doesNotContain("Method <im.redpanda.crypto.")
                    .doesNotContain("Field <im.redpanda.crypto.")
                    .doesNotContain("Class <im.redpanda.crypto."));
  }

  /**
   * An anonymous class of the ports package that captures an id gets a synthetic, package-private
   * {@code val$id} field from javac. It is no declaration anybody wrote or can read from outside,
   * so the visibility rule leaves it alone. ({@code PublicKey} is imported so that the rule for the
   * ports package has a field to check.)
   */
  @Test
  void visibilityRule_leavesTheFieldsJavacGeneratesAlone() throws Exception {
    Class<?> anonymous = Class.forName(PublicIdConstantsFixture.class.getName() + "$1");
    JavaClasses captured = new ClassFileImporter().importClasses(anonymous, PublicKey.class);

    assertThat(captured.get(anonymous).getFields())
        .as("javac still generates the field this test is about")
        .anyMatch(
            field ->
                field.getModifiers().contains(JavaModifier.SYNTHETIC)
                    && field.getRawType().isEquivalentTo(AlgId.class));
    idFieldsOfTheCryptoCoreAreClosedByVisibility().check(captured);
  }

  @Test
  void compositionRule_rejectsASuiteASchemeOrARegistryBuiltOutsideCryptoSuite() throws Exception {
    JavaClasses offender = opaqueIdOffender();

    assertThatThrownBy(() -> suitesAndRegistriesAreComposedInCryptoSuiteOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture.registryOfItsOwn")
        .hasMessageContaining("TransportOpaqueIdFixture.suiteOfItsOwn")
        .hasMessageContaining("TransportOpaqueIdFixture.schemeOfItsOwn")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("reading a suite and the registry's own code are fine")
                    .doesNotContain("nameOfASuite")
                    .doesNotContain("Method <im.redpanda.crypto.suite.")
                    .doesNotContain("Constructor <im.redpanda.crypto.suite."));
    // LinkSuite is public, as every suite type is: the rule does tell the difference
    assertThatThrownBy(
            () ->
                isPackagePrivate(LinkSuite.class.getName())
                    .check(new ClassFileImporter().importClasses(LinkSuite.class)))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(LinkSuite.class.getName());
  }

  @Test
  void introspectionRules_rejectAskingASuiteWhatItIsAndBranchingOnTheLayer() throws Exception {
    JavaClasses offender = opaqueIdOffender();

    assertThatThrownBy(() -> protocolCodeDoesNotAskASuiteWhatItIs().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture.layerOfAnId")
        .hasMessageContaining("TransportOpaqueIdFixture.testOnlyId")
        .hasMessageContaining("TransportOpaqueIdFixture.nameOfASuite")
        .hasMessageContaining("TransportOpaqueIdFixture.nameOfALinkSuite")
        .hasMessageContaining("TransportOpaqueIdFixture.nameOfTheScheme")
        .hasMessageContaining("TransportOpaqueIdFixture.algorithmOfAPort")
        .hasMessageContaining("TransportOpaqueIdFixture.algorithmOfAKey")
        .hasMessageContaining("TransportOpaqueIdFixture.algorithmName")
        .hasMessageContaining("TransportOpaqueIdFixture.shippedSuites")
        .hasMessageContaining("TransportOpaqueIdFixture.branchOnTheLayer")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("reading ports from a suite is what protocol code is meant to do")
                    .doesNotContain("TransportOpaqueIdFixture.suiteOfItsOwn"));
    assertThatThrownBy(() -> nothingOutsideTheCryptoCoreBranchesOnTheLayer().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportOpaqueIdFixture$1.$SwitchMap$im$redpanda$crypto$Layer")
        .hasMessageContaining("TransportOpaqueIdFixture.shippedSuites")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("Method <im.redpanda.crypto."));
  }

  @Test
  void onlyThePinnedEntryPointsPickTheirSuiteThemselves() {
    assertThat(classesThatPickTheirSuiteThemselves(productionClasses()))
        .as(
            "classes outside crypto.suite that refer to Protocol23Suites. A new one is a decision"
                + " (PLAN §2.9: codecs and key schedules get their suite as a parameter): pass"
                + " the suite down, or add the class to PROTOCOL_23_ENTRY_POINTS on purpose; a"
                + " missing one means the list is stale")
        .containsExactlyElementsOf(PROTOCOL_23_ENTRY_POINTS);
    assertThat(PROTOCOL_23_ENTRY_POINTS)
        .as("codecs take their suite as a parameter and never become entry points")
        .doesNotContainAnyElementsOf(SUITE_PARAMETERISED_CODECS);
    assertThat(productionClasses().stream().map(JavaClass::getName))
        .as("the codec list names real classes")
        .containsAll(SUITE_PARAMETERISED_CODECS);
  }

  @Test
  void entryPointList_noticesAClassThatPicksItsSuiteItself() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(RoutingCryptoFixture.class, FlaschenpostV2.class, CryptoRegistry.class);

    assertThat(classesThatPickTheirSuiteThemselves(offender))
        .as("the fixture is found; the codec and crypto.suite itself are not")
        .containsExactly(RoutingCryptoFixture.class.getName());
  }

  @Test
  void whatStepSevenDeletedStaysDeleted() {
    CompositeArchRule.of(doesNotExist(DISSOLVED_CRYPTO_UTILS))
        .and(hasNoMethodNamed(NodeId.class, "getEncryptionPubKey", "getEncryptionKey"))
        .check(productionClasses());
  }

  @Test
  void deletionRules_noticeAClassOrAMethodOfTheGivenName() {
    JavaClasses classes = new ClassFileImporter().importClasses(NodeId.class, Peer.class);

    assertThatThrownBy(() -> doesNotExist(Peer.class.getName()).check(classes))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(Peer.class.getName());
    assertThatThrownBy(
            () ->
                hasNoMethodNamed(NodeId.class, "encryptionPublicKey", "getEncryptionKey")
                    .check(classes))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("NodeId.encryptionPublicKey()");
  }

  // -----------------------------------------------------------------------------------------------
  // MS-CA phase 1, review round 1: doors that the rules above left open because they ask for named
  // types — a library that wraps crypto, a port implemented by reflection, an id handed out under
  // another type, a suite handed out by an entry point.
  // -----------------------------------------------------------------------------------------------

  /**
   * The third-party packages production outside {@code im.redpanda.crypto..} uses today, read off
   * the compiled classes (jdeps, 2026-12-15). Not on the list although on the compile class path
   * (transitively): Guava apart from {@code com.google.common.io} ({@code com.google.common.hash}
   * computes HMACs), kotlin-stdlib, commons-lang3/-text, eclipse-collections, apfloat, antlr,
   * jheaps. A package goes on the list with its first use, consciously; never a crypto library.
   */
  private static final String[] LIBRARIES_OF_THE_CONTEXTS = {
    "com.google.gson..", // JSON: settings, node info, outbound API
    "com.google.protobuf..", // wire messages, the generated im.redpanda.proto and outbound.v1
    "com.google.common.io", // Guava's ByteStreams in identity.crypt.Sha256Hash — this package only
    "org.apache.commons.pool2..", // transport.ByteBufferPool
    "org.apache.logging.log4j..", // logging
    "org.slf4j..", // logging
    "io.sentry..", // error reporting
    "org.jgrapht..", // routing.graph (jgrapht-core, jgrapht-io)
    "org.mapdb..", // stores
    "com.sun.net.httpserver..", // JDK module jdk.httpserver, updater.HTTPServer
    "lombok..", // @lombok.Generated on generated accessors
    "org.jetbrains.annotations..", // @NotNull (annotations-13.0, via kotlin-stdlib)
  };

  /**
   * SPEC-crypto-agility §8.1 "crypto libraries only in {@code crypto.provider.bc}", for libraries
   * the rule of {@link #cryptoLibrariesAreUsedInTheAdapterPackageOnly()} does not name: Guava is on
   * the compile class path through mapdb, and {@code Hashing.hmacSha256(key).hashBytes(data)} in
   * transport would be a MAC of its own without any pom.xml change. So the classes outside the
   * crypto core get a whitelist like the crypto packages have one: {@code im.redpanda..}, the JDK's
   * {@code java..} (whose crypto parts have rules of their own) and {@link
   * #LIBRARIES_OF_THE_CONTEXTS}.
   */
  static ArchRule contextsUseTheLibrariesTheyUseToday() {
    return classes()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .onlyDependOnClassesThat(
            resideInAnyPackage("im.redpanda..", "java..")
                .or(resideInAnyPackage(LIBRARIES_OF_THE_CONTEXTS)))
        .because(
            "crypto is reached through the ports (MS-CA §8.1), and a library on the class path"
                + " can wrap crypto (Guava's com.google.common.hash is there through mapdb); a"
                + " third-party package production starts to use goes on LIBRARIES_OF_THE_CONTEXTS"
                + " on purpose, a crypto library never");
  }

  /** The one production class that reflects (over its own constant fields), with nested classes. */
  private static final String REFLECTION_HOME = "im\\.redpanda\\.core\\.WireRegistry(\\$.*)?";

  private static final DescribedPredicate<JavaAccess<?>> A_CLASS_BY_NAME =
      DescribedPredicate.describe(
          "Class.forName or ClassLoader.loadClass/findClass/findSystemClass/defineClass",
          access ->
              (access.getName().equals("forName")
                      && access.getTargetOwner().isEquivalentTo(Class.class))
                  || (Set.of("loadClass", "findClass", "findSystemClass", "defineClass")
                          .contains(access.getName())
                      && access.getTargetOwner().isAssignableTo(ClassLoader.class)));

  /**
   * A port implemented outside the adapters does not need to name an adapter, a library or an id:
   * {@code Proxy.newProxyInstance(loader, new Class<?>[] {Aead.class}, handler)} is an {@code Aead}
   * that the real codecs accept, and {@code Class.forName("javax.crypto.Cipher")} plus {@code
   * Method.invoke} is {@code javax.crypto} without a reference to it. Production reflects in one
   * place, {@code core.WireRegistry} (its own {@code Field}s); {@code dht.nodeinfo.NodeInfoModel}
   * names {@code java.lang.reflect.Type} for Gson's {@code TypeToken}, a marker interface without
   * behaviour, which is therefore allowed everywhere.
   *
   * <p>Lambdas, string concatenation, records and pattern switches compile to {@code invokedynamic}
   * with bootstrap methods of {@code java.lang.invoke} ({@code LambdaMetafactory}, {@code
   * StringConcatFactory}, {@code ObjectMethods}, {@code SwitchBootstraps}); ArchUnit does not
   * report those as dependencies, so only code that names {@code java.lang.invoke} itself fails
   * ({@code MethodHandles.lookup()}). Loading a class by name is forbidden everywhere, the
   * reflection home included.
   */
  static ArchRule reflectionIsConfinedToTheWireRegistry() {
    String why =
        "the crypto ports are implemented by the adapters and reached through the registry (MS-CA"
            + " §8.1): a Proxy, a method handle or a class loaded by name implements or calls"
            + " crypto without any reference the other rules could see; production reflects in"
            + " core.WireRegistry only";
    ArchRule noReflection =
        noClasses()
            .that()
            .haveNameNotMatching(REFLECTION_HOME)
            .should()
            .dependOnClassesThat(
                resideInAnyPackage("java.lang.reflect..", "java.lang.invoke..")
                    .and(not(equivalentTo(java.lang.reflect.Type.class))))
            .because(why);
    ArchRule noClassByName = noClasses().should().accessTargetWhere(A_CLASS_BY_NAME).because(why);
    return CompositeArchRule.of(noReflection).and(noClassByName);
  }

  /** The ports of {@code im.redpanda.crypto} and the SPI that hands them out. */
  private static final List<Class<?>> PORTS =
      List.of(
          Aead.class,
          Kdf.class,
          DiffieHellman.class,
          Signer.class,
          Verifier.class,
          Kem.class,
          AlgorithmProvider.class);

  private static final DescribedPredicate<JavaClass> IMPLEMENT_OR_EXTEND_A_PORT =
      DescribedPredicate.describe(
          "implement or extend a crypto port",
          javaClass ->
              PORTS.stream()
                  .anyMatch(
                      port -> javaClass.isAssignableTo(port) && !javaClass.isEquivalentTo(port)));

  /**
   * SPEC-crypto-agility §8.1 "one adapter class per algorithm" in {@code crypto.provider.bc}: a
   * class (anonymous and nested ones included) that implements a port, or an interface that extends
   * one, lives there. Lambdas cannot implement a port: none is a functional interface. Test fakes
   * ({@code TestSuites}, the {@code 0xFF01} suite) live in the test tree and are not imported.
   */
  static ArchRule portsAreImplementedInTheAdapterPackageOnly() {
    return classes()
        .that(IMPLEMENT_OR_EXTEND_A_PORT)
        .should()
        .resideInAPackage(ADAPTERS)
        .because(
            "the ports are implemented by the adapters (MS-CA §8.1); a port implementation"
                + " elsewhere is crypto of its own that the real codecs would accept");
  }

  /**
   * The members of {@code im.redpanda.crypto..} that production outside it uses today, as {@code
   * owner.member(parameter types)} with the owner as the call site names it (the static type of the
   * receiver, {@code LinkSuite.aead()} rather than the component it implements). Read off the
   * compiled classes (2026-12-15) and kept exact in both directions: {@link
   * #theCryptoCoreIsUsedThroughThePinnedMembersOnly()} rejects a member that is not on it, the
   * production test a member on it that nobody uses any more. Today: the three protocol-23
   * accessors, the ports and sizes a suite carries, the operations of the ports and the key
   * handles, and the provider registration of the composition root. {@code
   * AeadAuthenticationException} is only caught, which is no member access. A member goes on the
   * list with its first use, on purpose; never one that yields an id or tells what a suite is
   * ({@link #idsDoNotLeaveTheCryptoCore()}, {@link #protocolCodeDoesNotAskASuiteWhatItIs()} hold
   * for the list as for everything else).
   */
  private static final SortedSet<String> CRYPTO_MEMBERS_USED_OUTSIDE =
      Stream.of(
              members(Protocol23Suites.class, "link()", "onion()", "signature()"),
              members(LinkSuite.class, "keyAgreement()", "aead()", "kdf()"),
              members(OnionSuite.class, "keyAgreement()", "aead()", "kdf()", "cellSize()"),
              members(SignatureScheme.class, "signer()", "verifier()"),
              members(
                  Aead.class,
                  "keyLength()",
                  "nonceLength()",
                  "tagLength()",
                  "seal(byte[], byte[], byte[], byte[])",
                  "open(byte[], byte[], byte[], byte[])"),
              members(Kdf.class, "extract(byte[], byte[])", "expand(byte[], byte[], int)"),
              members(
                  DiffieHellman.class,
                  "generateKeyPair()",
                  "deriveKeyPair(byte[], byte[])",
                  "keyPairFromPrivate(byte[])",
                  "publicKey(byte[])",
                  "publicKeyLength()",
                  "agree(PrivateKey, PublicKey)"),
              members(
                  Signer.class,
                  "generateKeyPair()",
                  "deriveKeyPair(byte[], byte[])",
                  "keyPairFromPrivate(byte[])",
                  "sign(PrivateKey, byte[])"),
              members(
                  Verifier.class,
                  "publicKey(byte[])",
                  "publicKeyLength()",
                  "signatureLength()",
                  "verify(PublicKey, byte[], byte[])"),
              members(KeyPair.class, "publicKey()", "privateKey()"),
              members(PublicKey.class, "bytes()"),
              members(PrivateKey.class, "bytes()"),
              members(BcProviderRegistration.class, "ensureRegistered()"))
          .flatMap(list -> list)
          .collect(Collectors.toCollection(TreeSet::new));

  private static Stream<String> members(Class<?> owner, String... signatures) {
    return Stream.of(signatures).map(signature -> owner.getName() + "." + signature);
  }

  /**
   * The key of {@link #CRYPTO_MEMBERS_USED_OUTSIDE}: the owner the access names, the member and,
   * for a method or constructor, its parameter types — so an overload ({@code
   * Aead.keyLength(Suite)}) is a member of its own.
   */
  private static String memberKey(AccessTarget target) {
    String parameters =
        target instanceof CodeUnitAccessTarget codeUnit
            ? codeUnit.getRawParameterTypes().stream()
                .map(JavaClass::getSimpleName)
                .collect(Collectors.joining(", ", "(", ")"))
            : "";
    return target.getOwner().getName() + "." + target.getName() + parameters;
  }

  /**
   * An access to a member of {@code im.redpanda.crypto..}: the owner the access names is in the
   * core, or the member it resolves to is declared there.
   */
  private static boolean targetsTheCryptoCore(JavaAccess<?> access) {
    AccessTarget target = access.getTarget();
    return resideInAPackage(CRYPTO_CORE).test(target.getOwner())
        || target
            .resolveMember()
            .map(m -> resideInAPackage(CRYPTO_CORE).test(m.getOwner()))
            .orElse(false);
  }

  private static final DescribedPredicate<JavaAccess<?>> A_CRYPTO_MEMBER_OFF_THE_LIST =
      DescribedPredicate.describe(
          "a member of im.redpanda.crypto.. that is not on CRYPTO_MEMBERS_USED_OUTSIDE",
          access ->
              targetsTheCryptoCore(access)
                  && !CRYPTO_MEMBERS_USED_OUTSIDE.contains(memberKey(access.getTarget())));

  /** The members of the crypto core that classes outside it access, as {@link #memberKey}. */
  static SortedSet<String> cryptoMembersUsedOutside(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        continue;
      }
      for (JavaAccess<?> access : javaClass.getAccessesFromSelf()) {
        if (targetsTheCryptoCore(access)) {
          result.add(memberKey(access.getTarget()));
        }
      }
    }
    return result;
  }

  /**
   * §8.2 "AlgId and SuiteId are opaque": the id rules know an id by its type, and an id handed out
   * as something else is no id type any more — an {@code Object} that is an {@code AlgId} (made
   * text by {@code String.valueOf}), its encoding as {@code byte[]}, {@code s.id().toString()}
   * under the name {@code name}, {@code s.id().hashCode()} as an {@code idLength}. No rule over
   * result types or member names can tell these from {@code keyLength()}. So the question is turned
   * around: outside {@code im.redpanda.crypto..} a class accesses the members of {@link
   * #CRYPTO_MEMBERS_USED_OUTSIDE} and no other (call, method reference, field access, constructor;
   * {@code Object}'s methods through a crypto type included). A new member — whatever it returns
   * and whatever it is called — fails on its first use from outside until it is put on the list,
   * where a reviewer sees it.
   */
  static ArchRule theCryptoCoreIsUsedThroughThePinnedMembersOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(A_CRYPTO_MEMBER_OFF_THE_LIST)
        .because(
            "an id handed out as an Object, bytes, text or a number is still an id to branch on"
                + " (MS-CA §8.2); protocol code uses the crypto core through the members of"
                + " CRYPTO_MEMBERS_USED_OUTSIDE, and a new one goes on that list on purpose");
  }

  /** The suite types and the ports: what an entry point has and must not pass on. */
  private static final DescribedPredicate<JavaClass> A_SUITE_OR_A_PORT =
      DescribedPredicate.describe(
          "a suite or a port",
          javaClass ->
              Stream.concat(
                      Stream.of(
                          Suite.class,
                          LinkSuite.class,
                          OnionSuite.class,
                          E2eSuite.class,
                          SignatureScheme.class),
                      PORTS.stream())
                  .anyMatch(javaClass::isAssignableTo));

  private static final DescribedPredicate<JavaMethod> YIELD_A_SUITE_OR_A_PORT =
      DescribedPredicate.describe(
          "yield a suite or a port (directly, as an array or as a type argument)",
          method ->
              Stream.concat(
                      Stream.of(method.getRawReturnType().getBaseComponentType()),
                      method.getReturnType().getAllInvolvedRawTypes().stream())
                  .anyMatch(A_SUITE_OR_A_PORT));

  private static final DescribedPredicate<JavaField> HOLD_A_SUITE_OR_A_PORT =
      DescribedPredicate.describe(
          "hold a suite or a port",
          field ->
              Stream.concat(
                      Stream.of(field.getRawType().getBaseComponentType()),
                      field.getType().getAllInvolvedRawTypes().stream())
                  .anyMatch(A_SUITE_OR_A_PORT));

  /**
   * {@link #classesThatPickTheirSuiteThemselves(JavaClasses)} counts who names {@code
   * Protocol23Suites}. An entry point that made its accessor public ({@code
   * PeerInHandshake.protocol23LinkSuite()}) would pick the suite for every caller without any of
   * them naming it. So the entry points keep what they picked to themselves: their methods that
   * return a suite or a port, and their fields that hold one, are private (nested classes
   * included). Passing a suite down as an argument is the intended way and stays open.
   */
  static ArchRule entryPointsKeepTheirSuiteToThemselves(List<String> entryPoints) {
    String names =
        entryPoints.stream()
            .map(name -> name.replace(".", "\\.") + "(\\$.*)?")
            .reduce((a, b) -> a + "|" + b)
            .orElseThrow();
    String why =
        "only the protocol-23 entry points pick their suite (PLAN §2.9); one that hands it out"
            + " makes every caller an entry point nobody listed";
    ArchRule accessors =
        methods()
            .that()
            .areDeclaredInClassesThat()
            .haveNameMatching(names)
            .and(YIELD_A_SUITE_OR_A_PORT)
            .should()
            .bePrivate()
            .because(why);
    ArchRule fields =
        fields()
            .that()
            .areDeclaredInClassesThat()
            .haveNameMatching(names)
            .and(HOLD_A_SUITE_OR_A_PORT)
            .should()
            .bePrivate()
            .because(why);
    return CompositeArchRule.of(accessors).and(fields);
  }

  @Test
  void theContextsUseTheLibrariesTheyUseToday() {
    contextsUseTheLibrariesTheyUseToday().check(productionClasses());
  }

  @Test
  void libraryWhitelist_rejectsAHashOfGuava_andTheMd5OfUuid() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportHiddenCryptoFixture.class, Peer.class);

    assertThatThrownBy(() -> contextsUseTheLibrariesTheyUseToday().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportHiddenCryptoFixture.guavaHmac")
        .hasMessageContaining("com.google.common.hash.Hashing")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("a listed library, the JDK and the codebase itself are fine")
                    .doesNotContain("TransportHiddenCryptoFixture.allowedLibrary")
                    .doesNotContain("Peer."));
    assertThatThrownBy(() -> javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportHiddenCryptoFixture.md5Uuid")
        .hasMessageContaining("java.util.UUID.nameUUIDFromBytes");
  }

  @Test
  void reflectionIsConfinedToTheWireRegistry_andPortsToTheAdapters() {
    CompositeArchRule.of(reflectionIsConfinedToTheWireRegistry())
        .and(portsAreImplementedInTheAdapterPackageOnly())
        .check(productionClasses());
  }

  /**
   * The fixture builds an {@code Aead} by {@code Proxy}, reaches {@code javax.crypto.Cipher} by
   * name in three ways and implements a port in an anonymous class; its lambda, string
   * concatenation, record and pattern switch compile to {@code java.lang.invoke} bootstraps and
   * must pass. {@code PeerInHandshake} is there for a real class with lambdas of its own.
   */
  @Test
  void reflectionAndPortRules_rejectAProxyALookupByNameAndAPortOfItsOwn() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                TransportHiddenCryptoFixture.class,
                TransportHiddenCryptoFixture.OwnAead.class,
                TransportHiddenCryptoFixture.OwnKdf.class,
                TransportHiddenCryptoFixture.Pair.class,
                PeerInHandshake.class);

    assertThatThrownBy(() -> reflectionIsConfinedToTheWireRegistry().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportHiddenCryptoFixture.aeadByProxy")
        .hasMessageContaining("java.lang.reflect.Proxy")
        .hasMessageContaining("TransportHiddenCryptoFixture.cipherByName")
        .hasMessageContaining("java.lang.Class.forName")
        .hasMessageContaining("java.lang.reflect.Method.invoke")
        .hasMessageContaining("TransportHiddenCryptoFixture.cipherByLoader")
        .hasMessageContaining("java.lang.ClassLoader.loadClass")
        .hasMessageContaining("TransportHiddenCryptoFixture.cipherByHandle")
        .hasMessageContaining("java.lang.invoke.MethodHandles.lookup")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("compiler-generated invokedynamic and Gson's Type token are no reflection")
                    .doesNotContain("allowedInvokedynamic")
                    .doesNotContain("Pair")
                    .doesNotContain("PeerInHandshake")
                    .doesNotContain("allowedTypeToken"));
    assertThatThrownBy(() -> portsAreImplementedInTheAdapterPackageOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(TransportHiddenCryptoFixture.class.getName() + "$OwnAead")
        .hasMessageContaining(TransportHiddenCryptoFixture.class.getName() + "$OwnKdf");
  }

  @Test
  void theCryptoCoreIsUsedThroughThePinnedMembersOnly_andTheListIsNotStale() {
    theCryptoCoreIsUsedThroughThePinnedMembersOnly().check(productionClasses());
    assertThat(CRYPTO_MEMBERS_USED_OUTSIDE)
        .as(
            "members on CRYPTO_MEMBERS_USED_OUTSIDE that no production class outside the crypto"
                + " core uses any more: the list is stale")
        .isSubsetOf(cryptoMembersUsedOutside(productionClasses()));
  }

  /**
   * The four doors of review round 1b: an id as {@code Object}, as bytes, as text under the name
   * {@code name}, as a number under a {@code ...Length} name — plus {@code toString()} through the
   * static type of a suite record. Reading ports and sizes from a suite stays allowed.
   */
  @Test
  void pinnedMemberRule_rejectsAnIdHandedOutUnderAnyTypeOrName() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                TransportIdLeakFixture.class,
                PortsIdLeakFixture.class,
                SuiteIdLeakFixture.class,
                LinkSuite.class,
                Aead.class,
                DiffieHellman.class);

    assertThatThrownBy(() -> theCryptoCoreIsUsedThroughThePinnedMembersOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportIdLeakFixture.idAsObject()> calls method <")
        .hasMessageContaining("PortsIdLeakFixture.idObject()")
        .hasMessageContaining("TransportIdLeakFixture.idAsBytes()> calls method <")
        .hasMessageContaining("PortsIdLeakFixture.idBytes()")
        .hasMessageContaining("SuiteIdLeakFixture.name(im.redpanda.crypto.suite.Suite)")
        .hasMessageContaining("SuiteIdLeakFixture.idLength(im.redpanda.crypto.suite.Suite)")
        .hasMessageContaining("TransportIdLeakFixture.suiteByItsText")
        .hasMessageContaining("LinkSuite.toString()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the pinned members, and the crypto core among itself")
                    .doesNotContain("allowedKeyLength")
                    .doesNotContain("Method <im.redpanda.crypto."));
    assertThat(cryptoMembersUsedOutside(offender))
        .as("the key format of the list, for a pinned and an unpinned member")
        .contains(
            "im.redpanda.crypto.Aead.keyLength()",
            "im.redpanda.crypto.suite.SuiteIdLeakFixture.name(Suite)");
  }

  @Test
  void theEntryPointsKeepTheirSuiteToThemselves() {
    entryPointsKeepTheirSuiteToThemselves(PROTOCOL_23_ENTRY_POINTS).check(productionClasses());
  }

  @Test
  void entryPointRule_rejectsASuiteOrAPortHandedOutByAnEntryPoint() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(EntryPointSuiteFixture.class, EntryPointSuiteFixture.Nested.class);

    assertThatThrownBy(
            () ->
                entryPointsKeepTheirSuiteToThemselves(
                        List.of(EntryPointSuiteFixture.class.getName()))
                    .check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("EntryPointSuiteFixture.protocol23LinkSuite()")
        .hasMessageContaining("EntryPointSuiteFixture.aead()")
        .hasMessageContaining("EntryPointSuiteFixture.signer()")
        .hasMessageContaining("EntryPointSuiteFixture.published")
        .hasMessageContaining("EntryPointSuiteFixture$Nested.onion()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("private accessors and fields, and taking a suite as a parameter, are fine")
                    .doesNotContain("EntryPointSuiteFixture.ownSuite")
                    .doesNotContain("EntryPointSuiteFixture.linkSuite")
                    .doesNotContain("EntryPointSuiteFixture.seal"));
  }

  @Test
  void onlyTheCompositionRootStartsTheOpsDrivers() {
    ArchRule rule =
        noClasses()
            .that()
            .resideOutsideOfPackages("im.redpanda", "im.redpanda.ops.driver")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("im.redpanda.ops.driver..")
            .because(
                "the drivers reach into transport and routing; a context depending on them would"
                    + " turn ops.driver into the next cycle hub (TD173)");

    rule.check(productionClasses());
  }

  /**
   * TD174: the persisted composition-root state and its codec helpers must not know any context
   * beyond the shared leaves. Until T136 {@code LocalSettings} encoded the routing node graph
   * itself ({@code core -> routing.graph}); the graph now has its own file in {@code
   * routing.graph}. {@code ServerContext}/{@code Server} stay the accepted hub (TD173 remainder).
   */
  @Test
  void persistedSettingsDoNotDependOnAnyContext() {
    String stateHelpers = "im\\.redpanda\\.core\\.(LocalSettings|StateFormat|NodeIdCodec)(\\$.*)?";
    String opsLeaves = "im\\.redpanda\\.ops\\.(Settings|SystemUpTimeData|Log)(\\$.*)?";
    ArchRule rule =
        noClasses()
            .that()
            .haveNameMatching(stateHelpers)
            .should()
            .dependOnClassesThat(
                resideInAPackage("im.redpanda..")
                    .and(not(resideInAnyPackage("im.redpanda.identity..")))
                    .and(not(HasName.Predicates.nameMatching(stateHelpers)))
                    .and(not(HasName.Predicates.nameMatching(opsLeaves))))
            .because(
                "the node graph is persisted by routing.graph.NodeGraphFile, not by the settings"
                    + " (TD174); the state helpers may only use each other, identity and the ops"
                    + " leaves they need - not the ServerContext hub, through which every context"
                    + " is reachable");

    rule.check(productionClasses());
  }

  @Test
  void onlyTheCompositionRootAndTransportKnowTheUpdater() {
    ArchRule rule =
        noClasses()
            .that()
            .resideInAnyPackage(DOMAIN_PACKAGES)
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("im.redpanda.updater..")
            .because(
                "the updater is its own bounded context that only shares the command namespace"
                    + " (review §3); it is wired in by Server and the wire dispatcher, nowhere"
                    + " else");

    rule.check(productionClasses());
  }

  @Test
  void theLegacySerializationTombstoneStaysUnreferenced() {
    ArchRule rule =
        noClasses()
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("im.redpanda.crypt.legacy..")
            .because(
                "LegacyNodeId only exists so a pre-T117 object stream can still be consumed; a"
                    + " reference from live code would mean the removed v22 identity is back");

    rule.check(productionClasses());
  }
}
