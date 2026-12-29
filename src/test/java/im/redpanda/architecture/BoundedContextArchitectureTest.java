package im.redpanda.architecture;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.conditions.ArchConditions.be;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.codeUnits;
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
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaGenericArrayType;
import com.tngtech.archunit.core.domain.JavaMember;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.domain.JavaParameterizedType;
import com.tngtech.archunit.core.domain.JavaStaticInitializer;
import com.tngtech.archunit.core.domain.JavaType;
import com.tngtech.archunit.core.domain.JavaTypeVariable;
import com.tngtech.archunit.core.domain.JavaWildcardType;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.CompositeArchRule;
import im.redpanda.App;
import im.redpanda.App$DollarFixture;
import im.redpanda.CompositionRootCryptoFixture;
import im.redpanda.core.EntryPointSignatureFixture;
import im.redpanda.core.PolicyAccessFixture;
import im.redpanda.core.PolicyStartup;
import im.redpanda.core.ReflectionHomeFixture;
import im.redpanda.core.UpdateStartup;
import im.redpanda.core.UpdateStartupAccessFixture;
import im.redpanda.core.WireRegistry;
import im.redpanda.core.WireRegistry$DollarFixture;
import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PortsDependencyFixture;
import im.redpanda.crypto.PortsEnvironmentFixture;
import im.redpanda.crypto.PortsIdLeakFixture;
import im.redpanda.crypto.PortsJdkFixture;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicIdConstantsFixture;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.identity.BundleCacheSnapshot;
import im.redpanda.crypto.identity.BundleCacheStore;
import im.redpanda.crypto.identity.BundleContent;
import im.redpanda.crypto.identity.BundleException;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.DirectIdentity;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.IdByValueFixture;
import im.redpanda.crypto.identity.IdentityLibraryFixture;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.SigSetPolicy;
import im.redpanda.crypto.identity.StoreException;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.EmbeddedRoot;
import im.redpanda.crypto.policy.Equivocation;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyDraft;
import im.redpanda.crypto.policy.PolicyIdByNumberFixture;
import im.redpanda.crypto.policy.PolicyLibraryFixture;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyRootChoiceFixture;
import im.redpanda.crypto.policy.PolicyRootHolderFixture;
import im.redpanda.crypto.policy.PolicyRootProfileFixture;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.StoredPolicy;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.policy.UpdateSigning;
import im.redpanda.crypto.policy.UpdateStatement;
import im.redpanda.crypto.policy.UpdateVerifier;
import im.redpanda.crypto.proto.Alert;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.CryptoProto;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.Finished;
import im.redpanda.crypto.proto.Identity;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.KeyBundleAnswer;
import im.redpanda.crypto.proto.KeyBundleRequest;
import im.redpanda.crypto.proto.PolicyAnnounce;
import im.redpanda.crypto.proto.PolicyAnswer;
import im.redpanda.crypto.proto.PolicyOffer;
import im.redpanda.crypto.proto.ProtoCodecDependencyFixture;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.proto.Verify;
import im.redpanda.crypto.provider.bc.AdapterContextFixture;
import im.redpanda.crypto.provider.bc.AdapterDependencyFixture;
import im.redpanda.crypto.provider.bc.AdapterJdkFixture;
import im.redpanda.crypto.provider.bc.AdapterRandomnessFixture;
import im.redpanda.crypto.provider.bc.AdapterRegistrarRandomFixture;
import im.redpanda.crypto.provider.bc.AdapterWeakRandomFixture;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.crypto.suite.BundleFetchLimits;
import im.redpanda.crypto.suite.CryptoRegistry;
import im.redpanda.crypto.suite.CryptoRegistry$DollarFixture;
import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.E2eSuite;
import im.redpanda.crypto.suite.HandshakeLimits;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.Protocol23Suites$DollarFixture;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootSignatureSet;
import im.redpanda.crypto.suite.SignatureScheme;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteDependencyFixture;
import im.redpanda.crypto.suite.SuiteEnvironmentFixture;
import im.redpanda.crypto.suite.SuiteHiddenRandomFixture;
import im.redpanda.crypto.suite.SuiteIdLeakFixture;
import im.redpanda.crypto.suite.SuiteImpureJdkFixture;
import im.redpanda.crypto.suite.SuiteJdkFixture;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.IdentityAdapterFixture;
import im.redpanda.identity.IdentityContextFixture;
import im.redpanda.identity.NodeId;
import im.redpanda.identity.crypt.IdentityCryptJcaFixture;
import im.redpanda.identity.crypt.IdentityCryptWeakRandomFixture;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.identity.crypt.Sha256Hash;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.identity.crypt.Utils$DollarFixture;
import im.redpanda.ops.OpsCycleFixture;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.OwnIdentityAccessFixture;
import im.redpanda.routing.RoutingCryptoFixture;
import im.redpanda.routing.RoutingWeakNonceFixture;
import im.redpanda.routing.SuiteIdBytesFixture;
import im.redpanda.transport.EntryPointSuiteFixture;
import im.redpanda.transport.EntryPointUntypedFixture;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerInHandshake;
import im.redpanda.transport.RootProfileIntrospectionFixture;
import im.redpanda.transport.SuiteHandOverFixture;
import im.redpanda.transport.TransportBypassFixture;
import im.redpanda.transport.TransportCodeByNameFixture;
import im.redpanda.transport.TransportCryptoLibraryFixture;
import im.redpanda.transport.TransportHiddenCryptoFixture;
import im.redpanda.transport.TransportIdLeakFixture;
import im.redpanda.transport.TransportIdParameterFixture;
import im.redpanda.transport.TransportNativeFixture;
import im.redpanda.transport.TransportOpaqueIdFixture;
import im.redpanda.transport.TransportSentryIdFixture;
import im.redpanda.transport.TransportSentryRandomFixture;
import im.redpanda.transport.TransportSystemPropertyFixture;
import im.redpanda.transport.v24.Protocol24PurityFixture;
import im.redpanda.transport.v24.SuiteTagFixture;
import im.redpanda.updater.PolicyRootReachFixture;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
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
    "im.redpanda.transport.v24", // N-TRANSPORT: the protocol of a protocol-24 link, no I/O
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
    "im.redpanda.crypto.proto", // MS-CA schema: generated from crypto.proto, plus its codec
    "im.redpanda.crypto.identity", // MS-CA anchor, fingerprint, proof of work, bundle codec
    "im.redpanda.crypto.policy", // MS-CA root profiles and the signed crypto policy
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
   * accessor that names which ports those are, and {@code im.redpanda.crypto.identity} for the
   * fingerprint a {@code KademliaId} is cut from. Never an adapter: {@code crypto.provider.bc} is
   * reached through the ports only. The edge cannot close a cycle, because {@link
   * #cryptoPackagesFollowTheirDependencyTable()} keeps all crypto packages away from every context,
   * identity included.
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
                            "im.redpanda.crypto.identity",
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
  //  §8.1 "idsAreNamedByNumberInTheCryptoCoreOnly: narrowed from crypto.. to crypto, crypto.suite
  //       and crypto.provider.bc" (T216)
  //         -> idsAreNamedByNumberInTheCryptoCoreOnly() over ID_NAMING_PACKAGES (exact packages;
  //            crypto.policy, crypto.identity, crypto.proto and any further crypto.* package name
  //            no id by number), PolicyIdByNumberFixture
  //  §3.3 "the seed expansion per algorithm fixed in the registry", §8.2 "Fixed-purpose
  //       algorithms (...) are named registry values that crypto.suite hands out" (T216)
  //         -> NodeId.fromSeed takes the registry value fixedPurpose.nodeSeedExpansion through
  //            Protocol23Suites.nodeSeedExpansion() and Digest.hash(byte[]), both on
  //            CRYPTO_MEMBERS_USED_OUTSIDE (theCryptoCoreIsUsedThroughThePinnedMembersOnly());
  //            NodeId was an entry point already (PROTOCOL_23_ENTRY_POINTS unchanged). Its other
  //            hashes (KademliaId, HashCash) still go through identity.crypt.Sha256Hash, which is
  //            why identityCryptTakesDigestAndRandomOfJavaSecurityOnly() is unchanged: it governs
  //            what identity.crypt takes of java.security, and that did not move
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
  //            entryPointsKeepTheirSuiteToThemselves() (an entry point does not pass its suite on),
  //            suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly() (nor does anybody else
  //            outside crypto.. by a field, callback, setter or constructor that is not on
  //            SUITE_OR_PORT_DECLARATIONS_OUTSIDE; no global suite)
  //  §8.1 "one adapter class per algorithm" in crypto.provider.bc, reached through the ports
  //         -> portsAreImplementedInTheAdapterPackageOnly(),
  //            reflectionIsConfinedToTheWireRegistry() (no Proxy, no java.beans, no method handle,
  //            no lookup by name, no reflective member of Class; WireRegistry reads fields only)
  //  §8.1 "crypto packages ... only in crypto.provider.bc", for libraries that wrap crypto
  //         -> contextsUseTheLibrariesTheyUseToday() (allow-lists of exact packages: the JDK
  //            areas and the libraries production uses; Guava's hashing, io.sentry.util and
  //            log4j-core are not on it; io.sentry by class, SENTRY_CLASSES_OF_THE_CONTEXTS, so
  //            not its randomness SentryUUID/SpanId, step 08), and sentryIsUsedThroughThePinned-
  //            MembersOnly() (of io.sentry only the members of SENTRY_MEMBERS_OF_THE_CONTEXTS, so
  //            not getLastEventId or an unused capture* overload; review 08-1)
  //  §8.1 table, "JDK" for crypto and crypto.suite, narrowed
  //         -> cryptoPackagesFollowTheirDependencyTable() over PURE_JDK_CLASSES (a class
  //            allow-list) and cryptoPackagesCallNoBannedJdkMethod() over IMPURE_JDK_MEMBERS
  //            (System properties/environment, Integer.getInteger, Math.random, UUID.randomUUID,
  //            Collections.shuffle, threads, Runtime, ProcessBuilder, loading or reflecting by
  // name)
  //  §8.1 "port implementations are reached through the suite registry" (review 02-1, 02-3)
  //         -> theAlgorithmProviderIsKnownToTheCryptoPackagesOnly() (the SPI hands out raw ports
  //            without a suite), onlyProtocol23SuitesUsesTheServiceLoader() (one discovery path),
  //            noProductionClassOpensARegistryForTestOnlySuites()
  //  §8.2 "SuiteId and AlgId are opaque", for an id handed out under another type (Object, bytes,
  //       text, a number) whatever the member is called
  //         -> theCryptoCoreIsUsedThroughThePinnedMembersOnly() (outside crypto.. only the members
  //            of CRYPTO_MEMBERS_USED_OUTSIDE are accessed; the id and introspection rules above
  //            say what may never go on that list)
  //  §8.1 "CryptoUtils is dissolved"
  //         -> doesNotExist(CryptoUtils), hasNoMethodNamed(NodeId, the two BouncyCastle views)
  //  §8.1 "crypto libraries only in crypto.provider.bc", for the adapters themselves (round 1
  //       pass 3): what they take of BouncyCastle, java.security and javax.crypto is a class list,
  //       and their randomness is the default SecureRandom
  //         -> cryptoPackagesFollowTheirDependencyTable() over ADAPTER_LIBRARY_CLASSES,
  //            theRandomnessHomesUseTheDefaultInstancesOnly() (identity.crypt and the adapters: no
  //            getInstance*, seed, reseed, subclass, java.util.Random, shuffle, clock or identity
  //            hash), adapterRandomnessIsMadeInBcSecureRandomOnly() (new SecureRandom() in
  //            the adapters in BcSecureRandom only),
  //            adapterRandomnessNeverFallsBackToBouncyCastlesDefault() (no new
  //            ParametersWithRandom(key), no CryptoServicesRegistrar randomness; null arguments:
  //            BcRegistrarRandomnessTest),
  // securityIsTouchedByTheProviderRegistrationOnly()
  //            (Security.getProvider/addProvider, from BcProviderRegistration only)
  //  PLAN §2.9 for the entry points, without a suite type in the signature
  //         -> entryPointsHandOutNothingUntyped() against UNTYPED_ENTRY_POINT_DECLARATIONS (no <T>
  // T,
  //            raw type, wildcard or Object in an open member of an entry point but the pinned
  // ones)
  //  "no key material from java.util.Random" (this comment, pass 2), made a rule
  //         -> weakRandomnessStaysAwayFromTheCryptoCore() against WEAK_RANDOMNESS_USERS
  //  code that is no class file of this module
  //         -> noNativeCode() (no native method, no System/Runtime.load/loadLibrary)
  //  the JDK's crypto configured from outside the crypto packages (java.security.egd, step 08)
  //         -> systemPropertiesAreWrittenAtThePinnedSitesOnly() (System.setProperty/clearProperty/
  //            setProperties, called or referenced, at the sites of SYSTEM_PROPERTY_WRITERS only —
  //            none today; the crypto packages through IMPURE_JDK_MEMBERS)
  //  every allow-list is exact in both directions: a stale entry fails as well as a missing one
  //         -> theJdkAndLibraryListsAreExact() (JDK_OF_THE_CONTEXTS, LIBRARIES_OF_THE_CONTEXTS,
  //            SENTRY_CLASSES_OF_THE_CONTEXTS, PURE_JDK_CLASSES, ADAPTER_LIBRARY_CLASSES,
  //            REGISTRY_GENERATOR_IO_CLASSES), SENTRY_MEMBERS_OF_THE_CONTEXTS and
  //            SYSTEM_PROPERTY_WRITERS in their own tests, and the
  //            "...ListIsExact"/"...PinIsExact" tests of the other lists
  //
  // Every home exemption (App, WireRegistry, Protocol23Suites, CryptoRegistry, Sha256Hash/Utils,
  // BcProviderRegistration, the entry points, the state helpers) is classOrNestedIn(..): the class
  // and the classes nested in it by the class file's attributes, never a name pattern — a top-level
  // class named App$Zz is legal Java and is no part of App (round 1 pass 2, finding 6).
  //
  // All rules run on the production classes: every class file of the output directory, in whatever
  // package (allClassesUnder(productionClassesRoot())), so a facade around a crypto library in a
  // root package of its own (shim.Aes) is checked like any other class and is not in the context
  // map either. Tests are not imported: the golden test helpers and the adapter tests use
  // BouncyCastle on purpose, as the independent side of a comparison.
  //
  // What no rule here can see, because ArchUnit reads bytecode references and nothing else:
  //  - comments and javadoc;
  //  - what a string names: a lookup by name is not a reference. The JDK's doors to code by name
  //    are closed instead: reflectionIsConfinedToTheWireRegistry() forbids every JDK area that
  //    calls, loads or implements code by name (java.lang.reflect, java.lang.invoke, java.beans,
  //    javax.script, java.lang.instrument, javax.management, java.rmi, javax.naming, jdk.., sun..,
  //    com.sun..) and the reflective members of Class and ClassLoader, with WireRegistry reading
  //    its own fields as the one exemption of this module; contextsUseTheLibrariesTheyUseToday()
  //    admits only the JDK packages production uses, so a further such area fails there too. The
  //    java.security rules keep Security and Provider out of protocol code, and
  //    portsAreImplementedInTheAdapterPackageOnly() keeps port classes in the adapters. What
  //    remains unseen: the name inside a META-INF/services file (a resource, not a class; the class
  //    it names must implement AlgorithmProvider, so the port rule catches it unless it lives in
  //    the adapters), the field names WireRegistry reads, the algorithm name passed to
  //    MessageDigest.getInstance in identity.crypt ("MD5" and "SHA-256" are the same call; only
  //    Sha256Hash and Utils make the call), and code that is not a class file of this module (see
  //    "what a library does inside"). What reads fields by reflection inside a listed library is
  //    not closed: Gson (toJson(Object), toJsonTree, fromJson(.., Class/Type/TypeToken)) and
  //    Sentry's io.sentry.JsonSerializer/ObjectWriter serialise any object they are handed, private
  //    fields included. Handed a suite, they return its id and name as JSON (review round 1 pass 2,
  //    finding 4: {"id":{"value":256},"name":"L-P23",..}; Sentry also walks into the adapters'
  //    fields) — the same text toString() gives (next item), and as unseen. Production uses the
  //    reflective Gson overloads in dht.nodeinfo.NodeInfoModel only (with NodeIdTypeAdapter) and
  //    names Sentry's serializer nowhere (Sentry serialises the events of ops.Log itself); a rule
  //    that pins exactly that is left open (it would forbid the overloads elsewhere, not what
  //    is serialised). So "the doors are closed" holds for the JDK
  //    and this module's classes, not for a library that reflects on its own.
  //  - a process: new ProcessBuilder("openssl", ..) outside the crypto packages (the updater starts
  //    processes) is crypto in another program; only native code is closed (noNativeCode()).
  //  - branching that leaves no reference: an if/else chain over equals(), a Map keyed by id, and
  //    comparisons of toString() values. AlgId, SuiteId and the suite records have a toString()
  //    and a hashCode() like every object (the ids' toString() shows the raw value; their
  //    hashCode() mixes it, which obscures the value but prevents nothing: the mixing is a fixed
  //    bijection whose case values can be computed ahead). A call through a crypto type
  //    (`linkSuite.toString()`) names that type and fails theCryptoCoreIsUsedThroughThePinned-
  //    MembersOnly(), but one through Object (`Object o = suite; o.toString()`), String.valueOf
  //    (Object), Objects.hashCode(Object) or string concatenation (invokedynamic) does not name
  //    its receiver's type, so `String.valueOf(suite).contains("X25519")` passes every rule, in
  //    every class that holds a suite (any codec that gets one as a parameter). A new
  //    member of the crypto core that hands out an id under another type — `Object idObject()`,
  //    `byte[] idBytes()`, `String name(Suite)`, `int idLength(Suite)` — is caught on its first
  //    use from outside, whatever it returns and whatever it is called: only the members of
  //    CRYPTO_MEMBERS_USED_OUTSIDE may be accessed there.
  //  - ids as numbers outside the codec's wireValue/algId/suiteId, which alone are confined
  //    (idsBecomeNumbersInTheIdCodecsOnly()): AlgId and SuiteId write themselves into a buffer
  //    (writeTo) and are read from one (readFrom), and the generated crypto messages hand out and
  //    take the number (getAlgId, setAlgId, getSuites), also for a message the codec has built.
  //    Code could branch on such a number, or build a key with an id from a literal.
  //  - ids encoded as other types: a public enum, int or String constant in im.redpanda.crypto
  //    that stands for an algorithm or a suite. javac inlines int and String constants, so their
  //    use leaves no reference at all; an enum constant is a reference, but to a type no rule
  //    knows as an id. The one exception is a switch over such an enum outside the crypto core: its
  //    $SwitchMap$im$redpanda$crypto$... synthetic is caught by
  //    nothingOutsideTheCryptoCoreBranchesOnTheLayer().
  //  - a suite handed on as Object, outside the entry points: `public static Object
  //    linkSuiteAsObject()`, a `public static Object` holder field, a `Consumer<Object>` callback,
  //    a `List<Object>`, a generic `<T> T`, a raw `Consumer`, a `Supplier<?>`. At the entry points
  //    themselves all of these are closed (entryPointsHandOutNothingUntyped(), round 1 pass 3:
  //    an open member with a type variable, wildcard, raw type or Object in its signature is on
  //    UNTYPED_ENTRY_POINT_DECLARATIONS — today four equals(Object) and CryptoSelfTest's private
  //    Step.compute()). Elsewhere the static type says nothing, so a class that got its suite as a
  //    parameter can pass it on as an Object, and the receiver casts it back (`(LinkSuite) o`, a
  //    checkcast that names the suite type, which every protocol class may name) or branches on
  //    its text (above). A rule against every open Object in the node would forbid Gson, the job
  //    scheduler and equals(Object). What still holds: the receiver uses the suite through the
  //    pinned members only (theCryptoCoreIsUsedThroughThePinnedMembersOnly()), so it gets ports,
  //    not ids.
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
  //    class path anyway (Guava's com.google.common.hash via mapdb, kotlin.random)
  //    fails the rule on first use, not only a pom.xml change. Packages are listed exactly, not
  //    with their sub-packages: pass 1 listed io.sentry.. and org.apache.logging.log4j.., which
  //    admitted io.sentry.util.StringUtils.calculateStringHash (SHA-1) and log4j-core's
  //    NameUtil.md5. What would pass is crypto offered in a listed package itself; a scan of the
  //    listed packages (round 1 pass 2, see LIBRARIES_OF_THE_CONTEXTS) found none. io.sentry
  //    itself offers weak randomness (SentryUUID.generateSentryId/generateSpanId, new SpanId()),
  //    so it is listed by class (SENTRY_CLASSES_OF_THE_CONTEXTS, step 08) and by member
  //    (SENTRY_MEMBERS_OF_THE_CONTEXTS, review 08-1: a return type is no dependency to ArchUnit, so
  //    the class list alone let Sentry.getLastEventId() and IScope.getLastEventId() hand out a
  //    random io.sentry.protocol.SentryId as an Object). What stays unseen is the return value of
  //    the two pinned members that return one: Sentry.captureException(Throwable) and
  //    Sentry.captureMessage(String) return the SentryId of the event, 128 bits of
  //    SentryUUID.generateSentryId() from io.sentry.util.UUIDGenerator, a java.util.Random (the
  //    empty id while Sentry is off). Production drops it (App.reportToSentry, ops.Log), but
  //    `Object id = Sentry.captureMessage("x"); id.toString().getBytes()` in any class outside the
  //    crypto core passes every rule here: neither the local variable nor toString() through
  //    Object names SentryId. What a listed member does inside stays unseen too:
  //    SentryOptions.setDsn hashes the DSN with SHA-1 for getCacheDirPath(), which no pinned
  //    member reads.
  //  - a system property changed without System.setProperty/clearProperty/setProperties
  //    (systemPropertiesAreWrittenAtThePinnedSitesOnly()): System.getProperties() hands out the
  //    live Properties object, and its put/setProperty/remove name Properties or Hashtable, not
  //    System; a -D flag or JAVA_TOOL_OPTIONS of the start script is no class file at all.
  //  - the JDK's own hashing and randomness outside java.security: UUID.nameUUIDFromBytes (MD5)
  //    and UUID.randomUUID (SecureRandom) are closed like MessageDigest and SecureRandom
  //    (javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()). java.util.Random and the other
  //    RandomGenerators, Math.random and Collections.shuffle(List) are used by exactly the three
  //    classes of WEAK_RANDOMNESS_USERS (ops.JobScheduler and routing.PeerPerformanceTest-
  //    SchedulerJob: ThreadLocalRandom for jitter and sampling; routing.graph.NodeStore: shuffle
  //    for the order of nodes), and those name
  //    nothing of im.redpanda.crypto.. (weakRandomnessStaysAwayFromTheCryptoCore()). What stays
  //    unseen is data flow: a pinned class handing its numbers to another that seals with them.
  //    java.util.zip's CRC32/Adler32 are checksums, not crypto, and stay allowed in the contexts.
  //  - randomness without a random class. Closed where randomness matters: the clock
  //    (System.nanoTime) and identity hashes (System.identityHashCode, hashCode() called on a plain
  //    Object) in the crypto packages (IMPURE_JDK_MEMBERS, with currentTimeMillis) and in
  //    identity.crypt (HIDDEN_RANDOMNESS; Utils keeps currentTimeMillis for formatDuration), as is
  //    work on threads of a pool in the crypto packages (parallel streams, ForkJoinPool,
  //    Executors, CompletableFuture.*Async). Not visible: the iteration order of Set.of/Map.of
  //    (it changes from JVM run to JVM run; List.copyOf(Set.of(a, b, c, d)) shuffles, review round
  // 1
  //    pass 2, finding 7) — Set and Map are the vocabulary of the registry, and
  //    BcAlgorithmProvider's Map.of is looked up, never iterated; Objects.hashCode(new Object())
  // and
  //    an identity hash reached through a type other than Object (an Integer's is not, a lambda's
  //    is); and the clock or a hash computed outside these packages and passed in.
  // ===============================================================================================

  private static final String CRYPTO_CORE = "im.redpanda.crypto..";
  private static final String ADAPTERS = "im.redpanda.crypto.provider.bc..";
  private static final String IDENTITY_CRYPT = "im.redpanda.identity.crypt..";

  /**
   * The classes named and their nested classes (member, local and anonymous), by the {@code
   * InnerClasses}/{@code EnclosingMethod} attributes of the class file: a class counts if it, or
   * one of the classes it is nested in, has one of the names. Every home exemption of this test is
   * one of these, never a name pattern: a top-level class whose name contains {@code $} is legal
   * Java ({@code im.redpanda.App$Zz} in a file {@code App$Zz.java}), so {@code App(\$.*)?} would
   * make any such class a second composition root (review round 1 pass 2, finding 6).
   */
  static DescribedPredicate<JavaClass> classOrNestedIn(String... names) {
    Set<String> homes = Set.of(names);
    return DescribedPredicate.describe(
        String.join(" or ", names) + " (with its nested classes)",
        javaClass -> {
          JavaClass current = javaClass;
          while (true) {
            if (homes.contains(current.getName())) {
              return true;
            }
            if (current.getEnclosingClass().isEmpty()) {
              return false;
            }
            current = current.getEnclosingClass().get();
          }
        });
  }

  private static DescribedPredicate<JavaClass> classOrNestedIn(Class<?>... homes) {
    return classOrNestedIn(Stream.of(homes).map(Class::getName).toArray(String[]::new));
  }

  /** The composition-root classes that may name an adapter: {@code App} and its nested classes. */
  private static final DescribedPredicate<JavaClass> COMPOSITION_ROOT = classOrNestedIn(App.class);

  /**
   * The JDK classes the crypto packages use today (MS-CA §8.1 "JDK", narrowed), class by class,
   * read off the compiled classes of {@code crypto}, {@code crypto.suite} and {@code
   * crypto.provider.bc} (2026-12-15, round 1 pass 2): the language types, collections, {@code
   * ServiceLoader}, {@code ByteBuffer}, two streams, {@code StandardCharsets}, and of {@code
   * java.security} the two checked exception types the ports declare. An allow-list rather than
   * packages minus what is known to be bad: {@code java.util} alone has {@code Random}, {@code
   * UUID.randomUUID()} (a {@code SecureRandom} behind a {@code java.util} name), {@code
   * java.util.logging} and {@code java.util.prefs} (both can carry key bytes out of the process),
   * {@code java.util.zip}; {@code java.lang} has {@code Math.random()}, {@code ProcessBuilder},
   * {@code Runtime}, {@code Thread}. None of that is on the list, so a new JDK class in the crypto
   * core is a conscious addition here. Arrays count as their component type, primitives are always
   * allowed. Exact in both directions: {@link #theJdkAndLibraryListsAreExact()} fails on a class
   * here that no crypto class uses any more.
   *
   * <p>Some classes on the list ({@code Class}, {@code Collections}, {@code Integer}) have members
   * that are not pure; {@link #IMPURE_JDK_MEMBERS} closes those for the crypto packages, and {@link
   * #reflectionIsConfinedToTheWireRegistry()} closes the reflective members of {@code Class} for
   * everybody. The adapters get this list plus {@link #ADAPTER_LIBRARY_CLASSES}: whatever they need
   * beyond it is crypto, class by class.
   */
  private static final Set<String> PURE_JDK_CLASSES =
      Set.of(
          "java.lang.Class",
          "java.lang.Enum",
          "java.lang.Error", // provider discovery diagnostics (2026-12-21)
          "java.lang.IllegalArgumentException",
          "java.lang.IllegalStateException",
          "java.lang.Integer",
          "java.lang.MatchException",
          "java.lang.Object",
          "java.lang.Record",
          "java.lang.RuntimeException",
          "java.lang.String",
          "java.lang.StringBuilder",
          "java.lang.Throwable",
          "java.lang.VirtualMachineError", // provider discovery diagnostics (2026-12-21)
          "java.nio.ByteBuffer",
          "java.nio.charset.StandardCharsets",
          "java.security.GeneralSecurityException",
          "java.security.InvalidKeyException",
          "java.util.ArrayList",
          "java.util.Arrays",
          "java.util.Collection",
          "java.util.Collections",
          "java.util.Comparator",
          "java.util.HexFormat",
          "java.util.IdentityHashMap",
          "java.util.Iterator",
          "java.util.LinkedHashMap",
          "java.util.LinkedHashSet",
          "java.util.List",
          "java.util.Map",
          "java.util.Objects",
          "java.util.Optional",
          "java.util.ServiceLoader",
          "java.util.ServiceLoader$Provider", // provider discovery diagnostics (2026-12-21)
          "java.util.Set",
          "java.util.SortedMap",
          "java.util.StringJoiner",
          "java.util.TreeMap",
          "java.util.function.Function",
          "java.util.function.Supplier", // T219: the root choice reads only the root it takes
          "java.util.stream.IntStream",
          "java.util.stream.Stream");

  /** Classes by exact name; arrays count as their component type, primitives always pass. */
  private static DescribedPredicate<JavaClass> classesNamed(String description, Set<String> names) {
    return DescribedPredicate.describe(
        description,
        javaClass ->
            javaClass.getBaseComponentType().isPrimitive()
                || names.contains(javaClass.getBaseComponentType().getName()));
  }

  /** The predicate of {@link #PURE_JDK_CLASSES}. */
  private static final DescribedPredicate<JavaClass> PURE_JDK =
      classesNamed("the pure JDK (PURE_JDK_CLASSES)", PURE_JDK_CLASSES);

  /**
   * Work handed to other threads ({@code parallel()} of a stream, {@code parallelStream()}, {@code
   * Arrays.parallelSort/parallelSetAll/parallelPrefix}, any member of {@code ForkJoinPool}, {@code
   * Executors} or an {@code Executor}, {@code CompletableFuture.*Async}) and {@code hashCode()}
   * called on a plain {@code Object} (an identity hash, the one "random" number without a random
   * class). Part of {@link #IMPURE_JDK_MEMBERS}; the class allow-list keeps the pool classes out
   * already, the members are named so that listing a class does not open them, and because {@code
   * Stream}, {@code Collection} and {@code Arrays} are listed.
   */
  private static final DescribedPredicate<JavaAccess<?>> CONCURRENCY_OR_IDENTITY_HASH =
      DescribedPredicate.describe(
          "parallel()/parallelStream()/Arrays.parallel*, ForkJoinPool, Executors, Executor,"
              + " CompletableFuture.*Async or Object.hashCode",
          access -> {
            JavaClass owner = access.getTargetOwner();
            String name = access.getName();
            return (name.equals("parallel")
                    && owner.isAssignableTo(java.util.stream.BaseStream.class))
                || (name.equals("parallelStream")
                    && owner.isAssignableTo(java.util.Collection.class))
                || (name.startsWith("parallel") && owner.isEquivalentTo(java.util.Arrays.class))
                || owner.isAssignableTo(java.util.concurrent.ForkJoinPool.class)
                || owner.isEquivalentTo(java.util.concurrent.Executors.class)
                || owner.isAssignableTo(java.util.concurrent.Executor.class)
                || (name.endsWith("Async")
                    && owner.isAssignableTo(java.util.concurrent.CompletableFuture.class))
                || (name.equals("hashCode") && owner.isEquivalentTo(Object.class));
          });

  /**
   * Members of JDK classes that are not pure, closed for the crypto packages: the process
   * environment ({@code System.getProperty/setProperty/getenv/exit/load/setOut/..}, {@code
   * Integer.getInteger}, {@code Long.getLong}, {@code Boolean.getBoolean}, {@code Runtime}, {@code
   * ProcessBuilder}), randomness outside an adapter ({@code Math/StrictMath.random}, {@code
   * UUID.randomUUID}, {@code Collections.shuffle} — the one-argument form uses a hidden {@code
   * Random}), threads ({@code new Thread}, {@code Thread.start/startVirtualThread/ofPlatform/
   * ofVirtual}), concurrency that runs crypto on threads of a pool ({@code BaseStream.parallel},
   * {@code Collection.parallelStream}, {@code Arrays.parallel*}, {@code ForkJoinPool}, {@code
   * Executors}, an {@code Executor}, {@code CompletableFuture.*Async}), randomness that is no
   * random source ({@code System.nanoTime/currentTimeMillis/identityHashCode}, {@code
   * Object.hashCode} on a plain {@code Object}) and loading or reflecting by name ({@code
   * Class.forName}, {@code newInstance}, the {@code getDeclared}, {@code getMethod}, {@code
   * getField} and {@code getConstructor} families, {@code getRecordComponents}, {@code
   * getResource(AsStream)}, {@code ClassLoader.loadClass/findClass/findSystemClass/defineClass})
   * and {@code printStackTrace} on any {@code Throwable} (stderr; the owner of the call is the
   * static type of the exception, so it is matched on every subtype, step 01 round 1 pass 3). Of
   * these only {@code System} (the registry generator's {@code System.out}), {@code Integer},
   * {@code Class} and {@code Collections} are on an allow-list today; the others are named so that
   * putting their class on {@link #PURE_JDK_CLASSES} does not open them. The union of the method
   * bans of step 01 ({@code BANNED_JDK_METHODS}) and of step 07; {@link
   * #cryptoPackagesCallNoBannedJdkMethod()} is the one rule that applies it.
   */
  private static final DescribedPredicate<JavaAccess<?>> IMPURE_JDK_MEMBERS =
      DescribedPredicate.describe(
          "System.getProperty/setProperty/clearProperty/getProperties/setProperties/getenv/exit/"
              + "load/loadLibrary/setIn/setOut/setErr/console/inheritedChannel/"
              + "setSecurityManager, Integer.getInteger, Long.getLong, Boolean.getBoolean,"
              + " Runtime, ProcessBuilder, Math/StrictMath.random, UUID.randomUUID,"
              + " Collections.shuffle, new Thread or Thread.start/startVirtualThread/ofPlatform/"
              + "ofVirtual, parallel()/parallelStream()/Arrays.parallel*, ForkJoinPool, Executors,"
              + " Executor, CompletableFuture.*Async, System.nanoTime/currentTimeMillis/"
              + "identityHashCode, Object.hashCode, Class.forName/newInstance/getDeclared*/"
              + "getMethod*/getField*/getConstructor*/getRecordComponents/getResource/"
              + "getResourceAsStream, ClassLoader.loadClass/findClass/findSystemClass/defineClass"
              + " or Throwable.printStackTrace",
          access -> {
            JavaClass owner = access.getTargetOwner();
            String name = access.getName();
            return (owner.isEquivalentTo(System.class)
                    && Set.of(
                            "getProperty",
                            "setProperty",
                            "clearProperty",
                            "getProperties",
                            "setProperties",
                            "getenv",
                            "exit",
                            "load",
                            "loadLibrary",
                            "setIn",
                            "setOut",
                            "setErr",
                            "console",
                            "inheritedChannel",
                            "setSecurityManager",
                            "nanoTime",
                            "currentTimeMillis",
                            "identityHashCode")
                        .contains(name))
                || CONCURRENCY_OR_IDENTITY_HASH.test(access)
                || (owner.isEquivalentTo(Integer.class) && name.equals("getInteger"))
                || (owner.isEquivalentTo(Long.class) && name.equals("getLong"))
                || (owner.isEquivalentTo(Boolean.class) && name.equals("getBoolean"))
                || owner.isEquivalentTo(Runtime.class)
                || owner.isEquivalentTo(ProcessBuilder.class)
                || ((owner.isEquivalentTo(Math.class) || owner.isEquivalentTo(StrictMath.class))
                    && name.equals("random"))
                || (owner.isEquivalentTo(UUID.class) && name.equals("randomUUID"))
                || (owner.isEquivalentTo(java.util.Collections.class) && name.equals("shuffle"))
                || (owner.isAssignableTo(Thread.class)
                    && Set.of(
                            JavaConstructor.CONSTRUCTOR_NAME,
                            "start",
                            "startVirtualThread",
                            "ofPlatform",
                            "ofVirtual")
                        .contains(name))
                || (owner.isEquivalentTo(Class.class)
                    && (Set.of(
                                "forName",
                                "newInstance",
                                "getRecordComponents",
                                "getResource",
                                "getResourceAsStream")
                            .contains(name)
                        || name.startsWith("getDeclared")
                        || name.startsWith("getMethod")
                        || name.startsWith("getField")
                        || name.startsWith("getConstructor")))
                || (owner.isAssignableTo(ClassLoader.class)
                    && Set.of("loadClass", "findClass", "findSystemClass", "defineClass")
                        .contains(name))
                || (owner.isAssignableTo(Throwable.class) && name.equals("printStackTrace"));
          });

  /**
   * The method half of the crypto dependency table: the crypto packages (adapters included) call
   * none of {@link #IMPURE_JDK_MEMBERS}. Calls and method references are both covered. Part of
   * {@link #cryptoPackagesFollowTheirDependencyTable()}.
   */
  static ArchRule cryptoPackagesCallNoBannedJdkMethod() {
    // protoc's hashCode() of a message mixes in getDescriptor().hashCode(), an identity hash: that
    // one call, in that one method of the generated classes, is left out
    DescribedPredicate<JavaAccess<?>> generatedMessageHash =
        DescribedPredicate.describe(
            "Object.hashCode in the hashCode() of a generated message",
            access ->
                access.getName().equals("hashCode")
                    && access.getOrigin().getName().equals("hashCode")
                    && GENERATED_PROTO.test(access.getOriginOwner()));
    return noClasses()
        .that()
        .resideInAPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(IMPURE_JDK_MEMBERS.and(not(generatedMessageHash)))
        .because(
            "the crypto packages compute from their inputs (MS-CA §8.1): randomness comes from"
                + " an adapter's SecureRandom, and no crypto class reads or writes the process"
                + " environment, starts a thread, loads or reflects by name or prints a stack"
                + " trace");
  }

  /**
   * What the registry generator {@code CryptoRegistry} (its {@code main}) needs beyond {@link
   * #PURE_JDK}: it writes the two registry files with {@code Files.writeString(Path, ..)}, which
   * throws {@code IOException}, and prints their paths to {@code System.out} (a {@code
   * PrintStream}). For that one class only: the rest of {@code crypto.suite} touches no file.
   */
  private static final Set<String> REGISTRY_GENERATOR_IO_CLASSES =
      Set.of(
          "java.io.IOException",
          "java.io.PrintStream",
          "java.lang.System",
          "java.nio.file.Files",
          "java.nio.file.Path");

  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR_IO =
      classesNamed(
          "the registry generator's file output (Files, Path, IOException, System.out)",
          REGISTRY_GENERATOR_IO_CLASSES);

  /** The registry generator, with nested classes. */
  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR =
      classOrNestedIn(CryptoRegistry.class);

  /**
   * What the adapters take of BouncyCastle, {@code java.security} and {@code javax.crypto} beyond
   * {@link #PURE_JDK_CLASSES}, class by class, read off the compiled classes of {@code
   * crypto.provider.bc} (2026-12-15, round 1 pass 3) and exact in both directions ({@link
   * #theJdkAndLibraryListsAreExact()}). Pass 2 allowed the three areas as packages, so {@code
   * org.bouncycastle.util.test.FixedSecureRandom} (a {@code SecureRandom} that returns its seed)
   * and {@code org.bouncycastle.crypto.prng} passed; a further class of a crypto library in the
   * adapters is a conscious addition here. {@code SecureRandom} itself is on the list, its
   * non-default forms are not: {@link #theRandomnessHomesUseTheDefaultInstancesOnly()}; so is
   * {@code Security}, for {@code BcProviderRegistration} alone: {@link
   * #securityIsTouchedByTheProviderRegistrationOnly()}.
   */
  private static final Set<String> ADAPTER_LIBRARY_CLASSES =
      Set.of(
          "java.security.InvalidAlgorithmParameterException",
          "java.security.SecureRandom",
          "java.security.Security",
          "javax.crypto.AEADBadTagException",
          "javax.crypto.Cipher",
          "javax.crypto.spec.GCMParameterSpec",
          "javax.crypto.spec.IvParameterSpec", // ChaCha20-Poly1305 nonce (2026-12-21)
          "javax.crypto.spec.SecretKeySpec",
          "org.bouncycastle.crypto.AsymmetricCipherKeyPair", // SLH-DSA-SHA2-256s (2026-12-21)
          "org.bouncycastle.crypto.CryptoException", // ML-DSA-87 (2026-12-21)
          "org.bouncycastle.crypto.SecretWithEncapsulation", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.agreement.X25519Agreement",
          "org.bouncycastle.crypto.digests.SHA256Digest",
          "org.bouncycastle.crypto.digests.SHA3Digest", // RP-MLKEM1024-X25519 (2026-12-21)
          "org.bouncycastle.crypto.digests.SHA512Digest", // HKDF-SHA-512 (2026-12-21)
          "org.bouncycastle.crypto.digests.SHAKEDigest", // RP-MLKEM1024-X25519 (2026-12-21)
          "org.bouncycastle.crypto.generators.HKDFBytesGenerator",
          "org.bouncycastle.crypto.kems.MLKEMExtractor", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.kems.MLKEMGenerator", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters",
          "org.bouncycastle.crypto.params.Ed25519PublicKeyParameters",
          "org.bouncycastle.crypto.params.HKDFParameters",
          "org.bouncycastle.crypto.params.MLKEMParameters", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.params.MLKEMPrivateKeyParameters", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.params.MLKEMPublicKeyParameters", // ML-KEM-1024 (2026-12-21)
          "org.bouncycastle.crypto.params.ParametersWithRandom", // ML-DSA, SLH-DSA (2026-12-21)
          "org.bouncycastle.crypto.params.X25519PrivateKeyParameters",
          "org.bouncycastle.crypto.params.X25519PublicKeyParameters",
          "org.bouncycastle.crypto.signers.Ed25519Signer",
          "org.bouncycastle.jce.provider.BouncyCastleProvider",
          "org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters", // ML-DSA-87 (2026-12-21)
          "org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters", // ML-DSA-87 (2026-12-21)
          "org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters", // ML-DSA-87 (2026-12-21)
          "org.bouncycastle.pqc.crypto.mldsa.MLDSASigner", // ML-DSA-87 (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyGenerationParameters", // SLH-DSA-SHA2-256s
          // (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyPairGenerator", // SLH-DSA-SHA2-256s
          // (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSAParameters", // SLH-DSA-SHA2-256s (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPrivateKeyParameters", // SLH-DSA-SHA2-256s
          // (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPublicKeyParameters", // SLH-DSA-SHA2-256s
          // (2026-12-21)
          "org.bouncycastle.pqc.crypto.slhdsa.SLHDSASigner"); // SLH-DSA-SHA2-256s (2026-12-21)

  private static final DescribedPredicate<JavaClass> ADAPTER_LIBRARY =
      classesNamed(
          "the adapters' library classes (ADAPTER_LIBRARY_CLASSES)", ADAPTER_LIBRARY_CLASSES);

  /**
   * What protoc's output in {@code crypto.proto} is: the outer class of {@code crypto.proto}, per
   * message its class and {@code OrBuilder} interface and per enum its class, with nested classes,
   * read off the descriptor. Every other class of the package is hand-written.
   */
  private static final DescribedPredicate<JavaClass> GENERATED_PROTO =
      classOrNestedIn(
          Stream.of(
                  Stream.of(CryptoProto.class.getName()),
                  CryptoProto.getDescriptor().getMessageTypes().stream()
                      .map(message -> CryptoProto.class.getPackageName() + "." + message.getName())
                      .flatMap(name -> Stream.of(name, name + "OrBuilder")),
                  CryptoProto.getDescriptor().getEnumTypes().stream()
                      .map(type -> CryptoProto.class.getPackageName() + "." + type.getName()))
              .flatMap(names -> names)
              .toArray(String[]::new));

  /**
   * What protoc's output takes of the JDK beyond {@link #PURE_JDK_CLASSES}; exact in both
   * directions ({@link #theJdkAndLibraryListsAreExact()}). Not for hand-written classes.
   */
  private static final Set<String> GENERATED_PROTO_JDK_CLASSES =
      Set.of(
          "java.io.IOException", // parseFrom, writeTo
          "java.io.InputStream", // parseFrom(InputStream)
          "java.lang.Deprecated", // valueOf(int) of a generated enum
          "java.lang.Iterable", // Builder.addAll*
          "java.lang.NullPointerException"); // Builder setters

  private static final String PROTOBUF = "com.google.protobuf";

  private static final String PROTOBUF_BYTE_STRING = PROTOBUF + ".ByteString";

  /**
   * The dependency table of the crypto packages (SPEC-crypto-agility §8.1), as far as the packages
   * exist: the ports know only the pure JDK ({@link #PURE_JDK}), the registry only the ports, the
   * adapters only the ports (and their libraries), the schema package only the ports and protobuf
   * (its generated classes also {@link #GENERATED_PROTO_JDK_CLASSES}), the identity package only
   * the ports, the registry, the schema and, of protobuf, {@code ByteString}, the policy package
   * the same. {@code crypto.suite} in particular must not see an adapter: port implementations
   * reach it through the {@code AlgorithmProvider} SPI.
   *
   * <p>Written as whitelists: whatever is not listed is forbidden, so a new library on the class
   * path (a JSON library in the registry generator, a logging facade in a port) fails the rule
   * without anybody having to think of it first. Ports and registry get the narrowed {@link
   * #PURE_JDK} (no {@code MessageDigest}, {@code SecureRandom}, {@code Signature}, {@code
   * KeyAgreement}, {@code KeyPairGenerator}, no reflection, no file, no randomness); the adapters
   * get {@link #PURE_JDK} plus {@link #ADAPTER_LIBRARY_CLASSES}, named for them alone. All of them
   * keep off {@link #IMPURE_JDK_MEMBERS}. {@link
   * #javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()} and {@link
   * #reflectionIsConfinedToTheWireRegistry()} hold for the crypto packages as for everybody else.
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
            .and(not(REGISTRY_GENERATOR))
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.suite").or(PURE_JDK))
            .because(registry);
    ArchRule generator =
        classes()
            .that(REGISTRY_GENERATOR)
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
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.provider.bc")
                    .or(PURE_JDK)
                    .or(ADAPTER_LIBRARY))
            .because(
                "an adapter implements ports and wraps a library (MS-CA §8.1); it knows neither"
                    + " the registry nor any context, and of the JDK and the libraries the pure"
                    + " part and the crypto classes it uses today (ADAPTER_LIBRARY_CLASSES)");
    String schema =
        "the wire schema and its codec translate to the ports' types with protobuf (MS-CA §8.1):"
            + " no adapter, no registry, no context, no other library";
    ArchRule codec =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.proto")
            .and(not(GENERATED_PROTO))
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.proto", PROTOBUF)
                    .or(PURE_JDK))
            .because(schema);
    ArchRule generated =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.proto")
            .and(GENERATED_PROTO)
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto.proto", PROTOBUF)
                    .or(PURE_JDK)
                    .or(classesNamed("GENERATED_PROTO_JDK_CLASSES", GENERATED_PROTO_JDK_CLASSES)))
            .because(schema);
    // ByteString: the one protobuf type the generated messages' bytes fields are read and set with
    ArchRule identity =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.identity")
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage(
                        "im.redpanda.crypto",
                        "im.redpanda.crypto.identity",
                        "im.redpanda.crypto.proto",
                        "im.redpanda.crypto.suite")
                    .or(PURE_JDK)
                    .or(classesNamed("ByteString", Set.of(PROTOBUF_BYTE_STRING))))
            .because(
                "anchor and bundle are formats and rules over the ports and the registry (MS-CA"
                    + " §8.1): no adapter, no context, no library");
    ArchRule policy =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.policy")
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage(
                        "im.redpanda.crypto",
                        "im.redpanda.crypto.policy",
                        "im.redpanda.crypto.proto",
                        "im.redpanda.crypto.suite")
                    .or(PURE_JDK)
                    // T221: the policy is what answers rule (c) of the bundle verification
                    .or(
                        classesNamed(
                            "SigSetPolicy", Set.of("im.redpanda.crypto.identity.SigSetPolicy")))
                    // T223: and what it demands of the node's own bundle
                    .or(
                        classesNamed(
                            "OwnBundlePolicy$Demand",
                            Set.of("im.redpanda.crypto.identity.OwnBundlePolicy$Demand")))
                    .or(classesNamed("ByteString", Set.of(PROTOBUF_BYTE_STRING))))
            .because(
                "the policy is a format and rules over the ports and the registry (MS-CA §8.1):"
                    + " no adapter, no context, no library, no logging");
    return CompositeArchRule.of(ports)
        .and(suites)
        .and(generator)
        .and(adapters)
        .and(codec)
        .and(generated)
        .and(identity)
        .and(policy)
        .and(cryptoPackagesCallNoBannedJdkMethod());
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
   * <p>The JDK hashes and makes secure randomness in one place outside {@code java.security}:
   * {@code UUID.nameUUIDFromBytes} is MD5 and {@code UUID.randomUUID} is {@code SecureRandom}
   * output, both behind a {@code java.util} name. Production uses neither, so they get the same two
   * homes as {@code MessageDigest} and {@code SecureRandom}.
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
        .orShould()
        .callMethod(UUID.class, "randomUUID")
        .because(
            "randomness and hashing have two homes, the adapters and identity.crypt"
                + " (SecureRandoms, Sha256Hash), and the JCA provider is installed by the adapter"
                + " package (MS-CA §8.1, TD320); outside them java.security is its exception"
                + " types and nothing else, UUID.nameUUIDFromBytes (MD5) is hashing and"
                + " UUID.randomUUID (SecureRandom) is randomness too");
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
   * type already. So are the ways around the default instance: no class of the package extends
   * {@code SecureRandom} or {@code MessageDigest} (an anonymous {@code new SecureRandom() {..}}
   * calls the allowed constructor, but is a subclass), nobody calls {@code SecureRandom.setSeed}/
   * {@code reseed}, and {@code java.util.Random} with its relatives, {@code Math.random}, the
   * one-argument {@code Collections.shuffle}, the clock and identity hashes are out — all of this
   * in the adapters as well ({@link #theRandomnessHomesUseTheDefaultInstancesOnly()}, round 1 pass
   * 3). A {@code MessageDigest} is made by {@code Sha256Hash} and {@code Utils} only.
   *
   * <p>Not visible: the algorithm name. {@code MessageDigest.getInstance("MD5")} and {@code
   * getInstance("SHA-256")} are the same call to ArchUnit; the string is an argument in the
   * constant pool, not a reference. What keeps it SHA-256 is that only the two classes above call
   * it, and the golden tests over their output.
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
    String why =
        "identity.crypt is the home of hashing and randomness outside the adapters and of"
            + " nothing else (MS-CA §8.1): of java.security it takes MessageDigest,"
            + " SecureRandom and exception types, with the default provider and randomness"
            + " by new SecureRandom() only (PLAN §2.8); providers, signatures and key"
            + " factories belong to im.redpanda.crypto.provider.bc";
    ArchRule twoClasses =
        noClasses()
            .that()
            .resideInAPackage(IDENTITY_CRYPT)
            .should()
            .dependOnClassesThat(
                resideInAPackage("java.security..")
                    .and(not(assignableTo(Throwable.class)))
                    .and(not(equivalentTo(java.security.MessageDigest.class)))
                    .and(not(equivalentTo(java.security.SecureRandom.class))))
            .because(why);
    ArchRule digestHomes =
        noClasses()
            .that()
            .resideInAPackage(IDENTITY_CRYPT)
            .and(not(DIGEST_HOMES))
            .should()
            .accessTargetWhere(member(java.security.MessageDigest.class, "getInstance"))
            .because(
                why
                    + "; a MessageDigest is made by Sha256Hash and Utils (SHA-256), nowhere else"
                    + " in the package");
    return CompositeArchRule.of(twoClasses)
        .and(digestHomes)
        .and(theRandomnessHomesUseTheDefaultInstancesOnly());
  }

  /**
   * The two homes of randomness, {@code identity.crypt} and the adapters ({@code
   * crypto.provider.bc}, which make every key), take the JDK's {@code SecureRandom} as it comes:
   * {@code new SecureRandom()} and nothing else. Review round 1 pass 2 (finding 3) put four weak
   * sources into an adapter, each a {@code SecureRandom} and each fed to {@code new
   * X25519PrivateKeyParameters(random)}: BouncyCastle's {@code FixedSecureRandom} (closed by {@link
   * #ADAPTER_LIBRARY_CLASSES}), {@code SecureRandom.getInstance("SHA1PRNG")} plus {@code
   * setSeed(42)}, the seeding constructor {@code new SecureRandom(byte[])}, and an anonymous
   * subclass with an empty {@code nextBytes}. So in both packages: no {@code
   * SecureRandom.getInstance*}, no constructor with arguments, no {@code setSeed}/{@code reseed},
   * no subclass of {@code SecureRandom} or {@code MessageDigest} (anonymous ones included), no
   * {@code MessageDigest.getInstance} that names a provider, no {@code java.util.Random} or other
   * {@code RandomGenerator}, and none of the randomness without a random class ({@link
   * #HIDDEN_RANDOMNESS}). Where in the adapters the default instance is made: {@link
   * #adapterRandomnessIsMadeInBcSecureRandomOnly()}.
   */
  static ArchRule theRandomnessHomesUseTheDefaultInstancesOnly() {
    return noClasses()
        .that()
        .resideInAnyPackage(IDENTITY_CRYPT, ADAPTERS)
        .should()
        .beAssignableTo(java.security.SecureRandom.class)
        .orShould()
        .beAssignableTo(java.security.MessageDigest.class)
        .orShould()
        .dependOnClassesThat(WEAK_RANDOMNESS)
        .orShould()
        .accessTargetWhere(NOT_THE_DEFAULT_DIGEST_OR_RANDOM)
        .orShould()
        .accessTargetWhere(HIDDEN_RANDOMNESS)
        .because(
            "randomness for keys is the JDK's own SecureRandom, unseeded, made by new"
                + " SecureRandom() (MS-CA §8.1, PLAN §2.8): a subclass (anonymous ones"
                + " included) or a seeded or named instance can hand every key the same bytes,"
                + " and java.util.Random, a shuffle, the clock and identity hashes are no"
                + " randomness for keys");
  }

  /** The one adapter class that makes a {@code SecureRandom}, with its nested classes. */
  private static final DescribedPredicate<JavaClass> ADAPTER_RANDOMNESS_HOME =
      classOrNestedIn("im.redpanda.crypto.provider.bc.BcSecureRandom");

  /**
   * Step 01, round 1 pass 3 (01-1): in the adapters even the default {@code new SecureRandom()} is
   * made in one class, {@code BcSecureRandom} ({@link #ADAPTER_RANDOMNESS_HOME}); every other
   * adapter draws from the instance it is handed. {@link
   * #theRandomnessHomesUseTheDefaultInstancesOnly()} says which instance, this rule where it is
   * made, so a second source in an adapter is a conscious change here.
   */
  static ArchRule adapterRandomnessIsMadeInBcSecureRandomOnly() {
    return noClasses()
        .that()
        .resideInAPackage(ADAPTERS)
        .and(not(ADAPTER_RANDOMNESS_HOME))
        .should()
        .accessTargetWhere(constructorOf(java.security.SecureRandom.class))
        .because(
            "the adapters' one SecureRandom is made by BcSecureRandom; every other adapter draws"
                + " from the instance it is handed (MS-CA §8.1, PLAN §2.8)");
  }

  private static final String BC_REGISTRAR = "org.bouncycastle.crypto.CryptoServicesRegistrar";

  /**
   * {@code new ParametersWithRandom(CipherParameters)}, the overload without a random source, and
   * any member of {@code CryptoServicesRegistrar} that reads or replaces BouncyCastle's
   * process-wide default randomness.
   */
  private static final DescribedPredicate<JavaAccess<?>> BOUNCY_CASTLE_DEFAULT_RANDOMNESS =
      DescribedPredicate.describe(
          "new ParametersWithRandom(CipherParameters) or"
              + " CryptoServicesRegistrar.getSecureRandom/setSecureRandom/setSecureRandomProvider",
          access ->
              access.getTarget() instanceof CodeUnitAccessTarget target
                  && ((access
                              .getTargetOwner()
                              .getName()
                              .equals("org.bouncycastle.crypto.params.ParametersWithRandom")
                          && access.getName().equals(JavaConstructor.CONSTRUCTOR_NAME)
                          && target.getRawParameterTypes().size() == 1)
                      || (access.getTargetOwner().getName().equals(BC_REGISTRAR)
                          && Set.of("getSecureRandom", "setSecureRandom", "setSecureRandomProvider")
                              .contains(access.getName()))));

  /**
   * Step 07, review pass 1 (finding 1): {@link #ADAPTER_LIBRARY_CLASSES} is a class list, and some
   * listed classes fall back to BouncyCastle's process-wide {@code
   * CryptoServicesRegistrar.getSecureRandom()} when they get no random source: whoever calls {@code
   * CryptoServicesRegistrar.setSecureRandom} anywhere in the process would then choose the
   * adapter's signing randomness. This rule closes the forms visible in the bytecode: the
   * one-argument {@code new ParametersWithRandom(key)} and the registrar's randomness members
   * themselves. The registrar class is not on {@link #ADAPTER_LIBRARY_CLASSES} either, so {@link
   * #cryptoPackagesFollowTheirDependencyTable()} rejects it already; this rule keeps it out even if
   * the class is ever listed for another member.
   *
   * <p>Not visible here, and covered by {@code BcRegistrarRandomnessTest} instead (a recording
   * default installed through the registrar, never drawn from by key generation, encapsulation or
   * signing of ML-KEM-1024, RP-MLKEM1024-X25519, ML-DSA-87 and SLH-DSA-SHA2-256s): a {@code null}
   * {@code SecureRandom} argument to {@code new ParametersWithRandom(key, random)}, {@code new
   * SLHDSAKeyGenerationParameters(random, ..)}, {@code new MLKEMGenerator(random)} or any other
   * BouncyCastle constructor that calls {@code CryptoServicesRegistrar.getSecureRandom(random)}.
   * Leaving {@code ParametersWithRandom} out altogether makes ML-DSA/SLH-DSA signing silently
   * deterministic, also invisible to ArchUnit; the {@code everySignatureDrawsExactly32Bytes} tests
   * of both adapters and {@code BcRegistrarRandomnessTest} require one 32-byte draw from the
   * adapter's own source per signature. Not covered by either: a future adapter without such a
   * test.
   */
  static ArchRule adapterRandomnessNeverFallsBackToBouncyCastlesDefault() {
    return noClasses()
        .that()
        .resideInAPackage(ADAPTERS)
        .should()
        .accessTargetWhere(BOUNCY_CASTLE_DEFAULT_RANDOMNESS)
        .because(
            "every random source an adapter hands BouncyCastle is its own (BcSecureRandom or the"
                + " test source of its package-private constructor); BouncyCastle's process-wide"
                + " default randomness can be replaced by anybody through"
                + " CryptoServicesRegistrar.setSecureRandom (MS-CA §8.1, PLAN §2.8)");
  }

  /** The two classes of {@code identity.crypt} that make a {@code MessageDigest}. */
  private static final DescribedPredicate<JavaClass> DIGEST_HOMES =
      classOrNestedIn(Sha256Hash.class, Utils.class);

  /**
   * Randomness of the JDK other than {@code SecureRandom}: {@code java.util.Random} and every other
   * {@code RandomGenerator} ({@code ThreadLocalRandom}, {@code SplittableRandom}, {@code
   * java.util.random..}).
   */
  private static final DescribedPredicate<JavaClass> WEAK_RANDOMNESS =
      assignableTo(java.util.random.RandomGenerator.class)
          .and(not(equivalentTo(java.security.SecureRandom.class)))
          .or(resideInAPackage("java.util.random.."))
          .as("java.util.Random or another RandomGenerator than SecureRandom");

  /** {@code Collections.shuffle(List)}: the form that draws from a hidden {@code Random}. */
  private static final DescribedPredicate<JavaAccess<?>> ONE_ARGUMENT_SHUFFLE =
      DescribedPredicate.describe(
          "Collections.shuffle(List)",
          access ->
              access.getName().equals("shuffle")
                  && access.getTargetOwner().isEquivalentTo(java.util.Collections.class)
                  && access.getTarget() instanceof CodeUnitAccessTarget target
                  && target.getRawParameterTypes().size() == 1);

  /**
   * Randomness that names no random class: reseeding a {@code SecureRandom}, {@code
   * Math/StrictMath.random}, the one-argument {@code Collections.shuffle} (a hidden {@code
   * Random}), the clock ({@code System.nanoTime}; {@code currentTimeMillis} is left to {@code
   * Utils.formatDuration}, which formats an age) and identity hashes ({@code
   * System.identityHashCode}, {@code hashCode()} on a plain {@code Object}). None of it is used in
   * the two homes today but {@code currentTimeMillis}.
   */
  private static final DescribedPredicate<JavaAccess<?>> HIDDEN_RANDOMNESS =
      member(java.security.SecureRandom.class, "setSeed", "reseed")
          .or(member(Math.class, "random"))
          .or(member(StrictMath.class, "random"))
          .or(ONE_ARGUMENT_SHUFFLE)
          .or(member(System.class, "nanoTime", "identityHashCode"))
          .or(
              DescribedPredicate.describe(
                  "Object.hashCode",
                  access ->
                      access.getName().equals("hashCode")
                          && access.getTargetOwner().isEquivalentTo(Object.class)))
          .as(
              "SecureRandom.setSeed/reseed, Math/StrictMath.random, Collections.shuffle(List),"
                  + " System.nanoTime/identityHashCode or Object.hashCode");

  /**
   * {@code java.security.Security} is the JCA's global state: the provider list every {@code
   * getInstance} without a provider name resolves against. Production touches it in one place,
   * {@code BcProviderRegistration.ensureRegistered()} ({@code getProvider("BC")}, then {@code
   * addProvider} at the end of the list). Outside the two homes {@link
   * #javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()} forbids it anyway; this rule closes it
   * inside them too: {@code insertProviderAt(.., 1)} in another adapter would put BouncyCastle in
   * front of the JDK for every {@code MessageDigest} and {@code SecureRandom} of {@code
   * identity.crypt}, and {@code setProperty("securerandom.source", ..)} would change the seed
   * source.
   */
  static ArchRule securityIsTouchedByTheProviderRegistrationOnly() {
    String why =
        "the JCA provider list is global state: it is installed by"
            + " BcProviderRegistration.ensureRegistered() with getProvider/addProvider, and"
            + " nothing else reads or changes it (MS-CA §8.1, TD320)";
    DescribedPredicate<JavaClass> registration = classOrNestedIn(BcProviderRegistration.class);
    ArchRule nobodyElse =
        noClasses()
            .that(not(registration))
            .should()
            .dependOnClassesThat(equivalentTo(java.security.Security.class))
            .because(why);
    ArchRule twoMembers =
        noClasses()
            .should()
            .accessTargetWhere(
                DescribedPredicate.describe(
                    "a member of Security other than getProvider/addProvider, or one of them"
                        + " outside BcProviderRegistration",
                    access ->
                        access.getTargetOwner().isEquivalentTo(java.security.Security.class)
                            && !(Set.of("getProvider", "addProvider").contains(access.getName())
                                && registration.test(access.getOriginOwner()))))
            .because(why);
    return CompositeArchRule.of(nobodyElse).and(twoMembers);
  }

  /**
   * Both halves of the {@code java.security} sentence of §8.1, checked and reported together, with
   * the default-instance rule for both homes, the one randomness source of the adapters and the
   * {@code Security} rule.
   */
  static ArchRule javaSecurityIsConfinedToItsTwoHomes() {
    return CompositeArchRule.of(javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly())
        .and(identityCryptTakesDigestAndRandomOfJavaSecurityOnly())
        .and(adapterRandomnessIsMadeInBcSecureRandomOnly())
        .and(securityIsTouchedByTheProviderRegistrationOnly());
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
        .that(not(COMPOSITION_ROOT))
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
   * The packages that may turn a number into an id (SPEC-crypto-agility §8.1 "narrowed from {@code
   * crypto..} to {@code crypto}, {@code crypto.suite} and {@code crypto.provider.bc}"): exact
   * packages, no sub-packages.
   */
  private static final String[] ID_NAMING_PACKAGES = {
    "im.redpanda.crypto", "im.redpanda.crypto.suite", "im.redpanda.crypto.provider.bc"
  };

  /**
   * §8.2: an id is a token. Only the registry ({@code crypto.suite}), the adapters ({@code
   * crypto.provider.bc}, each names its own id) and the ports package itself turn a number into an
   * {@code AlgId} or a {@code SuiteId}. The other crypto packages of phase 2 ({@code
   * crypto.policy}, {@code crypto.identity}, {@code crypto.proto}) get their ids from the registry
   * or a codec, never from a literal (§8.1, T216).
   */
  static ArchRule idsAreNamedByNumberInTheCryptoCoreOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackages(ID_NAMING_PACKAGES)
        .should()
        .accessTargetWhere(member(AlgId.class, "of").or(member(SuiteId.class, "of")))
        .because(
            "AlgId and SuiteId are opaque (MS-CA §8.2): protocol code gets a typed suite and never"
                + " names an algorithm or a suite by number — a new algorithm is one adapter and"
                + " one registry row. Only im.redpanda.crypto, im.redpanda.crypto.suite and"
                + " im.redpanda.crypto.provider.bc name an id by number (§8.1, narrowed). Calls"
                + " and method references are both covered");
  }

  /**
   * §8.2 gives codecs {@code writeTo}/{@code readFrom}. No class outside the crypto core uses them:
   * protocol 23 carries no algorithm or suite id anywhere, and one appearing on the wire would
   * break "byte-identical". A suite-tagged onion codec of protocol 24 stays behind this rule too:
   * it has the id written and read by the crypto core ({@link #SUITE_ID_CODECS}) and never holds
   * it.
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
                + " byte-identical); a suite-tagged format has the id written and read by the"
                + " crypto core (SUITE_ID_CODECS)");
  }

  /**
   * The codecs of the suite-tagged formats outside the crypto core. They put a suite's id onto the
   * wire through {@code OnionSuite.writeId} and get the suite of an id through {@code
   * SuiteRegistry.readOnion}, so none of them names an id type.
   */
  private static final Set<String> SUITE_ID_CODECS =
      Set.of("im.redpanda.mailbox.ReturnPathV24", "im.redpanda.routing.OnionPacketV24");

  /**
   * The bytes {@code writeId} puts into a buffer name the suite, so only {@link #SUITE_ID_CODECS}
   * may ask for them: any other class could tell suites apart through them.
   */
  static ArchRule suiteIdsCrossTheWireInTheListedCodecsOnly() {
    return noClasses()
        .that(not(resideInAPackage(CRYPTO_CORE)))
        .and(not(classesNamed("SUITE_ID_CODECS", SUITE_ID_CODECS)))
        .should()
        .accessTargetWhere(
            member(OnionSuite.class, "writeId").or(member(SuiteRegistry.class, "readOnion")))
        .because(
            "a suite id as bytes is for the codecs of the suite-tagged formats only (MS-CA §8.2);"
                + " add a codec to SUITE_ID_CODECS on purpose");
  }

  @Test
  void suiteIdsCrossTheWireInTheListedCodecsOnly_andTheListIsExact() {
    suiteIdsCrossTheWireInTheListedCodecsOnly().check(productionClasses());
    assertThat(
            productionClasses().stream()
                .filter(javaClass -> !resideInAPackage(CRYPTO_CORE).test(javaClass))
                .filter(
                    javaClass ->
                        javaClass.getAccessesFromSelf().stream()
                            .anyMatch(
                                member(OnionSuite.class, "writeId")
                                        .or(member(SuiteRegistry.class, "readOnion"))
                                    ::test))
                .map(JavaClass::getName))
        .containsExactlyInAnyOrderElementsOf(SUITE_ID_CODECS);
  }

  @Test
  void suiteIdCodecRule_rejectsAnyOtherClass() {
    JavaClasses offender = new ClassFileImporter().importClasses(SuiteIdBytesFixture.class);

    assertThatThrownBy(() -> suiteIdsCrossTheWireInTheListedCodecsOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteIdBytesFixture.idBytes")
        .hasMessageContaining("SuiteIdBytesFixture.suiteOf");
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
                .or(constructorOf(SignatureScheme.class))
                .or(constructorOf(SignatureSet.class))
                .or(constructorOf(SignatureSet.Member.class))
                .or(constructorOf(RootSignatureSet.class)))
        .orShould()
        .dependOnClassesThat()
        .areAssignableTo(SuiteRegistry.Builder.class)
        .because(
            "suites and the registry are composed in im.redpanda.crypto.suite and nowhere else"
                + " (MS-CA §8.2); constructor calls and constructor references are both covered");
  }

  /**
   * T219: the variants of the root choice that take the switch position as an argument exist for
   * tests. Production code outside {@code EmbeddedRoot} asks the ones that follow the build switch.
   */
  static ArchRule theRootSwitchPositionIsChosenByEmbeddedRootOnly() {
    DescribedPredicate<JavaAccess<?>> takesThePosition =
        DescribedPredicate.describe(
            "EmbeddedRoot.choose/forUpdates(boolean, ..)",
            access ->
                member(EmbeddedRoot.class, "choose", "forUpdates").test(access)
                    && access.getTarget() instanceof AccessTarget.CodeUnitAccessTarget target
                    && !target.getRawParameterTypes().isEmpty()
                    && target.getRawParameterTypes().get(0).isEquivalentTo(boolean.class));
    return noClasses()
        .that()
        .doNotHaveFullyQualifiedName(EmbeddedRoot.class.getName())
        .should()
        .accessTargetWhere(takesThePosition)
        .because("only the build switch decides which root a build trusts (T219)");
  }

  @Test
  void theRootSwitchPositionIsNotChosenByCallers() {
    theRootSwitchPositionIsChosenByEmbeddedRootOnly().check(productionClasses());
  }

  @Test
  void rootChoiceRule_rejectsACallerThatPicksTheSwitchPosition() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(PolicyRootChoiceFixture.class, EmbeddedRoot.class);

    assertThatThrownBy(() -> theRootSwitchPositionIsChosenByEmbeddedRootOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyRootChoiceFixture.chooseWithTheSwitchOff")
        .hasMessageContaining("PolicyRootChoiceFixture.updatesWithTheSwitchOn")
        .hasMessageContaining("PolicyRootChoiceFixture.chooserByReference")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("PolicyRootChoiceFixture.allowed"));
  }

  @Test
  void introspectionRule_rejectsAskingARootProfileWhatItIs() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(RootProfileIntrospectionFixture.class, RootSignatureSet.class);

    assertThatThrownBy(() -> protocolCodeDoesNotAskASuiteWhatItIs().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("RootProfileIntrospectionFixture.nameOfAProfile")
        .hasMessageContaining("RootProfileIntrospectionFixture.algorithmsOfAProfile");
  }

  @Test
  void entryPointRule_rejectsAnEntryPointThatHandsOutARootProfile() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(PolicyRootHolderFixture.class, RootSignatureSet.class);

    assertThatThrownBy(
            () ->
                entryPointsKeepTheirSuiteToThemselves(
                        List.of(PolicyRootHolderFixture.class.getName()))
                    .check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyRootHolderFixture.published")
        .hasMessageContaining("PolicyRootHolderFixture.profile()");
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
                .or(member(SignatureSet.class, "name", "algIds"))
                .or(member(RootSignatureSet.class, "name", "algIds"))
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
          // the start self test of the composition root (review 06-1): runs a known-answer
          // vector through every port of every protocol-23 suite; private, passes no suite on.
          // App itself no longer names Protocol23Suites (it calls CryptoSelfTest.run())
          "im.redpanda.CryptoSelfTest",
          "im.redpanda.identity.NodeId", // the identity's signature scheme and onion key agreement
          "im.redpanda.mailbox.OutboundAuth", // default constructor: the verifier of the scheme
          "im.redpanda.mailbox.ReturnPath", // key length of a hop descriptor
          "im.redpanda.routing.GarlicMessage", // constructors that build or parse for protocol 23
          "im.redpanda.routing.GarlicRouter", // peels flaschenpost layers
          "im.redpanda.routing.ReverseGarlic", // builds the reply onion
          "im.redpanda.transport.PeerInHandshake"); // the link suite of a handshake

  /**
   * The classes outside {@code crypto.suite} that refer to {@code Protocol24Suites}. The codecs and
   * rules of {@code crypto.identity} get the registry as a parameter.
   */
  private static final List<String> PROTOCOL_24_ENTRY_POINTS =
      List.of(
          "im.redpanda.core.PolicyStartup", // chooses the registry of the node's crypto policy
          "im.redpanda.core.UpdateStartup", // chooses the registry of the update verifier
          // forNode: chooses the registry and sets of the node's own identity and passes them down
          "im.redpanda.crypto.identity.OwnIdentity",
          "im.redpanda.updater.PolicyTool", // chooses the registry the operator signs over
          "im.redpanda.updater.UpdateTool"); // the same for an update

  /**
   * Every declaration of the {@link #PROTOCOL_24_ENTRY_POINTS} that another class can reach, with
   * its full signature. An entry point holds the registry and the sets of protocol 24, and can hand
   * them on through a type that names neither (a record, {@code Object}, a callback, a field), so
   * the list is exact in both directions: a new or changed declaration is added here on purpose.
   */
  private static final SortedSet<String> PROTOCOL_24_ENTRY_POINT_DECLARATIONS =
      new TreeSet<>(
          List.of(
              "class im.redpanda.core.PolicyStartup extends java.lang.Object implements []",
              "class im.redpanda.core.PolicyStartup$RootChoice extends - implements []",
              "class im.redpanda.core.UpdateStartup extends java.lang.Object implements []",
              "class im.redpanda.crypto.identity.OwnIdentity extends java.lang.Object implements []",
              "class im.redpanda.updater.PolicyTool extends java.lang.Object implements []",
              "class im.redpanda.updater.UpdateTool extends java.lang.Object implements []",
              "class im.redpanda.updater.UpdateTool$RecordWriter extends - implements []",
              "im.redpanda.core.PolicyStartup$RootChoice.apply(java.util.function.Supplier<java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>>, java.util.function.Supplier<java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>>): java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>",
              "im.redpanda.crypto.identity.OwnIdentity.<init>(im.redpanda.crypto.suite.SuiteRegistry, im.redpanda.crypto.suite.SignatureSet, im.redpanda.crypto.suite.SignatureSet, im.redpanda.crypto.identity.UnixClock, im.redpanda.crypto.identity.IdentityStore): void",
              "im.redpanda.crypto.identity.OwnIdentity.<init>(im.redpanda.crypto.suite.SuiteRegistry, im.redpanda.crypto.suite.SignatureSet, im.redpanda.crypto.suite.SignatureSet, im.redpanda.crypto.identity.UnixClock, im.redpanda.crypto.identity.IdentityStore, im.redpanda.crypto.identity.OwnBundlePolicy): void",
              "im.redpanda.crypto.identity.OwnIdentity.current(): java.util.Optional<im.redpanda.crypto.identity.VerifiedBundle>",
              "im.redpanda.crypto.identity.OwnIdentity.epochWithoutSignatureSet(): long",
              "im.redpanda.crypto.identity.OwnIdentity.hopKeyChangeLeftOut(): java.util.Optional<java.lang.String>",
              "im.redpanda.crypto.identity.OwnIdentity.hopKeys(im.redpanda.crypto.suite.OnionSuite): java.util.List<im.redpanda.crypto.PrivateKey>",
              "im.redpanda.crypto.identity.OwnIdentity.isPublishedFor(long): boolean",
              "im.redpanda.crypto.identity.OwnIdentity.isPublishedForCurrentPolicy(): boolean",
              "im.redpanda.crypto.identity.OwnIdentity.refresh(): java.util.Optional<java.lang.String> throws java.security.GeneralSecurityException",
              "im.redpanda.crypto.identity.OwnIdentity.speaker(): java.util.Optional<im.redpanda.crypto.identity.IdentitySpeaker>",
              "im.redpanda.updater.UpdateTool$RecordWriter.write(int, boolean, im.redpanda.core.UpdateRecord): void throws java.io.IOException",
              "static im.redpanda.core.PolicyStartup.chooseByTheSwitch(java.util.function.Supplier<java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>>, java.util.function.Supplier<java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>>): java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>",
              "static im.redpanda.core.PolicyStartup.start(im.redpanda.core.ServerContext): void",
              "static im.redpanda.core.PolicyStartup.start(im.redpanda.core.ServerContext, java.io.File, java.util.function.Supplier<im.redpanda.crypto.suite.SuiteRegistry>, java.util.function.Supplier<java.lang.String>, im.redpanda.core.PolicyStartup$RootChoice): void",
              "static im.redpanda.crypto.identity.OwnIdentity.forNode(im.redpanda.crypto.identity.UnixClock, im.redpanda.crypto.identity.IdentityStore, im.redpanda.crypto.identity.OwnBundlePolicy): im.redpanda.crypto.identity.OwnIdentity",
              "static im.redpanda.crypto.identity.OwnIdentity.nextSeq(long, long): long",
              "static im.redpanda.updater.PolicyTool.BASELINE: java.lang.String",
              "static im.redpanda.updater.PolicyTool.BASELINE_RESOURCE: java.lang.String",
              "static im.redpanda.updater.PolicyTool.draft(java.lang.String): im.redpanda.crypto.policy.PolicyDraft throws im.redpanda.updater.PolicyToolFiles$Failure",
              "static im.redpanda.updater.PolicyTool.main([Ljava.lang.String;): void",
              "static im.redpanda.updater.PolicyTool.run([Ljava.lang.String;, im.redpanda.crypto.suite.SuiteRegistry, java.io.PrintStream, java.io.PrintStream, java.time.Clock): int",
              "static im.redpanda.core.UpdateStartup.start(im.redpanda.core.ServerContext): void",
              "static im.redpanda.core.UpdateStartup.start(im.redpanda.core.ServerContext, java.util.Optional<im.redpanda.crypto.policy.TrustedRoot>): void",
              "static im.redpanda.updater.UpdateTool.main([Ljava.lang.String;): void",
              "static im.redpanda.updater.UpdateTool.run([Ljava.lang.String;, im.redpanda.crypto.suite.SuiteRegistry, java.io.PrintStream, java.io.PrintStream, java.time.Clock): int",
              "static im.redpanda.updater.UpdateTool.run([Ljava.lang.String;, im.redpanda.crypto.suite.SuiteRegistry, java.io.PrintStream, java.io.PrintStream, java.time.Clock, im.redpanda.updater.UpdateTool$RecordWriter): int"));

  /**
   * The declarations of the entry points and their nested classes that are not private and not
   * synthetic, outside private classes: {@code owner.name(parameter types): type}, generic types in
   * full, with {@code static} and thrown types; and of each of these classes what it inherits from,
   * {@code class name extends superclass implements [interfaces]}.
   */
  static SortedSet<String> entryPointDeclarations(JavaClasses classes, List<String> entryPoints) {
    DescribedPredicate<JavaClass> names = classOrNestedIn(entryPoints.toArray(String[]::new));
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!names.test(javaClass) || isHidden(javaClass)) {
        continue;
      }
      result.add(inheritance(javaClass));
      Stream.concat(javaClass.getFields().stream(), javaClass.getCodeUnits().stream())
          .filter(
              member ->
                  !member.getModifiers().contains(JavaModifier.PRIVATE)
                      && !member.getModifiers().contains(JavaModifier.SYNTHETIC)
                      && !(member instanceof JavaStaticInitializer))
          .map(BoundedContextArchitectureTest::fullSignature)
          .forEach(result::add);
    }
    return result;
  }

  private static String inheritance(JavaClass javaClass) {
    return "class "
        + javaClass.getName()
        + " extends "
        + javaClass.getSuperclass().map(JavaType::getName).orElse("-")
        + " implements "
        + javaClass.getInterfaces().stream().map(JavaType::getName).sorted().toList();
  }

  /** Private, anonymous or local, itself or by an enclosing class. */
  private static boolean isHidden(JavaClass javaClass) {
    for (JavaClass c = javaClass; c != null; c = c.getEnclosingClass().orElse(null)) {
      if (c.getModifiers().contains(JavaModifier.PRIVATE)
          || c.isAnonymousClass()
          || c.isLocalClass()) {
        return true;
      }
    }
    return false;
  }

  private static String fullSignature(JavaMember member) {
    StringBuilder signature = new StringBuilder();
    if (member.getModifiers().contains(JavaModifier.STATIC)) {
      signature.append("static ");
    }
    signature.append(member.getOwner().getName()).append('.').append(member.getName());
    if (member instanceof JavaField field) {
      return signature.append(": ").append(field.getType().getName()).toString();
    }
    JavaCodeUnit codeUnit = (JavaCodeUnit) member;
    signature.append(
        codeUnit.getParameterTypes().stream()
            .map(JavaType::getName)
            .collect(Collectors.joining(", ", "(", ")")));
    signature.append(": ").append(codeUnit.getReturnType().getName());
    codeUnit
        .getExceptionTypes()
        .forEach(thrown -> signature.append(" throws ").append(thrown.getName()));
    return signature.toString();
  }

  @Test
  void theProtocol24EntryPointsDeclareExactlyThePinnedSignatures() {
    assertThat(entryPointDeclarations(productionClasses(), PROTOCOL_24_ENTRY_POINTS))
        .as(
            "reachable declarations of the protocol-24 entry points: a new or changed one goes on"
                + " PROTOCOL_24_ENTRY_POINT_DECLARATIONS on purpose, a missing one means it is"
                + " stale")
        .containsExactlyElementsOf(PROTOCOL_24_ENTRY_POINT_DECLARATIONS);
  }

  @Test
  void entryPointSignaturePin_seesDeclarationsThatNameNoSuite() {
    String fixture = "im.redpanda.core.EntryPointSignatureFixture";
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                EntryPointSignatureFixture.class,
                EntryPointSignatureFixture.Holder.class,
                EntryPointSignatureFixture.Inheriting.class);

    assertThat(entryPointDeclarations(offender, List.of(fixture)))
        .contains(
            fixture + ".anything: java.lang.Object",
            fixture + ".callback(java.util.function.Consumer<java.util.List<?>>): void",
            "static " + fixture + ".holder(): " + fixture + "$Holder",
            "class " + fixture + "$Holder extends java.lang.Record implements []",
            "class "
                + fixture
                + "$Inheriting extends java.util.ArrayList<java.lang.Object>"
                + " implements [java.util.function.Supplier<java.lang.Object>]",
            fixture + "$Holder.held(): java.lang.Object")
        .noneMatch(declaration -> declaration.contains("ownValue"));
  }

  /**
   * The classes that translate between ids and the numbers of protobuf fields: the codec itself and
   * the two formats whose entries are ordered by that number. Anywhere else the number would let
   * code branch on an algorithm or a suite by value (§8.2).
   */
  private static final List<String> ID_CODECS =
      List.of(
          "im.redpanda.crypto.identity.BundleContent",
          "im.redpanda.crypto.identity.IdentityAnchor",
          "im.redpanda.crypto.policy.LinkNegotiator", // hello fields list suites by number
          "im.redpanda.crypto.policy.PolicyContent",
          "im.redpanda.crypto.proto.CryptoProtoCodec");

  static ArchRule idsBecomeNumbersInTheIdCodecsOnly() {
    return noClasses()
        .that(
            DescribedPredicate.describe(
                "are not an id codec",
                (JavaClass javaClass) -> !ID_CODECS.contains(javaClass.getName())))
        .should()
        .accessTargetWhere(member(CryptoProtoCodec.class, "wireValue", "algId", "suiteId"))
        .because(
            "an AlgId or SuiteId as a number is for wire formats only (MS-CA §8.2); add a codec"
                + " to ID_CODECS on purpose");
  }

  /**
   * The state of the node's own identity holds the private seeds of its anchor: outside the two
   * classes that keep it, only the state file in core touches it.
   */
  static ArchRule identityStateIsTouchedByItsStoreOnly() {
    return noClasses()
        .that(
            areNoneOf(
                IdentityState.class.getName(),
                OwnIdentity.class.getName(),
                "im.redpanda.core.IdentityAnchorFile"))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "is a member of IdentityState",
                (JavaAccess<?> access) ->
                    access.getTargetOwner().isEquivalentTo(IdentityState.class)))
        .because("its keys are the node's identity; only its store needs them");
  }

  /**
   * Writing through the state file adapters would replace the node's identity as surely as writing
   * the state itself: only the start of the node creates them.
   */
  static ArchRule identityFilesAreUsedByTheStartupOnly() {
    String anchorFile = "im.redpanda.core.IdentityAnchorFile";
    String cacheFile = "im.redpanda.core.KeyBundleCacheFile";
    return noClasses()
        .that(areNoneOf(anchorFile, cacheFile, "im.redpanda.core.OwnIdentityStartup"))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "is a member of a state file of the identity",
                (JavaAccess<?> access) ->
                    access.getTargetOwner().getName().equals(anchorFile)
                        || access.getTargetOwner().getName().equals(cacheFile)))
        .because("they are the node's identity and bundle cache on disk");
  }

  /**
   * Choosing the node's algorithms and signing belong to the start of the node, off the selector.
   */
  static ArchRule ownIdentityIsRunByItsStartupOnly() {
    return noClasses()
        .that(areNoneOf(OwnIdentity.class.getName(), "im.redpanda.core.OwnIdentityStartup"))
        .should()
        .accessTargetWhere(member(OwnIdentity.class, "forNode", "refresh"))
        .because("refresh() signs for over a second and must not run on a network thread");
  }

  /** The policy and root files and the choice of the root belong to the start of the node. */
  static ArchRule policyFilesAndRootChoiceAreUsedByTheStartupOnly() {
    String policyFile = "im.redpanda.core.PolicyFile";
    String rootFile = "im.redpanda.core.PolicyRootFile";
    return noClasses()
        // UpdateStartup has a rule of its own, theUpdateStartupTrustsTheEmbeddedRootOnly
        .that(
            areNoneOf(
                policyFile,
                rootFile,
                "im.redpanda.core.PolicyStartup",
                "im.redpanda.core.UpdateStartup"))
        .and()
        .resideOutsideOfPackage("im.redpanda.crypto.policy")
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "is a policy file, the root file or EmbeddedRoot.choose",
                (JavaAccess<?> access) -> {
                  String owner = access.getTargetOwner().getName();
                  return owner.equals(policyFile)
                      || owner.equals(rootFile)
                      || (access.getTargetOwner().isEquivalentTo(EmbeddedRoot.class)
                          && access.getName().equals("choose"));
                }))
        .because("they decide what this node trusts and replace its policy on disk");
  }

  /** NodePolicy logs what becomes of a policy, so nothing else hands one in. */
  static ArchRule policiesAreAcceptedThroughNodePolicyOnly() {
    return noClasses()
        .that(areNoneOf("im.redpanda.core.NodePolicy"))
        .and()
        .resideOutsideOfPackage("im.redpanda.crypto.policy")
        .should()
        .accessTargetWhere(member(PolicyService.class, "accept"))
        .because("a new policy goes through im.redpanda.core.NodePolicy");
  }

  /** The injected test root must never verify updates; exceptions are added on purpose. */
  static ArchRule theUpdaterDoesNotKnowThePolicyRoot() {
    return noClasses()
        .that()
        .resideInAPackage("im.redpanda.updater..")
        .should()
        .dependOnClassesThat(
            DescribedPredicate.describe(
                "are the policy root or the node policy",
                (JavaClass javaClass) ->
                    List.of(
                            "im.redpanda.crypto.policy.TrustedRoot",
                            "im.redpanda.crypto.policy.EmbeddedRoot",
                            "im.redpanda.crypto.policy.RootProfile",
                            "im.redpanda.crypto.policy.PolicyService",
                            "im.redpanda.core.PolicyRootFile",
                            "im.redpanda.core.PolicyStartup",
                            "im.redpanda.core.NodePolicy")
                        .contains(javaClass.getName())));
  }

  /**
   * A policy built beside the startup would trust a root of its own: the service and the node
   * policy are built by the startup only, the root and its profile by the root file only. The
   * signing rules of the operator's tool build a profile from the keys it signs with, never a root.
   */
  static ArchRule thePolicyAndItsRootAreBuiltInOnePlaceEach() {
    return noClasses()
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "builds a policy or a root outside its place",
                (JavaAccess<?> access) -> {
                  String owner = access.getTargetOwner().getName();
                  String origin = access.getOriginOwner().getName();
                  boolean constructor = access.getName().equals("<init>");
                  if (constructor
                      && (owner.equals("im.redpanda.core.NodePolicy")
                          || owner.equals(PolicyService.class.getName()))) {
                    return !origin.equals("im.redpanda.core.PolicyStartup");
                  }
                  if (owner.equals(RootProfile.class.getName()) && access.getName().equals("of")) {
                    return !origin.equals("im.redpanda.core.PolicyRootFile")
                        && !origin.equals(PolicySigning.class.getName());
                  }
                  // a view that judges no signature set is for the operator's tool alone
                  if ((owner.equals(SigSetPolicy.class.getName()) && access.getName().equals("any"))
                      || (owner.equals(PolicySigning.class.getName())
                          && access.getName().equals("view"))) {
                    return !access.getOriginOwner().getPackageName().equals("im.redpanda.updater")
                        && !resideInAPackage(CRYPTO_CORE).test(access.getOriginOwner());
                  }
                  return constructor
                      && owner.equals(TrustedRoot.class.getName())
                      && !origin.equals("im.redpanda.core.PolicyRootFile");
                }))
        .because("only the start of the node decides what this node trusts");
  }

  /** The test root setting and the wiring of the policy stay with the start of the node. */
  static ArchRule thePolicyIsWiredByTheStartupOnly() {
    String startup = "im.redpanda.core.PolicyStartup";
    return noClasses()
        .that(areNoneOf(startup, "im.redpanda.ops.Settings"))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "is the test root setting, the policy of the context or a start with choices",
                (JavaAccess<?> access) -> {
                  String owner = access.getTargetOwner().getName();
                  String name = access.getName();
                  return owner.equals("im.redpanda.ops.Settings") && name.equals("TEST_ROOT")
                      || owner.equals("im.redpanda.core.ServerContext")
                          && name.equals("setNodePolicy")
                      || isStartOfThePolicy(access)
                          && !(access.getOriginOwner().getName().equals("im.redpanda.App")
                              && parameterCount(access) == 1);
                }))
        .because("only the start of the node decides what this node trusts");
  }

  private static boolean isStartOfThePolicy(JavaAccess<?> access) {
    return access.getTargetOwner().getName().equals("im.redpanda.core.PolicyStartup")
        && access.getName().equals("start");
  }

  private static int parameterCount(JavaAccess<?> access) {
    return ((AccessTarget.CodeUnitAccessTarget) access.getTarget()).getRawParameterTypes().size();
  }

  /**
   * Only the start of the node gives it an update verifier, and so decides that it takes updates in
   * format v2: from the embedded root, never from one of its own. The start with a given root is
   * for tests.
   */
  static ArchRule theUpdateVerifierIsSetByItsStartupOnly() {
    String startup = "im.redpanda.core.UpdateStartup";
    return noClasses()
        .that(areNoneOf(startup, EmbeddedRoot.class.getName()))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "builds or sets an update verifier, or starts it with a root of its own",
                (JavaAccess<?> access) -> {
                  String owner = access.getTargetOwner().getName();
                  String name = access.getName();
                  return owner.equals(EmbeddedRoot.class.getName()) && name.equals("forUpdates")
                      || owner.equals(UpdateVerifier.class.getName()) && name.equals("of")
                      || owner.equals("im.redpanda.core.ServerContext")
                          && name.equals("setUpdateVerifier")
                      || owner.equals(startup)
                          && !(access.getOriginOwner().getName().equals("im.redpanda.App")
                              && parameterCount(access) == 1);
                }))
        .because("an update verifier must trust the embedded root and nothing else");
  }

  /**
   * The start of the update verifier takes the root from the build and from nowhere else: what it
   * may use is listed, so a root file, a test root or a property needs a change here.
   */
  static ArchRule theUpdateStartupTrustsTheEmbeddedRootOnly() {
    List<String> used =
        List.of(
            "PolicyRootFile.embedded",
            "EmbeddedRoot.forUpdates",
            "Protocol24Suites.registry",
            "UpdateVerifier.of",
            "UpdateVerifier.rootProfile",
            "ServerContext.setUpdateVerifier",
            "ServerContext.getUpdateVerifier",
            "UpdateStartup.start",
            "Optional.ifPresent",
            "Integer.valueOf",
            // the logger
            "UpdateStartup.log",
            "LoggerFactory.getLogger",
            "Logger.info",
            "Object.<init>");
    return noClasses()
        .that()
        .haveNameMatching(".*\\.UpdateStartup(AccessFixture)?")
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "is none of " + used,
                (JavaAccess<?> access) ->
                    !used.contains(access.getTargetOwner().getSimpleName() + "." + access.getName())
                        && !access.getTargetOwner().getName().endsWith("Fixture")))
        .because("updates are verified under the embedded root and no other");
  }

  @Test
  void theUpdateStartupTakesTheEmbeddedRootAndCatchesNothing() {
    theUpdateStartupTrustsTheEmbeddedRootOnly().check(productionClasses());
    // a build with the switch on and without a usable root does not start
    assertThat(productionClasses().get(UpdateStartup.class.getName()).getCodeUnits())
        .allSatisfy(unit -> assertThat(unit.getTryCatchBlocks()).isEmpty());
  }

  @Test
  void theUpdateStartupRuleDetectsAnotherSourceOfARoot() {
    JavaClasses offender = new ClassFileImporter().importClasses(UpdateStartupAccessFixture.class);

    assertThatThrownBy(() -> theUpdateStartupTrustsTheEmbeddedRootOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyRootFile.read")
        .hasMessageContaining("java.lang.System.getProperty")
        .hasMessageContaining("Settings.TEST_ROOT");
  }

  @Test
  void theStartOfTheNodeWiresTheUpdateVerifier() {
    // no test sees these calls: the switch is off on main
    assertThat(targetsOf(App.class)).contains("UpdateStartup.start");
    assertThat(lineOfTheCall(App.class, "UpdateStartup.start"))
        .as("before the settings are loaded and any thread of the node starts")
        .isLessThan(lineOfTheCall(App.class, "LocalSettings.load"));
    assertThat(targetsOf(UpdateStartup.class))
        .contains(
            "EmbeddedRoot.forUpdates",
            "PolicyRootFile.embedded",
            "Protocol24Suites.registry",
            "UpdateVerifier.of",
            "ServerContext.setUpdateVerifier");
    theUpdateVerifierIsSetByItsStartupOnly().check(productionClasses());
    // nor does App go on without it: nothing there catches around the start
    assertThat(productionClasses().get(App.class.getName()).getCodeUnits())
        .flatExtracting(unit -> unit.getTryCatchBlocks())
        .flatExtracting(block -> block.getAccessesContainedInTryBlock())
        .extracting(access -> access.getTargetOwner().getSimpleName() + "." + access.getName())
        .isNotEmpty()
        .doesNotContain("UpdateStartup.start", "App.startServer");
  }

  @Test
  void theUpdateVerifierRuleDetectsAnotherClass() {
    JavaClasses offender = new ClassFileImporter().importClasses(UpdateStartupAccessFixture.class);

    assertThatThrownBy(() -> theUpdateVerifierIsSetByItsStartupOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("UpdateStartupAccessFixture.choose")
        .hasMessageContaining("UpdateStartupAccessFixture.build")
        .hasMessageContaining("UpdateStartupAccessFixture.set")
        .hasMessageContaining("UpdateStartupAccessFixture.startWithARootOfItsOwn")
        .hasMessageContaining("UpdateStartupAccessFixture.startAgain");
  }

  /**
   * Reading the settings file as it is and writing into it are for the tool that runs while the
   * node is stopped: in a running node the next save would undo such a write.
   */
  static ArchRule theSettingsFileIsEditedByTheUpdateToolOnly() {
    return noClasses()
        .that(areNoneOf("im.redpanda.updater.UpdateTool"))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "reads or writes the settings file past the node",
                (JavaAccess<?> access) ->
                    access.getTargetOwner().getName().equals("im.redpanda.core.LocalSettings")
                        && (access.getName().equals("read")
                            || access.getName().equals("writeUpdateRecord"))))
        .because("a running node holds its settings in memory");
  }

  @Test
  void onlyTheUpdateToolEditsTheSettingsFile() {
    theSettingsFileIsEditedByTheUpdateToolOnly().check(productionClasses());
    JavaClasses offender = new ClassFileImporter().importClasses(UpdateStartupAccessFixture.class);

    assertThatThrownBy(() -> theSettingsFileIsEditedByTheUpdateToolOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("UpdateStartupAccessFixture.readSettings")
        .hasMessageContaining("UpdateStartupAccessFixture.writeSettings");
  }

  private static List<String> targetsOf(Class<?> type) {
    return productionClasses().get(type.getName()).getAccessesFromSelf().stream()
        .map(access -> access.getTargetOwner().getSimpleName() + "." + access.getName())
        .toList();
  }

  private static int lineOfTheCall(Class<?> origin, String target) {
    return productionClasses().get(origin.getName()).getAccessesFromSelf().stream()
        .filter(a -> (a.getTargetOwner().getSimpleName() + "." + a.getName()).equals(target))
        .mapToInt(JavaAccess::getLineNumber)
        .findFirst()
        .orElseThrow();
  }

  @Test
  void theStartOfTheNodeWiresThePolicy() {
    // no test sees these calls: the switch is off on main and the other tests pass their own
    assertThat(targetsOf(App.class))
        .contains(
            "Settings.PROTOCOL_24",
            "ServerContext.setProtocol24",
            "PolicyStartup.start",
            "SeedPins.start");
    assertThat(lineOfTheCall(App.class, "ServerContext.setProtocol24"))
        .isLessThan(lineOfTheCall(App.class, "SeedPins.start"));
    // the start of the policy looks at the switch of the context, so it has to be set before
    assertThat(lineOfTheCall(App.class, "ServerContext.setProtocol24"))
        .isLessThan(lineOfTheCall(App.class, "PolicyStartup.start"));
    assertThat(targetsOf(PolicyStartup.class))
        .contains(
            "PolicyStartup.chooseByTheSwitch",
            "EmbeddedRoot.choose",
            "Settings.TEST_ROOT",
            "Protocol24Suites.registry");
  }

  @Test
  void thePolicyStaysWithItsAdaptersInCore() {
    policyFilesAndRootChoiceAreUsedByTheStartupOnly().check(productionClasses());
    policiesAreAcceptedThroughNodePolicyOnly().check(productionClasses());
    theUpdaterDoesNotKnowThePolicyRoot().check(productionClasses());
    thePolicyIsWiredByTheStartupOnly().check(productionClasses());
    thePolicyAndItsRootAreBuiltInOnePlaceEach().check(productionClasses());
  }

  @Test
  void thePolicyRulesDetectAnotherClass() {
    JavaClasses offender = new ClassFileImporter().importClasses(PolicyAccessFixture.class);
    JavaClasses updater = new ClassFileImporter().importClasses(PolicyRootReachFixture.class);

    assertThatThrownBy(() -> policyFilesAndRootChoiceAreUsedByTheStartupOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyAccessFixture.overwrite")
        .hasMessageContaining("PolicyAccessFixture.read")
        .hasMessageContaining("PolicyAccessFixture.choose");
    assertThatThrownBy(() -> policiesAreAcceptedThroughNodePolicyOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyAccessFixture.accept");
    assertThatThrownBy(() -> theUpdaterDoesNotKnowThePolicyRoot().check(updater))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TrustedRoot")
        .hasMessageContaining("EmbeddedRoot")
        .hasMessageContaining("PolicyRootFile")
        .hasMessageContaining("NodePolicy")
        .hasMessageContaining("RootProfile")
        .hasMessageContaining("PolicyService")
        .hasMessageContaining("PolicyStartup");
    assertThatThrownBy(() -> thePolicyIsWiredByTheStartupOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyAccessFixture.testRoot")
        .hasMessageContaining("PolicyAccessFixture.replace")
        .hasMessageContaining("PolicyAccessFixture.startAgain")
        .hasMessageContaining("PolicyAccessFixture.startWithAChoiceOfItsOwn");
    assertThatThrownBy(() -> thePolicyAndItsRootAreBuiltInOnePlaceEach().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyAccessFixture.wrap")
        .hasMessageContaining("PolicyAccessFixture.serve")
        .hasMessageContaining("PolicyAccessFixture.trust")
        .hasMessageContaining("PolicyAccessFixture.profile");
  }

  private static DescribedPredicate<JavaClass> areNoneOf(String... topLevelClasses) {
    List<String> allowed = List.of(topLevelClasses);
    return DescribedPredicate.describe(
        "are none of " + allowed,
        (JavaClass javaClass) -> {
          JavaClass topLevel = javaClass;
          while (topLevel.getEnclosingClass().isPresent()) {
            topLevel = topLevel.getEnclosingClass().get();
          }
          return !allowed.contains(topLevel.getName());
        });
  }

  @Test
  void theOwnIdentityStaysWithItsAdaptersInCore() {
    identityStateIsTouchedByItsStoreOnly().check(productionClasses());
    identityFilesAreUsedByTheStartupOnly().check(productionClasses());
    ownIdentityIsRunByItsStartupOnly().check(productionClasses());
  }

  @Test
  void theOwnIdentityRulesDetectAnotherClass() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(OwnIdentityAccessFixture.class, OwnIdentity.class, IdentityState.class);

    assertThatThrownBy(() -> identityStateIsTouchedByItsStoreOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("OwnIdentityAccessFixture.anchorKeys")
        .hasMessageContaining("OwnIdentityAccessFixture.sigKeys");
    assertThatThrownBy(() -> identityFilesAreUsedByTheStartupOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("OwnIdentityAccessFixture.overwrite")
        .hasMessageContaining("KeyBundleCacheFile");
    assertThatThrownBy(() -> ownIdentityIsRunByItsStartupOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("OwnIdentityAccessFixture.create")
        .hasMessageContaining("OwnIdentityAccessFixture.sign");
  }

  /** Codecs that take their suite as a parameter (PLAN §2.9) and so must never be entry points. */
  private static final List<String> SUITE_PARAMETERISED_CODECS =
      List.of(
          "im.redpanda.transport.GcmFramedStreams",
          "im.redpanda.transport.LinkKeySchedule",
          "im.redpanda.routing.FlaschenpostV2",
          "im.redpanda.routing.OnionPacketV24");

  /**
   * Top-level classes outside {@code crypto.suite} that refer to {@code Protocol23Suites} in any
   * way (call, method reference, class literal), nested classes counted under their top-level
   * class.
   */
  static SortedSet<String> classesThatPickTheirSuiteThemselves(JavaClasses classes) {
    return classesThatName(Protocol23Suites.class, classes);
  }

  private static SortedSet<String> classesThatName(Class<?> accessor, JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (javaClass.getPackageName().equals("im.redpanda.crypto.suite")) {
        continue;
      }
      boolean namesTheAccessor =
          javaClass.getDirectDependenciesFromSelf().stream()
              .anyMatch(dependency -> dependency.getTargetClass().isEquivalentTo(accessor));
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
                Utils.class,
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
        .as("a MessageDigest is made by Sha256Hash and Utils, not by another class of the package")
        .hasMessageContaining("IdentityCryptJcaFixture.allowedDigest()> calls method")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the allowances, exception types, real classes and the adapters")
                    .doesNotContain("allowedRandom")
                    .doesNotContain("<im.redpanda.identity.crypt.Utils.")
                    .doesNotContain("GeneralSecurityException")
                    .doesNotContain("NoSuchAlgorithmException")
                    .doesNotContain("<im.redpanda.identity.crypt.SecureRandoms.")
                    .doesNotContain("<im.redpanda.identity.crypt.Sha256Hash.")
                    .doesNotContain("<" + BcProviderRegistration.class.getName()));
  }

  /**
   * Review round 1 pass 2 (J7r-5): the fixture keeps to {@code new SecureRandom()} and the
   * one-argument {@code getInstance} and still weakens both. The algorithm name ("MD5") is not
   * visible; the call is, because the fixture is not one of the two digest homes.
   */
  @Test
  void identityCryptRule_rejectsASubclassedOrSeededRandomAndWeakRandomness() throws Exception {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                IdentityCryptWeakRandomFixture.class,
                IdentityCryptWeakRandomFixture.OwnDigest.class,
                Class.forName(IdentityCryptWeakRandomFixture.class.getName() + "$1"),
                SecureRandoms.class,
                Sha256Hash.class,
                Utils.class);

    assertThatThrownBy(() -> identityCryptTakesDigestAndRandomOfJavaSecurityOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .as("an anonymous subclass calls the allowed constructor and is still a subclass")
        .hasMessageContaining("IdentityCryptWeakRandomFixture$1")
        .hasMessageContaining("IdentityCryptWeakRandomFixture$OwnDigest")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.seeded()> calls method")
        .hasMessageContaining("java.security.SecureRandom.setSeed")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.utilRandom")
        .hasMessageContaining("java.util.Random")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.mathRandom")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.md5()> calls method")
        .as("randomness without a random class (round 1 pass 3, finding 7)")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.shuffle")
        .hasMessageContaining("java.util.Collections.shuffle(java.util.List)")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.clock")
        .hasMessageContaining("java.lang.System.nanoTime()")
        .hasMessageContaining("java.lang.System.identityHashCode(")
        .hasMessageContaining("IdentityCryptWeakRandomFixture.objectHash")
        .hasMessageContaining("java.lang.Object.hashCode()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the real SecureRandoms, Sha256Hash and Utils pass")
                    .doesNotContain("<im.redpanda.identity.crypt.SecureRandoms.")
                    .doesNotContain("<im.redpanda.identity.crypt.Sha256Hash.")
                    .doesNotContain("<im.redpanda.identity.crypt.Utils."));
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
            List.of(
                AlgId.class,
                LinkSuite.class,
                CryptoRegistry.class,
                BcAlgorithmProvider.class,
                CryptoProtoCodec.class,
                KeyBundle.class,
                BundleContent.class,
                RootProfile.class));
    classes.addAll(List.of(offenderAndTargets));
    return new ClassFileImporter().importClasses(classes);
  }

  @Test
  void cryptoRule_theRealClassesAlonePassTheSelfTestSetup() {
    cryptoPackagesFollowTheirDependencyTable().check(cryptoClassesWith());
    theRandomnessHomesUseTheDefaultInstancesOnly().check(cryptoClassesWith());
    adapterRandomnessIsMadeInBcSecureRandomOnly().check(cryptoClassesWith());
    adapterRandomnessNeverFallsBackToBouncyCastlesDefault().check(cryptoClassesWith());
  }

  @Test
  void adaptersNeverFallBackToBouncyCastlesDefaultRandomness() {
    adapterRandomnessNeverFallsBackToBouncyCastlesDefault().check(productionClasses());
  }

  /**
   * Step 07, review pass 1 (finding 1): the one-argument {@code ParametersWithRandom} and the
   * registrar's randomness members are rejected in an adapter; {@code new ParametersWithRandom(key,
   * random)} with the adapter's own source passes, and so does the registrar's non-random member.
   */
  @Test
  void randomnessRule_rejectsBouncyCastlesDefaultRandomnessInAnAdapter() {
    JavaClasses offender = cryptoClassesWith(AdapterRegistrarRandomFixture.class);

    assertThatThrownBy(
            () -> adapterRandomnessNeverFallsBackToBouncyCastlesDefault().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(
            "AdapterRegistrarRandomFixture.withoutRandom(org.bouncycastle.crypto.CipherParameters)>"
                + " calls constructor <org.bouncycastle.crypto.params.ParametersWithRandom.<init>"
                + "(org.bouncycastle.crypto.CipherParameters)>")
        .hasMessageContaining(
            "AdapterRegistrarRandomFixture.registrarDefault()> calls method <"
                + BC_REGISTRAR
                + ".getSecureRandom()>")
        .hasMessageContaining(
            "AdapterRegistrarRandomFixture.registrarDefaultOr(java.security.SecureRandom)> calls"
                + " method <"
                + BC_REGISTRAR
                + ".getSecureRandom(java.security.SecureRandom)>")
        .hasMessageContaining(BC_REGISTRAR + ".setSecureRandom(java.security.SecureRandom)>")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the own source handed to BouncyCastle, and a non-random member")
                    .doesNotContain("allowedWithRandom")
                    .doesNotContain("allowedConstraints"));
  }

  /**
   * Step 01, round 1 pass 3 (01-1): BouncyCastle's own randomness and environment are not on {@link
   * #ADAPTER_LIBRARY_CLASSES}; the listed classes stay unreported.
   */
  @Test
  void cryptoRule_rejectsBouncyCastleRandomnessAndEnvironmentInAnAdapter() {
    JavaClasses offender = cryptoClassesWith(AdapterRandomnessFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("org.bouncycastle.util.test.FixedSecureRandom")
        .hasMessageContaining("org.bouncycastle.crypto.prng.ThreadedSeedGenerator")
        .hasMessageContaining("org.bouncycastle.crypto.CryptoServicesRegistrar.setSecureRandom")
        .hasMessageContaining("org.bouncycastle.util.Properties.isOverrideSet")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the listed classes and the drawing from a handed-in SecureRandom")
                    .doesNotContain("<java.security.SecureRandom")
                    .doesNotContain("<java.security.Security")
                    .doesNotContain("<org.bouncycastle.jce.provider.BouncyCastleProvider")
                    .doesNotContain("allowedDraw"));
  }

  /**
   * Step 01, round 1 pass 3 (01-1): seeding, other instances, subclasses (anonymous and named, of
   * {@code SecureRandom} and {@code MessageDigest}), the process-wide JCA setup and a second {@code
   * new SecureRandom()} in an adapter, all seen by the three adapter rules of the {@code
   * java.security} sentence together.
   */
  @Test
  void randomnessRule_rejectsSeedingOtherInstancesSubclassesAndTheJcaSetup() {
    JavaClasses offender =
        cryptoClassesWith(
            AdapterRandomnessFixture.class,
            AdapterRandomnessFixture.zeros().getClass(),
            AdapterRandomnessFixture.Zero.class,
            AdapterRandomnessFixture.NoDigest.class);

    ArchRule adapterRules =
        CompositeArchRule.of(theRandomnessHomesUseTheDefaultInstancesOnly())
            .and(adapterRandomnessIsMadeInBcSecureRandomOnly())
            .and(securityIsTouchedByTheProviderRegistrationOnly());
    assertThatThrownBy(() -> adapterRules.check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("java.security.SecureRandom.getInstance(java.lang.String)")
        .hasMessageContaining("java.security.SecureRandom.setSeed(long)")
        .hasMessageContaining("java.security.SecureRandom.<init>([B)")
        .hasMessageContaining("java.security.SecureRandom.reseed()")
        .hasMessageContaining("java.security.SecureRandom.getInstanceStrong()")
        .hasMessageContaining("AdapterRandomnessFixture$1")
        .hasMessageContaining("AdapterRandomnessFixture$Zero")
        .hasMessageContaining("AdapterRandomnessFixture$NoDigest")
        .hasMessageContaining("java.security.Security.setProperty(")
        .hasMessageContaining("java.security.Security.removeProvider(")
        .hasMessageContaining(
            "AdapterRandomnessFixture.processWideSetup()> calls method"
                + " <java.security.Security.addProvider(")
        .hasMessageContaining(
            "AdapterRandomnessFixture.secondSource()> calls constructor"
                + " <java.security.SecureRandom.<init>()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("drawing from a handed-in SecureRandom is fine")
                    .doesNotContain("allowedDraw"));
  }

  @Test
  void cryptoRule_rejectsASchemaClassThatReachesIntoAContextOrALibrary() {
    JavaClasses offender = cryptoClassesWith(ProtoCodecDependencyFixture.class, Peer.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(ProtoCodecDependencyFixture.class.getName())
        .hasMessageContaining(Peer.class.getName())
        .hasMessageContaining("org.bouncycastle.crypto.digests.SHA256Digest")
        .hasMessageContaining("java.io.InputStream")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<" + CryptoProtoCodec.class.getName()));
  }

  @Test
  void cryptoRule_rejectsAnIdentityClassThatReachesIntoAContextAnAdapterOrALibrary() {
    JavaClasses offender =
        cryptoClassesWith(IdentityLibraryFixture.class, Peer.class, BcAlgorithmProvider.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(IdentityLibraryFixture.class.getName())
        .hasMessageContaining(Peer.class.getName())
        .hasMessageContaining("org.bouncycastle.crypto.digests.SHA256Digest")
        .hasMessageContaining("com.google.protobuf.CodedInputStream")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<" + BundleContent.class.getName()));
  }

  @Test
  void cryptoRule_rejectsAPolicyClassThatReachesIntoAContextAnAdapterOrALibrary() {
    JavaClasses offender =
        cryptoClassesWith(PolicyLibraryFixture.class, Peer.class, BcAlgorithmProvider.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(PolicyLibraryFixture.class.getName())
        .hasMessageContaining(Peer.class.getName())
        .hasMessageContaining("org.bouncycastle.crypto.digests.SHA256Digest")
        .hasMessageContaining("com.google.protobuf.CodedInputStream")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<" + RootProfile.class.getName()));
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
        .hasMessageContaining("java.nio.channels.SocketChannel")
        .as("System is no class of the ports, and its properties are banned as members")
        .hasMessageContaining("PortsJdkFixture.systemProperty")
        .hasMessageContaining("java.lang.System.getProperty")
        .as("Collections is on the list, its shuffle is not")
        .hasMessageContaining("PortsJdkFixture.shuffle")
        .hasMessageContaining("java.util.Collections.shuffle");
  }

  /**
   * Review round 1 pass 2 (J7r-3): what the class allow-list {@link #PURE_JDK_CLASSES} and the
   * member bans {@link #IMPURE_JDK_MEMBERS} keep out of {@code crypto.suite} — each one passed the
   * package-level whitelist of pass 1.
   */
  @Test
  void cryptoRule_rejectsASuiteClassThatUsesTheImpureJdk() {
    JavaClasses offender = cryptoClassesWith(SuiteImpureJdkFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteImpureJdkFixture.mathRandomNonce")
        .hasMessageContaining("java.lang.Math.random")
        .hasMessageContaining("SuiteImpureJdkFixture.uuidRandom")
        .hasMessageContaining("java.util.UUID.randomUUID")
        .hasMessageContaining("SuiteImpureJdkFixture.shuffle")
        .hasMessageContaining("java.util.Collections.shuffle")
        .hasMessageContaining("SuiteImpureJdkFixture.logKey")
        .hasMessageContaining("java.util.logging.Logger")
        .hasMessageContaining("SuiteImpureJdkFixture.persistKey")
        .hasMessageContaining("java.util.prefs.Preferences")
        .hasMessageContaining("SuiteImpureJdkFixture.publishSuite")
        .hasMessageContaining("java.lang.System.setProperty")
        .hasMessageContaining("SuiteImpureJdkFixture.environment")
        .hasMessageContaining("java.lang.System.getenv")
        .hasMessageContaining("SuiteImpureJdkFixture.thread")
        .hasMessageContaining("java.lang.Thread.start")
        .hasMessageContaining("SuiteImpureJdkFixture.process")
        .hasMessageContaining("java.lang.ProcessBuilder")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the pure part of Collections, and the real classes")
                    .doesNotContain("allowedUnmodifiable")
                    .doesNotContain("<im.redpanda.crypto.suite.CryptoRegistry.")
                    .doesNotContain("<im.redpanda.crypto.suite.LinkSuite."));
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

  /**
   * {@code Collections.shuffle} and {@code Class.forName} are not in this list: their classes are
   * whitelisted for {@code crypto.suite}, so the method bans catch them (next test).
   */
  @Test
  void cryptoRule_rejectsAPortsClassThatMakesRandomnessReachesTheEnvironmentOrReflects() {
    JavaClasses offender = cryptoClassesWith(PortsEnvironmentFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(PortsEnvironmentFixture.class.getName())
        .hasMessageContaining("java.util.Random.<init>")
        .hasMessageContaining("java.util.concurrent.ThreadLocalRandom")
        .hasMessageContaining("java.util.SplittableRandom")
        .hasMessageContaining("java.util.random.RandomGenerator")
        .hasMessageContaining("java.util.UUID.randomUUID")
        .hasMessageContaining("java.lang.Math.random")
        .hasMessageContaining("java.util.logging.Logger")
        .hasMessageContaining("java.util.prefs.Preferences")
        .hasMessageContaining("java.nio.file.Files")
        .hasMessageContaining("java.net.Socket")
        .hasMessageContaining("java.lang.System.setProperty")
        .hasMessageContaining("java.lang.Thread.start")
        .hasMessageContaining("java.lang.ClassLoader");
  }

  /**
   * The method bans on their own, as they act once their class is whitelisted ({@code Integer} is
   * already, {@code Collections} and {@code Class} are in {@code crypto.suite}).
   */
  @Test
  void bannedMethodRule_rejectsRandomnessEnvironmentThreadsAndReflection() {
    JavaClasses offender = cryptoClassesWith(PortsEnvironmentFixture.class);

    assertThatThrownBy(() -> cryptoPackagesCallNoBannedJdkMethod().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(PortsEnvironmentFixture.class.getName())
        .hasMessageContaining("java.lang.Math.random()")
        .hasMessageContaining("java.util.UUID.randomUUID()")
        .hasMessageContaining("java.util.Collections.shuffle(java.util.List)")
        .hasMessageContaining("java.lang.System.setProperty(")
        .hasMessageContaining("java.lang.System.getProperty(")
        .hasMessageContaining("java.lang.System.getenv(")
        .hasMessageContaining("java.lang.System.exit(")
        .hasMessageContaining("java.lang.Integer.getInteger(")
        .hasMessageContaining("java.lang.Thread.<init>(")
        .hasMessageContaining("java.lang.Thread.start()")
        .hasMessageContaining("java.lang.Class.forName(")
        .hasMessageContaining("java.lang.Class.newInstance()")
        .hasMessageContaining("java.lang.Class.getDeclaredMethods()")
        .hasMessageContaining("java.lang.ClassLoader.loadClass(")
        .hasMessageContaining("java.lang.IllegalStateException.printStackTrace()");
  }

  @Test
  void cryptoRule_rejectsAnAdapterClassWithAnotherRandomnessOrTheEnvironment() {
    JavaClasses offender = cryptoClassesWith(AdapterJdkFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(AdapterJdkFixture.class.getName())
        .hasMessageContaining("java.util.Random.<init>")
        .hasMessageContaining("java.util.concurrent.ThreadLocalRandom")
        .hasMessageContaining("java.util.SplittableRandom")
        .hasMessageContaining("java.util.random.RandomGenerator")
        .hasMessageContaining("java.nio.file.Files")
        .hasMessageContaining("java.net.Socket")
        .hasMessageContaining("java.util.logging.Logger")
        .hasMessageContaining("java.util.prefs.Preferences")
        .hasMessageNotContaining("<java.security.SecureRandom");
  }

  @Test
  void cryptoRule_rejectsASuiteClassWithRandomnessAFileOrAThread() {
    JavaClasses offender = cryptoClassesWith(SuiteEnvironmentFixture.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(SuiteEnvironmentFixture.class.getName())
        .hasMessageContaining("java.util.Random.<init>")
        .hasMessageContaining("java.util.random.RandomGenerator.of")
        .hasMessageContaining("java.nio.file.Files.write")
        .hasMessageContaining("java.lang.Thread");
  }

  @Test
  void bannedMethodRule_rejectsASuiteClassThatShufflesStartsAThreadOrLoadsAnAdapterByName() {
    JavaClasses offender = cryptoClassesWith(SuiteEnvironmentFixture.class);

    assertThatThrownBy(() -> cryptoPackagesCallNoBannedJdkMethod().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("java.util.Collections.shuffle(java.util.List)")
        .hasMessageContaining("java.lang.Thread.start()")
        .hasMessageContaining("java.lang.Class.forName(")
        .hasMessageContaining("java.lang.Class.newInstance()")
        .as("threads without new Thread (02-4, J2-7)")
        .hasMessageContaining("java.util.List.parallelStream()")
        .hasMessageContaining("java.util.stream.IntStream.parallel()")
        .hasMessageContaining("java.util.concurrent.ForkJoinPool.commonPool()")
        .hasMessageContaining("java.util.concurrent.Executors.newSingleThreadExecutor()")
        .hasMessageContaining("java.util.concurrent.ExecutorService.shutdown()")
        .hasMessageContaining("java.util.concurrent.CompletableFuture.supplyAsync(");
  }

  @Test
  void cryptoRule_rejectsAnAdapterClassThatKnowsTheRegistry() {
    JavaClasses offender =
        cryptoClassesWith(AdapterDependencyFixture.class, Protocol23Suites.class);

    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(AdapterDependencyFixture.class.getName())
        .hasMessageContaining(Protocol23Suites.class.getName())
        .as("of the JDK an adapter gets the pure part and its crypto, not files or the environment")
        .hasMessageContaining("AdapterDependencyFixture.keyFromFile")
        .hasMessageContaining("java.nio.file.Files")
        .hasMessageContaining("AdapterDependencyFixture.keyFromEnvironment")
        .hasMessageContaining("java.lang.System.getenv");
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
  void compositionRule_rejectsARootProfileBuiltInThePolicyPackage() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(PolicyRootProfileFixture.class, RootSignatureSet.class);

    assertThatThrownBy(() -> suitesAndRegistriesAreComposedInCryptoSuiteOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyRootProfileFixture.profileOfItsOwn");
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
   * The rule is narrowed to three exact packages (§8.1): a class of another crypto package — {@code
   * crypto.policy} here — that names an id by number fails, while the ports package ({@code
   * AlgId.of} itself), the registry ({@code StandardSuites}) and an adapter ({@code BcSha256}) do
   * not.
   */
  @Test
  void idNamingRule_rejectsACryptoPackageOutsideTheThreeThatMayNameIds() throws Exception {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                PolicyIdByNumberFixture.class,
                AlgId.class,
                SuiteId.class,
                Class.forName(STANDARD_SUITES),
                Class.forName("im.redpanda.crypto.provider.bc.BcSha256"));

    assertThatThrownBy(() -> idsAreNamedByNumberInTheCryptoCoreOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("PolicyIdByNumberFixture.algIdByNumber")
        .hasMessageContaining("PolicyIdByNumberFixture.suiteIdByNumber")
        .as("a method reference is not a call, and still an access")
        .hasMessageContaining("PolicyIdByNumberFixture.suiteIdByMethodReference")
        .as("the ports package, the registry and the adapter name their ids and pass")
        .satisfies(
            e ->
                assertThat(e.getMessage().lines().filter(line -> line.contains("> ")))
                    .hasSize(3)
                    .allMatch(
                        line -> line.contains("<" + PolicyIdByNumberFixture.class.getName())));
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
  void onlyThePinnedClassesPickTheirProtocol24SuiteThemselves() {
    assertThat(classesThatName(Protocol24Suites.class, productionClasses()))
        .as(
            "classes outside crypto.suite that refer to Protocol24Suites: pass the registry or the"
                + " set down, or add the class to PROTOCOL_24_ENTRY_POINTS on purpose")
        .containsExactlyElementsOf(PROTOCOL_24_ENTRY_POINTS);
  }

  @Test
  void protocol24Rule_seesACryptoClassThatPicksItsRegistry() {
    assertThat(classesThatName(Protocol24Suites.class, cryptoClassesWith(IdByValueFixture.class)))
        .containsExactly(IdByValueFixture.class.getName());
  }

  @Test
  void idsBecomeNumbersInTheIdCodecsOnlyInProduction() {
    idsBecomeNumbersInTheIdCodecsOnly().check(productionClasses());
  }

  @Test
  void idNumberRule_rejectsACryptoClassThatBranchesOnTheNumberOfAnId() {
    JavaClasses offender = cryptoClassesWith(IdByValueFixture.class);

    assertThatThrownBy(() -> idsBecomeNumbersInTheIdCodecsOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(IdByValueFixture.class.getName())
        .hasMessageContaining("wireValue")
        .hasMessageContaining("algId");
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
   * the compiled classes (ArchUnit and jdeps, 2026-12-15, round 1 pass 2), each exactly — no {@code
   * ..}: a library's sub-packages are other APIs. Two of them hash: {@code
   * io.sentry.util.StringUtils.calculateStringHash} (SHA-1) and {@code
   * org.apache.logging.log4j.core.util.NameUtil.md5}; production uses only {@code io.sentry} and
   * {@code org.apache.logging.log4j} themselves, so neither is listed. {@code io.sentry} itself is
   * not listed either but held to its classes ({@link #SENTRY_CLASSES_OF_THE_CONTEXTS}): the
   * package hands out randomness ({@code SentryUUID}, {@code SpanId}). The listed packages were
   * scanned (jdeps for {@code MessageDigest}, {@code SecureRandom}, {@code javax.crypto}, Guava's
   * hash, BouncyCastle; javap for public methods named like md5/sha/hmac/digest/cipher/crc): none
   * offers crypto; {@code org.mapdb} uses a {@code SecureRandom} internally for the seed of its
   * hash maps, which hands out nothing. Not on the list although on the compile class path
   * (transitively): the rest of Guava ({@code com.google.common.hash} computes HMACs),
   * kotlin-stdlib, eclipse-collections, apfloat, jheaps, log4j-core, the sub-packages of sentry. A
   * package goes on the list with its first use, consciously; never one that offers crypto. Exact
   * in both directions ({@link #theJdkAndLibraryListsAreExact()}): a package nobody uses any more
   * fails as stale.
   *
   * <p>{@code lombok} and {@code org.jetbrains.annotations} are annotations, but with {@code CLASS}
   * retention, so they are in the class files and ArchUnit reports them as dependencies (review
   * round 1 pass 2 found no class file naming them; javap shows {@code Llombok/Generated;} in, for
   * example, {@code GMParser} and {@code @Nullable} on {@code PeerList.addPeer}): lombok marks the
   * accessors and loggers it generates {@code @lombok.Generated}, and {@code transport.PeerList}
   * and {@code routing.graph.GraphAdjacentMatrixPrinter} use {@code @Nullable}/{@code @NotNull}.
   * Dropping them would fail the rule on production; the exactness check proves both are used.
   */
  private static final String[] LIBRARIES_OF_THE_CONTEXTS = {
    "com.google.gson", // JSON: settings, node info, outbound API
    "com.google.gson.stream", // JsonReader/JsonWriter
    "com.google.protobuf", // wire messages, the generated im.redpanda.proto and outbound.v1
    "com.google.common.io", // Guava's ByteStreams in identity.crypt.Sha256Hash
    "org.apache.commons.pool2", // transport.ByteBufferPool
    "org.apache.commons.pool2.impl", // its GenericObjectPool
    "org.apache.logging.log4j", // logging (log4j-api)
    "org.slf4j", // logging
    "org.jgrapht", // routing.graph
    "org.jgrapht.alg.shortestpath",
    "org.jgrapht.graph",
    "org.mapdb", // stores
    "org.mapdb.serializer",
    "com.sun.net.httpserver", // JDK module jdk.httpserver, updater.HTTPServer
    "lombok", // @lombok.Generated (CLASS retention) on the accessors and loggers lombok generates
    "org.jetbrains.annotations", // @Nullable/@NotNull (CLASS retention): PeerList, GraphAdjacent..
  };

  /** The one library package the contexts are held to class by class. */
  private static final String SENTRY_PACKAGE = "io.sentry";

  /**
   * The classes of {@code io.sentry} production outside {@code im.redpanda.crypto..} uses today,
   * read off the compiled classes with ArchUnit (2026-12-15, step 08), each exactly; a nested class
   * is a class of its own. The functional interfaces App implements with lambdas ({@code
   * Sentry.OptionsConfiguration}, {@code ScopeCallback}) are no dependency to ArchUnit (the lambda
   * is an {@code invokedynamic}), so they are not listed; jdeps also counts {@code
   * io.sentry.protocol.SentryId}, the return type of {@code capture*}, which ArchUnit does not. The
   * package is not on {@link #LIBRARIES_OF_THE_CONTEXTS}: besides error reporting it hands out
   * non-cryptographic randomness ({@code SentryUUID.generateSentryId()/generateSpanId()} and {@code
   * new SpanId()}, from {@code io.sentry.util.UUIDGenerator}, a {@code Random}), a key or nonce a
   * context could take without naming {@code java.util.Random}. The listed classes hand out such
   * ids as well ({@code Sentry.getLastEventId()}), which the class list cannot see (a return type
   * is no dependency), so their members are pinned too ({@link #SENTRY_MEMBERS_OF_THE_CONTEXTS}).
   * Exact in both directions ({@link #theJdkAndLibraryListsAreExact()}): a class production starts
   * to use goes on here on purpose, one it no longer uses fails as stale. What a listed class does
   * inside stays unseen ({@code SentryOptions.setDsn} hashes the DSN with SHA-1 into the cache
   * path, see the "cannot see" block).
   */
  private static final Set<String> SENTRY_CLASSES_OF_THE_CONTEXTS =
      Set.of(
          "io.sentry.Breadcrumb", // transport: ByteBufferPool, ConnectionReaderThread
          "io.sentry.IScope", // App: Sentry.configureScope(scope -> ..)
          "io.sentry.Sentry", // App, ops.Log, transport: init/capture*/addBreadcrumb/flush
          "io.sentry.SentryLevel", // transport: the breadcrumb level
          "io.sentry.SentryOptions"); // App: setDsn/setRelease in Sentry.init

  /** One of {@link #SENTRY_CLASSES_OF_THE_CONTEXTS} (an array counts as its component type). */
  private static final DescribedPredicate<JavaClass> A_SENTRY_CLASS_OF_THE_CONTEXTS =
      DescribedPredicate.describe(
          "one of SENTRY_CLASSES_OF_THE_CONTEXTS",
          javaClass ->
              SENTRY_CLASSES_OF_THE_CONTEXTS.contains(javaClass.getBaseComponentType().getName()));

  /**
   * The JDK packages production outside {@code im.redpanda.crypto..} uses today (same reading as
   * {@link #LIBRARIES_OF_THE_CONTEXTS}), each exactly. An allow-list rather than {@code java..}
   * minus the known reflective areas: {@code java.beans} reflects without naming {@code
   * java.lang.reflect} ({@code new Expression(Class.class, "forName", ..)}, {@code
   * EventHandler.create(Aead.class, ..)} is a port without a class file), and so do {@code
   * javax.script}, {@code java.lang.instrument}, {@code javax.management}, {@code java.rmi}, {@code
   * javax.naming}; the next such area would pass a block-list. With the allow-list, any new JDK
   * area is a conscious addition here. The crypto parts of the listed packages have rules of their
   * own: {@code java.security} ({@link #javaSecurityIsConfinedToItsTwoHomes()}), {@code
   * java.lang.reflect} and the reflective members of {@code java.lang} ({@link
   * #reflectionIsConfinedToTheWireRegistry()}), {@code UUID} in {@code java.util}. {@code
   * java.lang.invoke} and {@code java.lang.runtime} are not listed: the {@code invokedynamic}
   * bootstraps of lambdas, string concatenation, records and pattern switches are no dependency to
   * ArchUnit, and nothing in production names those packages. Exact in both directions ({@link
   * #theJdkAndLibraryListsAreExact()}).
   */
  private static final String[] JDK_OF_THE_CONTEXTS = {
    "java.io",
    "java.lang",
    "java.lang.annotation",
    "java.lang.management", // ops.driver.ListenConsole: thread dump (ThreadMXBean)
    "java.lang.ref", // mailbox.OutboundService: WeakReference
    "java.lang.reflect", // core.WireRegistry only, see reflectionIsConfinedToTheWireRegistry()
    "java.math",
    "java.net",
    "java.nio",
    "java.nio.channels",
    "java.nio.charset",
    "java.nio.file",
    "java.nio.file.attribute",
    "java.security", // exception types; MessageDigest/SecureRandom in identity.crypt
    "java.text",
    "java.time",
    "java.util",
    "java.util.concurrent",
    "java.util.concurrent.atomic",
    "java.util.concurrent.locks",
    "java.util.function",
    "java.util.jar", // updater.UpdateTool looks at the manifest of the jar it signs
    "java.util.logging", // transport.ConnectionHandler
    "java.util.regex",
    "java.util.stream",
    "java.util.zip", // updater.UpdateTool opens the jar or apk it signs
  };

  /**
   * SPEC-crypto-agility §8.1 "crypto libraries only in {@code crypto.provider.bc}", for libraries
   * the rule of {@link #cryptoLibrariesAreUsedInTheAdapterPackageOnly()} does not name: Guava is on
   * the compile class path through mapdb, and {@code Hashing.hmacSha256(key).hashBytes(data)} in
   * transport would be a MAC of its own without any pom.xml change. So the classes outside the
   * crypto core get an allow-list like the crypto packages have one: {@code im.redpanda..}, {@link
   * #JDK_OF_THE_CONTEXTS} and {@link #LIBRARIES_OF_THE_CONTEXTS}, every package named exactly, and
   * of {@code io.sentry} the classes of {@link #SENTRY_CLASSES_OF_THE_CONTEXTS}.
   */
  static ArchRule contextsUseTheLibrariesTheyUseToday() {
    return classes()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .onlyDependOnClassesThat(
            resideInAPackage("im.redpanda..")
                .or(resideInAnyPackage(JDK_OF_THE_CONTEXTS))
                .or(resideInAnyPackage(LIBRARIES_OF_THE_CONTEXTS))
                .or(A_SENTRY_CLASS_OF_THE_CONTEXTS))
        .because(
            "crypto is reached through the ports (MS-CA §8.1), and a library or a JDK area can"
                + " wrap crypto or reflect (Guava's com.google.common.hash is there through"
                + " mapdb, java.beans calls methods by name); a package production starts to use"
                + " goes on JDK_OF_THE_CONTEXTS or LIBRARIES_OF_THE_CONTEXTS on purpose, a crypto"
                + " library never; io.sentry hands out randomness (SentryUUID, SpanId), so only"
                + " the classes of SENTRY_CLASSES_OF_THE_CONTEXTS");
  }

  /**
   * The packages, outside {@code im.redpanda..}, that the classes outside the crypto core depend
   * on, as {@link #contextsUseTheLibrariesTheyUseToday()} sees them (arrays count as their
   * component type). {@code io.sentry} itself is not among them: it is counted class by class
   * ({@link #sentryClassesOfTheContexts(JavaClasses)}); its sub-packages are.
   */
  static SortedSet<String> packagesOfTheContexts(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        result.addAll(
            foreignDependencies(javaClass).stream()
                .map(JavaClass::getPackageName)
                .filter(name -> !name.equals(SENTRY_PACKAGE))
                .collect(Collectors.toSet()));
      }
    }
    return result;
  }

  /**
   * The classes of the package {@code io.sentry} (not of its sub-packages) that the classes outside
   * the crypto core depend on: what {@link #SENTRY_CLASSES_OF_THE_CONTEXTS} must be.
   */
  static SortedSet<String> sentryClassesOfTheContexts(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        foreignDependencies(javaClass).stream()
            .filter(target -> target.getPackageName().equals(SENTRY_PACKAGE))
            .map(JavaClass::getName)
            .forEach(result::add);
      }
    }
    return result;
  }

  /**
   * The members of {@code io.sentry} production outside {@code im.redpanda.crypto..} accesses
   * today, as {@link #memberKey} gives them (owner as the call site names it, member, parameter
   * types), read off the compiled classes with ArchUnit (2026-12-15, review 08-1). Review 08-1:
   * ArchUnit counts no return type as a dependency, so {@link #SENTRY_CLASSES_OF_THE_CONTEXTS}
   * alone let {@code Object id = Sentry.getLastEventId()} take a random {@code
   * io.sentry.protocol.SentryId} (128 bits of a {@code java.util.Random}) as key material. With the
   * members pinned, {@code getLastEventId}, {@code getGlobalScope}, {@code startTransaction}, every
   * getter of {@code IScope} and every {@code capture*} overload production does not call fail on
   * first use. The two pinned {@code capture*} members return the {@code SentryId} of their event;
   * that value cannot be policed here (see the "cannot see" block). Exact in both directions
   * ({@link #sentryIsUsedThroughThePinnedMembersOnly_andTheListIsExact()}).
   */
  private static final SortedSet<String> SENTRY_MEMBERS_OF_THE_CONTEXTS =
      Collections.unmodifiableSortedSet(
          new TreeSet<>(
              List.of(
                  // transport: ByteBufferPool, ConnectionReaderThread
                  "io.sentry.Breadcrumb.<init>()",
                  "io.sentry.Breadcrumb.setCategory(String)",
                  "io.sentry.Breadcrumb.setLevel(SentryLevel)",
                  "io.sentry.Breadcrumb.setMessage(String)",
                  "io.sentry.SentryLevel.WARNING",
                  "io.sentry.Sentry.addBreadcrumb(Breadcrumb)",
                  // App: start, scope, the report of a fatal failure
                  "io.sentry.Sentry.init(OptionsConfiguration)",
                  "io.sentry.SentryOptions.setDsn(String)",
                  "io.sentry.SentryOptions.setRelease(String)",
                  "io.sentry.Sentry.configureScope(ScopeCallback)",
                  "io.sentry.IScope.setContexts(String, String)",
                  "io.sentry.Sentry.flush(long)",
                  // App.reportToSentry, ops.Log: return a random SentryId ("cannot see" block)
                  "io.sentry.Sentry.captureException(Throwable)",
                  "io.sentry.Sentry.captureMessage(String)")));

  /**
   * An access to a member of {@code io.sentry} (the package itself): the owner the access names is
   * there, or the member it resolves to is declared there.
   */
  private static boolean targetsSentry(JavaAccess<?> access) {
    AccessTarget target = access.getTarget();
    return target.getOwner().getPackageName().equals(SENTRY_PACKAGE)
        || target
            .resolveMember()
            .map(m -> m.getOwner().getPackageName().equals(SENTRY_PACKAGE))
            .orElse(false);
  }

  /**
   * Review 08-1: outside {@code im.redpanda.crypto..} a class accesses of {@code io.sentry} the
   * members of {@code members} and no other (call, method reference, field access, constructor).
   */
  static ArchRule sentryIsUsedThroughThePinnedMembersOnly(Set<String> members) {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "a member of io.sentry that is not on SENTRY_MEMBERS_OF_THE_CONTEXTS",
                access ->
                    targetsSentry(access) && !members.contains(memberKey(access.getTarget()))))
        .because(
            "io.sentry hands out non-cryptographic randomness, also as the return value of a"
                + " listed class (Sentry.getLastEventId(), a SentryId of a java.util.Random); the"
                + " contexts use the members of SENTRY_MEMBERS_OF_THE_CONTEXTS, and a new one"
                + " goes on that list on purpose");
  }

  /** The members of {@code io.sentry} the classes outside the crypto core access. */
  static SortedSet<String> sentryMembersOfTheContexts(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        javaClass.getAccessesFromSelf().stream()
            .filter(BoundedContextArchitectureTest::targetsSentry)
            .map(access -> memberKey(access.getTarget()))
            .forEach(result::add);
      }
    }
    return result;
  }

  /** The classes outside {@code im.redpanda..} a class depends on; arrays as their component. */
  private static Set<JavaClass> foreignDependencies(JavaClass javaClass) {
    return javaClass.getDirectDependenciesFromSelf().stream()
        .map(dependency -> dependency.getTargetClass().getBaseComponentType())
        .filter(target -> !target.isPrimitive())
        .filter(target -> !resideInAPackage("im.redpanda..").test(target))
        .collect(Collectors.toSet());
  }

  /**
   * The JDK classes the crypto packages use (outside {@code im.redpanda..}), less what the adapters
   * take of their libraries ({@link #ADAPTER_LIBRARY_CLASSES}) and what the registry generator
   * takes for its files ({@link #REGISTRY_GENERATOR_IO_CLASSES}): what {@link #PURE_JDK_CLASSES}
   * must be. The other sets come out of the same pass; protobuf, the library of the schema package,
   * is in none of them.
   */
  record CryptoDependencies(
      SortedSet<String> pure,
      SortedSet<String> adapterLibrary,
      SortedSet<String> generatorIo,
      SortedSet<String> generatedProto) {}

  static CryptoDependencies cryptoDependencies(JavaClasses classes) {
    CryptoDependencies result =
        new CryptoDependencies(new TreeSet<>(), new TreeSet<>(), new TreeSet<>(), new TreeSet<>());
    for (JavaClass javaClass : classes) {
      if (!resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        continue;
      }
      boolean adapter = resideInAPackage(ADAPTERS).test(javaClass);
      boolean generator = REGISTRY_GENERATOR.test(javaClass);
      boolean schema = resideInAPackage("im.redpanda.crypto.proto").test(javaClass);
      boolean protoc = GENERATED_PROTO.test(javaClass);
      boolean identity =
          resideInAnyPackage("im.redpanda.crypto.identity", "im.redpanda.crypto.policy")
              .test(javaClass);
      for (JavaClass target : foreignDependencies(javaClass)) {
        String name = target.getName();
        if (schema && target.getPackageName().equals(PROTOBUF)
            || identity && name.equals(PROTOBUF_BYTE_STRING)) {
          continue;
        }
        if (protoc && !PURE_JDK_CLASSES.contains(name)) {
          result.generatedProto().add(name);
        } else if (adapter && !PURE_JDK_CLASSES.contains(name)) {
          result.adapterLibrary().add(name);
        } else if (generator && !PURE_JDK_CLASSES.contains(name)) {
          result.generatorIo().add(name);
        } else {
          result.pure().add(name);
        }
      }
    }
    return result;
  }

  /**
   * The classes outside {@code identity.crypt} that use a randomness other than {@code
   * SecureRandom} — a {@code java.util.Random} or another {@code RandomGenerator}, the one-argument
   * {@code Collections.shuffle}, {@code Math/StrictMath.random} — read off the compiled classes
   * (2026-12-15, round 1 pass 3) and exact in both directions. None of them names anything of
   * {@code im.redpanda.crypto..}: job jitter ({@code ops.JobScheduler}), the sampling of the
   * performance test ({@code routing.PeerPerformanceTestSchedulerJob}), the order in which nodes
   * ({@code routing.graph.NodeStore}) are tried. The order of garlic entry points ({@code
   * routing.GMParser}) comes from {@code SecureRandoms} since T210. The crypto packages and {@code
   * identity.crypt} are closed to all of it by the rules above.
   */
  private static final List<String> WEAK_RANDOMNESS_USERS =
      List.of(
          "im.redpanda.ops.JobScheduler",
          "im.redpanda.routing.PeerPerformanceTestSchedulerJob",
          "im.redpanda.routing.graph.NodeStore");

  private static final DescribedPredicate<JavaAccess<?>> WEAK_RANDOM_DRAW =
      ONE_ARGUMENT_SHUFFLE
          .or(member(Math.class, "random"))
          .or(member(StrictMath.class, "random"))
          .as("Collections.shuffle(List) or Math/StrictMath.random");

  /** The top-level classes that use a weak randomness ({@link #WEAK_RANDOMNESS_USERS}). */
  static SortedSet<String> weakRandomnessUsers(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      boolean weak =
          javaClass.getDirectDependenciesFromSelf().stream()
                  .anyMatch(dependency -> WEAK_RANDOMNESS.test(dependency.getTargetClass()))
              || javaClass.getAccessesFromSelf().stream().anyMatch(WEAK_RANDOM_DRAW);
      if (weak) {
        JavaClass topLevel = javaClass;
        while (topLevel.getEnclosingClass().isPresent()) {
          topLevel = topLevel.getEnclosingClass().get();
        }
        result.add(topLevel.getName());
      }
    }
    return result;
  }

  /**
   * Review round 1 pass 2 (finding 8): the comment said {@code java.util.Random} in the contexts
   * draws "no key material", and nothing checked it — {@code routing.ZzWeakNonce} filled an AEAD
   * nonce from {@code ThreadLocalRandom} and a private key from {@code new Random(42)}. Now weak
   * randomness lives in {@code users} (with nested classes) and nowhere else, and those classes
   * name nothing of {@code im.redpanda.crypto..}: no port, no suite, no key handle. What stays
   * unseen is data flow — a pinned class handing its numbers to another class that seals with them
   * (see the "cannot see" block).
   */
  static ArchRule weakRandomnessStaysAwayFromTheCryptoCore(List<String> users) {
    DescribedPredicate<JavaClass> pinned = classOrNestedIn(users.toArray(String[]::new));
    String why =
        "keys, nonces and seeds come from SecureRandom (identity.crypt.SecureRandoms, the"
            + " adapters); java.util.Random, ThreadLocalRandom, a shuffle and Math.random are"
            + " for jitter, sampling and order in WEAK_RANDOMNESS_USERS, which touch no crypto";
    ArchRule onlyThePinned =
        noClasses()
            .that(not(pinned))
            .should()
            .dependOnClassesThat(WEAK_RANDOMNESS)
            .orShould()
            .accessTargetWhere(WEAK_RANDOM_DRAW)
            .because(why);
    ArchRule noCrypto =
        noClasses()
            .that(pinned)
            .should()
            .dependOnClassesThat()
            .resideInAPackage(CRYPTO_CORE)
            .because(why);
    return CompositeArchRule.of(onlyThePinned).and(noCrypto);
  }

  /**
   * Review round 1 pass 2 (finding 10, INFO): crypto in code that is no class file of this module —
   * a {@code native} method behind {@code System.loadLibrary}. Production has neither, so both are
   * closed: no {@code native} method, no {@code System/Runtime.load/loadLibrary}. A process ({@code
   * ProcessBuilder("openssl", ..)}) stays possible outside the crypto packages (the updater starts
   * processes); it is in the "cannot see" block.
   */
  static ArchRule noNativeCode() {
    String why =
        "crypto is the adapters' (MS-CA §8.1); a native library is crypto no rule here can read";
    ArchRule noNativeMethod = noMethods().should().haveModifier(JavaModifier.NATIVE).because(why);
    ArchRule noLoading =
        noClasses()
            .should()
            .accessTargetWhere(
                member(System.class, "load", "loadLibrary")
                    .or(member(Runtime.class, "load", "loadLibrary")))
            .because(why);
    return CompositeArchRule.of(noNativeMethod).and(noLoading);
  }

  /**
   * Writing the system properties: {@code System.setProperty}, {@code clearProperty} and {@code
   * setProperties}, called or referenced ({@code System::clearProperty}).
   */
  private static final DescribedPredicate<JavaAccess<?>> SYSTEM_PROPERTY_WRITE =
      member(System.class, "setProperty", "clearProperty", "setProperties");

  /**
   * The call sites outside {@code im.redpanda.crypto..} that may write a system property, each the
   * full signature of the method or constructor ({@code im.redpanda.X.init(java.lang.String)}), so
   * a pinned site admits no other overload (review 08-2). Empty: production writes none (ArchUnit
   * over the production classes, 2026-12-15, step 08). Unmodifiable; exact in both directions
   * ({@link #systemPropertiesAreWrittenAtThePinnedSitesOnly()}). A lambda body counts to the method
   * that encloses it (ArchUnit's origin), so a pinned site admits its lambdas too.
   */
  private static final SortedSet<String> SYSTEM_PROPERTY_WRITERS =
      Collections.unmodifiableSortedSet(new TreeSet<>(List.<String>of()));

  /**
   * The site of an access: the full signature of the method or constructor it is made from ({@code
   * im.redpanda.X.init(java.lang.String)}, a constructor is {@code X.<init>(..)}).
   */
  private static String site(JavaAccess<?> access) {
    return access.getOrigin().getFullName();
  }

  /**
   * Step 08: the process-wide properties are an input of the JDK's crypto ({@code
   * java.security.egd} and {@code securerandom.source} pick the seed source of {@code
   * SecureRandom}, {@code jdk.tls.*}, {@code java.security.properties}), and of whatever library
   * reads them. The crypto packages may not touch them at all ({@link #IMPURE_JDK_MEMBERS}, which
   * names all three); everywhere else a write is allowed at the sites of {@code writers} only.
   * {@code Security.setProperty} is closed with the rest of {@code java.security} ({@link
   * #javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly()}).
   */
  static ArchRule systemPropertiesAreWrittenAt(Set<String> writers) {
    return noClasses()
        .that()
        .resideOutsideOfPackage(CRYPTO_CORE)
        .should()
        .accessTargetWhere(
            SYSTEM_PROPERTY_WRITE.and(
                DescribedPredicate.describe(
                    "from a site not on SYSTEM_PROPERTY_WRITERS",
                    access -> !writers.contains(site(access)))))
        .because(
            "system properties configure the JDK's crypto (java.security.egd picks the seed of"
                + " SecureRandom); production writes them at the sites of SYSTEM_PROPERTY_WRITERS"
                + " only, the crypto packages never (MS-CA §8.1)");
  }

  /**
   * The sites outside the crypto core that write a system property ({@link
   * #SYSTEM_PROPERTY_WRITE}): what {@link #SYSTEM_PROPERTY_WRITERS} must be.
   */
  static SortedSet<String> systemPropertyWriters(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!resideInAPackage(CRYPTO_CORE).test(javaClass)) {
        javaClass.getAccessesFromSelf().stream()
            .filter(SYSTEM_PROPERTY_WRITE)
            .map(BoundedContextArchitectureTest::site)
            .forEach(result::add);
      }
    }
    return result;
  }

  /** The crypto packages that may name the {@code AlgorithmProvider} SPI. */
  private static final String[] ALGORITHM_PROVIDER_HOMES = {
    "im.redpanda.crypto", "im.redpanda.crypto.suite", "im.redpanda.crypto.provider.bc"
  };

  /**
   * Review 02-1 (J2-3 at the root): a context does not need to name an adapter to get raw ports;
   * {@code ServiceLoader.load(AlgorithmProvider.class)} hands it the provider, and with an id named
   * by number ({@code AlgId.of(0x0181)}) it has raw X25519 without a suite. The SPI type is
   * therefore known to the crypto packages only: the ports package declares it, {@code
   * crypto.suite} loads it, {@code crypto.provider.bc} implements it.
   */
  static ArchRule theAlgorithmProviderIsKnownToTheCryptoPackagesOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackages(ALGORITHM_PROVIDER_HOMES)
        .should()
        .dependOnClassesThat()
        .belongToAnyOf(AlgorithmProvider.class)
        .because(
            "port implementations are reached through the suite registry (MS-CA §8.1); the"
                + " AlgorithmProvider SPI hands out raw ports without a suite");
  }

  /** {@code Protocol23Suites} with nested classes: the one class that runs the service loader. */
  private static final DescribedPredicate<JavaClass> SERVICE_LOADER_HOME =
      classOrNestedIn(Protocol23Suites.class);

  /**
   * The one {@code ServiceLoader} of the node is the one that finds the {@code AlgorithmProvider}
   * (review 02-1). Any other one is a second discovery path for providers, adapters or whatever
   * else a jar registers.
   */
  static ArchRule onlyProtocol23SuitesUsesTheServiceLoader() {
    return noClasses()
        .that(not(SERVICE_LOADER_HOME))
        .should()
        .dependOnClassesThat(classOrNestedIn(java.util.ServiceLoader.class))
        .because(
            "the AlgorithmProvider is discovered in one place, Protocol23Suites (MS-CA §8.1,"
                + " review 02-1)");
  }

  /**
   * Review 02-3: {@code SuiteRegistry.Builder.allowTestOnlySuites()} is package-private, so any
   * production class of {@code crypto.suite} could build a production registry with a test-only
   * suite in it. Only tests call it. Calls and method references ({@code
   * SuiteRegistry.Builder::allowTestOnlySuites}, review round 1 pass 2, 02-3) are both covered.
   */
  static ArchRule noProductionClassOpensARegistryForTestOnlySuites() {
    return noClasses()
        .should()
        .accessTargetWhere(member(SuiteRegistry.Builder.class, "allowTestOnlySuites"))
        .because(
            "a registry a node runs with never contains a test-only suite (0xFF00-0xFFFF); only"
                + " tests open a builder for them");
  }

  @Test
  void theAlgorithmProviderIsKnownToTheCryptoPackagesOnly_inProduction() {
    theAlgorithmProviderIsKnownToTheCryptoPackagesOnly().check(productionClasses());
  }

  @Test
  void onlyProtocol23SuitesUsesTheServiceLoader_inProduction() {
    onlyProtocol23SuitesUsesTheServiceLoader().check(productionClasses());
  }

  @Test
  void noProductionClassOpensARegistryForTestOnlySuites_inProduction() {
    noProductionClassOpensARegistryForTestOnlySuites().check(productionClasses());
  }

  /** The bypass of review 02-1, from a context class, is seen by all four rules. */
  @Test
  void bypassRules_rejectTheSpiTheServiceLoaderAnIdByNumberAndAnAdapterByName() {
    // Peer: a context class that does none of it, so every rule has a clean subject too;
    // WireRegistry: the home of the reflection rule, which must not be empty
    JavaClasses context =
        new ClassFileImporter()
            .importClasses(
                TransportBypassFixture.class,
                Peer.class,
                WireRegistry.class,
                AlgorithmProvider.class,
                AlgId.class,
                SuiteId.class,
                Protocol23Suites.class);

    assertThatThrownBy(() -> theAlgorithmProviderIsKnownToTheCryptoPackagesOnly().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportBypassFixture.throughTheSpi")
        .hasMessageContaining(AlgorithmProvider.class.getName())
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<" + Peer.class.getName()));
    assertThatThrownBy(() -> onlyProtocol23SuitesUsesTheServiceLoader().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportBypassFixture.throughTheSpi")
        .hasMessageContaining("java.util.ServiceLoader.load(")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<" + Protocol23Suites.class.getName()));
    assertThatThrownBy(() -> idsAreNamedByNumberInTheCryptoCoreOnly().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("im.redpanda.crypto.AlgId.of(int)")
        .hasMessageContaining("im.redpanda.crypto.SuiteId.of(int)");
    assertThatThrownBy(() -> reflectionIsConfinedToTheWireRegistry().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("java.lang.Class.forName(")
        .hasMessageContaining("java.lang.Class.getDeclaredConstructor(")
        .hasMessageContaining("java.lang.ClassLoader.loadClass(")
        .hasMessageContaining("java.lang.reflect.Constructor")
        .hasMessageContaining("java.lang.reflect.Method")
        .hasMessageContaining("java.lang.invoke.MethodHandles")
        .hasMessageContaining("java.beans.Introspector");
    // review round 1 pass 2, 02-1: X25519 named by number past AlgId.of, and an id on the wire
    assertThatThrownBy(() -> idsAreNotOnTheWireInPhaseOne().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("im.redpanda.crypto.AlgId.readFrom(java.nio.ByteBuffer)")
        .hasMessageContaining("im.redpanda.crypto.SuiteId.readFrom(java.nio.ByteBuffer)")
        .hasMessageContaining("im.redpanda.crypto.AlgId.writeTo(java.nio.ByteBuffer)")
        .hasMessageContaining("TransportBypassFixture.readFromByReference")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<" + Peer.class.getName()));
  }

  @Test
  void testOnlyRule_rejectsAProductionClassThatOpensABuilder() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(SuiteEnvironmentFixture.class, SuiteRegistry.class, LinkSuite.class);

    assertThatThrownBy(() -> noProductionClassOpensARegistryForTestOnlySuites().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteEnvironmentFixture.openForTestOnlySuites")
        .hasMessageContaining("SuiteEnvironmentFixture.openByReference")
        .hasMessageContaining("references method <im.redpanda.crypto.suite.SuiteRegistry$Builder")
        .hasMessageContaining("allowTestOnlySuites()");
  }

  /** The one production class that reflects (over its own constant fields), with nested classes. */
  private static final DescribedPredicate<JavaClass> REFLECTION_HOME =
      classOrNestedIn(WireRegistry.class);

  /**
   * The parts of the JDK that call, load or implement code by name: reflection and method handles,
   * {@code java.beans} ({@code Expression}, {@code Statement}, {@code EventHandler}), scripting,
   * instrumentation, JMX, RMI, JNDI, and the JDK's internal and vendor packages ({@code jdk..},
   * {@code sun..}, {@code com.sun..}) — except {@code com.sun.net.httpserver}, the updater's HTTP
   * server, which reflects nothing.
   */
  private static final DescribedPredicate<JavaClass> CODE_BY_NAME =
      resideInAnyPackage(
              "java.beans..",
              "java.lang.reflect..",
              "java.lang.invoke..",
              "javax.script..",
              "java.lang.instrument..",
              "javax.management..",
              "java.rmi..",
              "javax.naming..",
              "jdk..",
              "sun..",
              "com.sun..")
          .and(not(resideInAPackage("com.sun.net.httpserver..")))
          .as(
              "java.beans, java.lang.reflect, java.lang.invoke, javax.script,"
                  + " java.lang.instrument, javax.management, java.rmi, javax.naming, jdk, sun or"
                  + " com.sun (but com.sun.net.httpserver)");

  /**
   * What {@code WireRegistry} needs of {@link #CODE_BY_NAME}: it reads the {@code public static
   * final byte} constants of the command classes through {@code Class.getDeclaredFields()}, {@code
   * Field.getModifiers/getType/getName/getByte/isAnnotationPresent} and {@code Modifier.isX}. No
   * {@code Method}, {@code Constructor} or {@code Proxy}, nothing that writes a field.
   */
  private static final DescribedPredicate<JavaClass> WHAT_THE_WIRE_REGISTRY_READS =
      belongToAnyOf(java.lang.reflect.Field.class, java.lang.reflect.Modifier.class);

  /** {@code setAccessible}, {@code trySetAccessible} and {@code Field.set*}. */
  private static final DescribedPredicate<JavaAccess<?>> WRITING_THROUGH_REFLECTION =
      DescribedPredicate.describe(
          "AccessibleObject.setAccessible/trySetAccessible or Field.set*",
          access ->
              access.getTargetOwner().isAssignableTo(java.lang.reflect.AccessibleObject.class)
                  && (access.getName().startsWith("set")
                      || access.getName().equals("trySetAccessible")));

  private static final DescribedPredicate<JavaAccess<?>> A_CLASS_BY_NAME =
      DescribedPredicate.describe(
          "Class.forName/newInstance or ClassLoader.loadClass/findClass/findSystemClass/"
              + "defineClass",
          access ->
              (Set.of("forName", "newInstance").contains(access.getName())
                      && access.getTargetOwner().isEquivalentTo(Class.class))
                  || (Set.of("loadClass", "findClass", "findSystemClass", "defineClass")
                          .contains(access.getName())
                      && access.getTargetOwner().isAssignableTo(ClassLoader.class)));

  /**
   * The members of {@code Class} that hand out the reflective objects: {@code getMethod*}, {@code
   * getDeclared*}, {@code getConstructor*}, {@code getField*}, {@code getRecordComponents}, {@code
   * getEnclosingMethod/Constructor}.
   */
  private static final DescribedPredicate<JavaAccess<?>> A_REFLECTIVE_MEMBER_OF_CLASS =
      DescribedPredicate.describe(
          "Class.getMethod*/getDeclared*/getConstructor*/getField*/getRecordComponents/"
              + "getEnclosingMethod/getEnclosingConstructor",
          access ->
              access.getTargetOwner().isEquivalentTo(Class.class)
                  && (access.getName().startsWith("getMethod")
                      || access.getName().startsWith("getDeclared")
                      || access.getName().startsWith("getConstructor")
                      || access.getName().startsWith("getField")
                      || Set.of(
                              "getRecordComponents",
                              "getEnclosingMethod",
                              "getEnclosingConstructor")
                          .contains(access.getName())));

  /**
   * A port implemented outside the adapters does not need to name an adapter, a library or an id:
   * {@code Proxy.newProxyInstance(loader, new Class<?>[] {Aead.class}, handler)} or {@code
   * java.beans.EventHandler.create(Aead.class, target, "action")} is an {@code Aead} without a
   * class file, and {@code Class.forName("javax.crypto.Cipher")} plus {@code Method.invoke} — or
   * {@code new java.beans.Expression(Class.class, "forName", ..)} plus {@code Statement} — is
   * {@code javax.crypto} without a reference to it. So the whole family of {@link #CODE_BY_NAME} is
   * closed for every class, the crypto packages included, and so are the members of {@code Class}
   * and {@code ClassLoader} that load a class or hand out a reflective object. The one exemption is
   * what production needs: {@code core.WireRegistry} reads its command constants through {@code
   * Class.getDeclaredFields()}, {@code Field} and {@code Modifier}, and nothing else.
   *
   * <p>Lambdas, string concatenation, records and pattern switches compile to {@code invokedynamic}
   * with bootstrap methods of {@code java.lang.invoke} ({@code LambdaMetafactory}, {@code
   * StringConcatFactory}, {@code ObjectMethods}, {@code SwitchBootstraps}); ArchUnit does not
   * report those as dependencies, so only code that names {@code java.lang.invoke} itself fails
   * ({@code MethodHandles.lookup()}); the production run of this rule is the proof.
   */
  static ArchRule reflectionIsConfinedToTheWireRegistry() {
    return reflectionIsConfinedTo(REFLECTION_HOME);
  }

  /**
   * {@link #reflectionIsConfinedToTheWireRegistry()} for a given home (the self-test's fixture).
   */
  static ArchRule reflectionIsConfinedTo(DescribedPredicate<JavaClass> home) {
    String why =
        "the crypto ports are implemented by the adapters and reached through the registry (MS-CA"
            + " §8.1): a Proxy, an EventHandler, a method handle, a java.beans Expression or a"
            + " class loaded by name implements or calls crypto without any reference the other"
            + " rules could see; production reflects in core.WireRegistry only, over its own"
            + " constant fields";
    ArchRule noCodeByName =
        noClasses()
            .that(not(home))
            .should()
            .dependOnClassesThat(CODE_BY_NAME)
            .orShould()
            .accessTargetWhere(A_REFLECTIVE_MEMBER_OF_CLASS)
            .because(why);
    ArchRule theHomeReadsFieldsOnly =
        noClasses()
            .that(home)
            .should()
            .dependOnClassesThat(CODE_BY_NAME.and(not(WHAT_THE_WIRE_REGISTRY_READS)))
            .orShould()
            .accessTargetWhere(
                A_REFLECTIVE_MEMBER_OF_CLASS.and(
                    not(member(Class.class, "getDeclaredFields").as("Class.getDeclaredFields"))))
            .orShould()
            .accessTargetWhere(WRITING_THROUGH_REFLECTION)
            .because(why);
    ArchRule noClassByName = noClasses().should().accessTargetWhere(A_CLASS_BY_NAME).because(why);
    return CompositeArchRule.of(noCodeByName).and(theHomeReadsFieldsOnly).and(noClassByName);
  }

  /**
   * The ports of {@code im.redpanda.crypto} and the SPI that hands them out. {@code Digest} joined
   * when {@code NodeId} started to take one (T216): like any port it is implemented in the adapters
   * only and handed on outside the crypto core through the pinned declarations only.
   */
  private static final List<Class<?>> PORTS =
      List.of(
          Aead.class,
          Kdf.class,
          Digest.class,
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
   * production test a member on it that nobody uses any more. Today: the protocol-23 accessors (the
   * suites, the signature scheme and the node seed expansion with {@code Digest.hash}), the ports
   * and sizes a suite carries, the operations of the ports and the key handles, and the provider
   * registration of the composition root. {@code AeadAuthenticationException} is only caught, which
   * is no member access. A member goes on the list with its first use, on purpose; never one that
   * yields an id or tells what a suite is ({@link #idsDoNotLeaveTheCryptoCore()}, {@link
   * #protocolCodeDoesNotAskASuiteWhatItIs()} hold for the list as for everything else).
   */
  private static final SortedSet<String> CRYPTO_MEMBERS_USED_OUTSIDE =
      Stream.of(
              // the DHT records of protocol 24 are signed by a direct identity of their secret
              members(
                  DirectSigner.class,
                  "fromSeed(SuiteRegistry, byte[])",
                  "identity()",
                  "sign(byte[], byte[])"),
              members(
                  DirectIdentity.class,
                  "fromProto(SuiteRegistry, List)",
                  "fromTlv(SuiteRegistry, byte[])",
                  "signerId()",
                  "tlv()",
                  "toProto()",
                  "verify(byte[], byte[], SignatureBlock)"),
              members(
                  DhtRecordLimits.class,
                  "STANDARD",
                  "channelRecordBytes()",
                  "mailboxRecordBytes()"),
              // T221: the protocol-24 handshake negotiates the suite, runs its KEM, resolves and
              // verifies bundles and signs with the node's speaker
              members(
                  LinkNegotiator.class,
                  "<init>(SuiteRegistry, PolicyView)",
                  "offer()",
                  "preferred()",
                  "acceptance()",
                  "select(List)",
                  "names(NegotiatedSuite, int)",
                  "stillAcceptable(NegotiatedSuite, PolicyView)",
                  "name(NegotiatedSuite)",
                  "isSunset(NegotiatedSuite, PolicyView)"),
              members(PolicyView.class, "epoch()"),
              // T222: the frame sizes and the deadline of the handshake are registry values
              members(
                  HandshakeLimits.class,
                  "STANDARD",
                  "identityMaxBytes()",
                  "verifyMaxBytes()",
                  "policyOfferMaxBytes()",
                  "alertMaxBytes()",
                  "messageMaxBytes()",
                  "earlyFramesMaxBytes()",
                  "deadlineSeconds()"),
              // T221: the links of a node build its one bundle verifier from the policy in
              // effect, speak with its own identity and recognise a connection to themselves
              members(BundleVerifier.class, "<init>(SuiteRegistry, UnixClock, SigSetPolicy)"),
              members(PolicyService.class, "current()"),
              members(OwnIdentity.class, "speaker()"),
              // the router of protocol 24 opens a layer with the node's hop keys
              members(OwnIdentity.class, "hopKeys(OnionSuite)"),
              members(Fingerprint.class, "equals(Object)"),
              members(
                  Kem.class,
                  "generateKeyPair()",
                  "publicKey(byte[])",
                  "publicKeyLength()",
                  "ciphertextLength()",
                  "encapsulate(PublicKey)",
                  "decapsulate(PrivateKey, byte[])"),
              members(Encapsulation.class, "ciphertext()", "sharedSecret()", "destroy()"),
              members(
                  BundleVerifier.class,
                  "resolve(Fingerprint, long)",
                  "verify(byte[], Fingerprint, long, SignatureBlock)",
                  "maxSigKeys()",
                  "verifySignature(VerifiedBundle, byte[], byte[], SignatureBlock)",
                  "isAcceptable(VerifiedBundle)"),
              members(BundleVerifier.Resolution.class, "state()", "bundle()"),
              members(BundleVerifier.RefState.class, "OUTDATED", "REFUSED"),
              members(BundleException.class, "reason()"),
              members(
                  BundleException.Reason.class,
                  "UNEXPECTED_REF",
                  "SIGNATURE_ALGORITHMS",
                  "EXPIRED",
                  "NOT_AFTER_TOO_FAR",
                  "SIG_KEY_UNKNOWN_ALGORITHM",
                  "SIG_SET",
                  "SEQ_NOT_HIGHER"),
              members(
                  IdentitySpeaker.class,
                  "bundle()",
                  "fingerprint()",
                  "seq()",
                  "sign(byte[], byte[])"),
              members(VerifiedBundle.class, "fingerprint()", "signedBundle()"),
              // e2e(), E2eSuite and Kdf.hash: the start self test im.redpanda.CryptoSelfTest
              // (review 06-1) runs a known-answer vector through every port of every suite
              // nodeSeedExpansion() and Digest.hash: NodeId.fromSeed expands its seed through the
              // registry's fixed purpose instead of naming SHA-256 in identity (T216)
              members(
                  Protocol23Suites.class,
                  "link()",
                  "onion()",
                  "e2e()",
                  "signature()",
                  "nodeSeedExpansion()"),
              members(LinkSuite.class, "keyAgreement()", "aead()", "kdf()"),
              members(E2eSuite.class, "keyAgreement()", "aead()", "kdf()"),
              members(OnionSuite.class, "keyAgreement()", "aead()", "kdf()", "cellSize()"),
              // the suite-tagged onion codec of protocol 24 (SUITE_ID_CODECS)
              members(OnionSuite.class, "writeId(ByteBuffer)"),
              members(SuiteRegistry.class, "readOnion(ByteBuffer)"),
              // the return path of protocol 24 expires, and its suite is checked against the policy
              members(SuiteRegistry.class, "maxReturnPathLifetimeSeconds()"),
              members(PolicyView.class, "accepts(Suite)"),
              // the sender of protocol 24 takes suite and hop keys from verified bundles
              members(PolicyView.class, "onionPreference(SuiteRegistry)"),
              members(BundleVerifier.class, "find(Fingerprint)"),
              members(VerifiedBundle.class, "content()"),
              members(BundleContent.class, "hopKey(OnionSuite)", "notAfter()"),
              members(SignatureScheme.class, "signer()", "verifier()"),
              members(
                  Aead.class,
                  "keyLength()",
                  "nonceLength()",
                  "tagLength()",
                  "seal(byte[], byte[], byte[], byte[])",
                  "open(byte[], byte[], byte[], byte[])"),
              members(
                  Kdf.class,
                  "extract(byte[], byte[])",
                  "expand(byte[], byte[], int)",
                  "hash(byte[])"),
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
              members(Digest.class, "hash(byte[])"),
              members(KeyPair.class, "publicKey()", "privateKey()"),
              members(PublicKey.class, "bytes()"),
              members(PrivateKey.class, "bytes()"),
              // KademliaId.fromFingerprint cuts the routing id from a fingerprint
              members(Fingerprint.class, "bytes()"),
              members(BcProviderRegistration.class, "ensureRegistered()"),
              // T223: the node's own bundle follows the policy, and BundleCacheKeeper keeps the
              // verified bundles of other nodes on disk
              members(
                  OwnIdentity.class,
                  "forNode(UnixClock, IdentityStore, OwnBundlePolicy)",
                  "epochWithoutSignatureSet()"),
              members(AppliedPolicy.class, "bundleDemand()"),
              members(
                  BundleVerifier.class,
                  "restore(BundleCacheSnapshot)",
                  "snapshot()",
                  "changeCount()"),
              members(BundleCacheStore.class, "load()", "save(BundleCacheSnapshot)"),
              members(StoreException.class, "getMessage()"),
              // T218: OwnIdentityStartup runs the node's own identity; the two state file adapters
              // in core map the port types, whose keys are opaque bytes, to JSON and back
              members(OwnIdentity.class, "refresh()", "hopKeyChangeLeftOut()"),
              members(
                  IdentityState.class,
                  "<init>(List, byte[], long, List, List, byte[], long, List)",
                  "hopKeyNotAfter()",
                  "retiredKemKeys()",
                  "anchorKeys()",
                  "powNonce()",
                  "seq()",
                  "sigKeys()",
                  "kemKeys()",
                  "signedBundle()"),
              members(
                  IdentityState.RetiredKey.class, "<init>(byte[], long)", "key()", "keepUntil()"),
              members(BundleCacheSnapshot.class, "<init>(List)", "entries()"),
              members(
                  BundleCacheSnapshot.Entry.class,
                  "<init>(byte[], long, byte[], long, byte[])",
                  "fingerprint()",
                  "seq()",
                  "bundleHash()",
                  "keepUntil()",
                  "signedBundle()"),
              members(StoreException.class, "<init>(String)", "<init>(String, Throwable)"),
              // T219: the start of the node chooses the root, NodePolicy runs the policy service
              // and logs epochs and layers; the two file adapters map opaque bytes
              members(Protocol24Suites.class, "registry()"),
              members(EmbeddedRoot.class, "choose(Supplier, Supplier)"),
              members(
                  PolicyService.class,
                  "<init>(SuiteRegistry, TrustedRoot, PolicyStore)",
                  "accept(byte[])",
                  "current()",
                  "equivocation()",
                  "provenEquivocation()",
                  "retryPending()",
                  "signedPolicy()",
                  "storedPolicy()",
                  "storedRejection()",
                  "unusableLayers()"),
              members(AppliedPolicy.class, "epoch()"),
              members(Equivocation.class, "epoch()", "proven()"),
              members(PolicyResult.class, "decision()"),
              members(
                  PolicyDecision.class,
                  "APPLIED",
                  "BELOW_FLOOR",
                  "MALFORMED",
                  "NOT_STORED",
                  "TOO_LARGE",
                  "WRONG_ROOT"),
              members(
                  StoredPolicy.class,
                  "IN_USE",
                  "NONE",
                  "OUTDATED",
                  "REJECTED",
                  "UNREADABLE",
                  "UNSUPPORTED"),
              // the node's pacing of writes stands between the policy service and its file
              members(PolicyStore.class, "load()", "save(byte[])"),
              members(
                  PolicyStoreException.class,
                  "<init>(String)",
                  "<init>(String, Throwable)",
                  "getCause()",
                  "getMessage()"),
              members(TrustedRoot.class, "<init>(RootProfile, long, byte[])", "profile()"),
              members(RootProfile.class, "of(SuiteRegistry, int, List)", "id()"),
              // T219: the operator's tool hands names and encoded keys to the signing rules and
              // gets bytes and lines of text back
              members(PolicyDraft.class, "<init>(long, List, List)"),
              members(PolicyDraft.Rule.class, "<init>(String, String, long)"),
              members(
                  PolicySigning.class,
                  "sign(SuiteRegistry, RootKeys, Request)",
                  "requireKeys(SuiteRegistry, RootKeys)",
                  "verify(SuiteRegistry, int, List, byte[])",
                  "signedEpoch(SuiteRegistry, PublicRoot, byte[])",
                  "describe(SuiteRegistry, byte[])"),
              members(
                  PolicySigning.RootKeys.class,
                  "<init>(int, List, List)",
                  "publicKeys()",
                  "rootProfile()"),
              members(
                  PolicySigning.PublicRoot.class,
                  "<init>(int, List)",
                  "publicKeys()",
                  "rootProfile()"),
              members(
                  PolicySigning.Request.class,
                  "<init>(PolicyDraft, long, Optional, Optional, Optional, boolean, PolicyDraft,"
                      + " long, boolean, boolean)"),
              members(
                  PolicySigning.Signed.class, "signedPolicy()", "warnings()", "alreadySigned()"),
              // T221: the codec of the protocol-24 handshake builds and reads its messages; suite
              // fields are numbers there, and only LinkNegotiator says what they stand for
              members(Fingerprint.class, "<init>(byte[])"),
              // T221: the key schedule of protocol 24 takes its lengths and algorithms from the
              // negotiated row
              members(im.redpanda.crypto.policy.NegotiatedSuite.class, "suite()", "tag()"),
              members(LinkSuite.class, "kem()"),
              members(im.redpanda.crypto.Kdf.class, "hashLength()"),
              members(im.redpanda.crypto.Kem.class, "sharedSecretLength()"),
              members(im.redpanda.crypto.SignatureBlock.class, "size()"),
              members(
                  CryptoProtoCodec.class,
                  "fromProto(SignatureBlock)",
                  "toProto(SignatureBlock)",
                  // the handshake messages are parsed where the varint lengths are checked
                  "parseClientHello(byte[])",
                  "parseServerHello(byte[])",
                  "parsePolicyOffer(byte[])",
                  "parseAlert(byte[])",
                  "parseIdentity(byte[])",
                  "parseVerify(byte[])",
                  "parseFinished(byte[])",
                  // T223: the same rule for the bodies of commands.proto and outbound.proto
                  "requireWellFormed(Message, byte[])"),
              // T223: the policy spreads over established links. Its messages, what a delivery is
              // judged by, and what a new policy says about an older link
              members(OwnIdentity.class, "isPublishedForCurrentPolicy()"),
              members(BundleVerifier.class, "acceptsSignatureSet(VerifiedBundle)"),
              members(PolicyDecision.class, "SIGNATURE_SHAPE", "BAD_SIGNATURE", "SUPERSEDED"),
              members(
                  CryptoProtoCodec.class,
                  "parsePolicyAnnounce(byte[])",
                  "parsePolicyAnswer(byte[])"),
              members(PolicyAnnounce.class, "newBuilder()", "toByteArray()", "getEpoch()"),
              members(PolicyAnnounce.Builder.class, "setEpoch(long)", "build()"),
              members(PolicyAnswer.class, "newBuilder()", "toByteArray()", "getSignedPolicy()"),
              members(PolicyAnswer.Builder.class, "setSignedPolicy(ByteString)", "build()"),
              // T223: key bundles are asked for and handed out over links, and a peer list names
              // the seq of the bundle held
              members(
                  BundleVerifier.class,
                  "peek(Fingerprint)",
                  "knownSeq(Fingerprint)",
                  "verify(byte[], Fingerprint)"),
              members(BundleException.Reason.class, "ANCHOR_SIGNATURE"),
              members(VerifiedBundle.class, "content()"),
              members(BundleContent.class, "seq()"),
              members(BundleFetchLimits.class, "STANDARD", "bundlesPerConnectionAndDay()"),
              members(
                  CryptoProtoCodec.class,
                  "parseKeyBundleRequest(byte[])",
                  "parseKeyBundleAnswer(byte[])"),
              members(
                  KeyBundleRequest.class,
                  "newBuilder()",
                  "getDefaultInstance()",
                  "toByteArray()",
                  "getFingerprint()"),
              members(KeyBundleRequest.Builder.class, "setFingerprint(ByteString)", "build()"),
              members(
                  KeyBundleAnswer.class,
                  "newBuilder()",
                  "getDefaultInstance()",
                  "toByteArray()",
                  "getFingerprint()",
                  "getSignedKeyBundle()"),
              members(
                  KeyBundleAnswer.Builder.class,
                  "setFingerprint(ByteString)",
                  "setSignedKeyBundle(ByteString)",
                  "build()"),
              // T223: the operator's tool hands a policy to a node as a light client that has it as
              // its own, and judges no signature set of that node
              members(PolicySigning.class, "view(SuiteRegistry, PublicRoot, byte[])"),
              members(PolicyResult.class, "<init>(PolicyDecision, long)"),
              members(PolicyDecision.class, "SAME"),
              members(SigSetPolicy.class, "any()"),
              // T222: a policy travels in PolicyOffer or Alert, a retry asks for another key share
              members(AppliedPolicy.class, "signedPolicy()"),
              members(PolicyResult.class, "countsAgainstSender(long)", "epoch()"),
              members(PolicyDecision.class, "LOWER_EPOCH"),
              members(ServerHello.Builder.class, "setRetry(boolean)"),
              members(PolicyOffer.class, "newBuilder()", "toByteArray()", "getSignedPolicy()"),
              members(PolicyOffer.Builder.class, "setSignedPolicy(ByteString)", "build()"),
              members(
                  Alert.class, "newBuilder()", "toByteArray()", "getCode()", "getSignedPolicy()"),
              members(
                  Alert.Builder.class, "setCode(int)", "setSignedPolicy(ByteString)", "build()"),
              members(
                  ClientHello.class,
                  "newBuilder()",
                  "toByteArray()",
                  "getClientType()",
                  "getSuitesList()",
                  "getPolicyEpoch()",
                  "getNonce()",
                  "getShareSuite()",
                  "getKemPublic()",
                  "getListenPort()"),
              members(
                  ClientHello.Builder.class,
                  "setClientType(int)",
                  "addAllSuites(Iterable)",
                  "setPolicyEpoch(long)",
                  "setNonce(ByteString)",
                  "setShareSuite(int)",
                  "setKemPublic(ByteString)",
                  "setListenPort(int)",
                  "build()"),
              members(
                  ServerHello.class,
                  "newBuilder()",
                  "toByteArray()",
                  "getSelectedSuite()",
                  "getSuitesList()",
                  "getPolicyEpoch()",
                  "getNonce()",
                  "getKemCiphertext()",
                  "getRetry()"),
              members(
                  ServerHello.Builder.class,
                  "setSelectedSuite(int)",
                  "addAllSuites(Iterable)",
                  "setPolicyEpoch(long)",
                  "setNonce(ByteString)",
                  "setKemCiphertext(ByteString)",
                  "build()"),
              members(
                  Identity.class,
                  "newBuilder()",
                  "toByteArray()",
                  "getSignedKeyBundle()",
                  "getKeyBundleRef()"),
              members(
                  Identity.Builder.class,
                  "setSignedKeyBundle(ByteString)",
                  "setKeyBundleRef(ByteString)",
                  "build()"),
              members(Verify.class, "newBuilder()", "toByteArray()", "getTranscriptSig()"),
              members(Verify.Builder.class, "setTranscriptSig(SignatureBlock)", "build()"),
              // the number of entries, bounded before the block is translated
              members(im.redpanda.crypto.proto.SignatureBlock.class, "getSigsCount()"),
              members(Finished.class, "newBuilder()", "toByteArray()", "getMac()"),
              members(Finished.Builder.class, "setMac(ByteString)", "build()"),
              // T220: the start of the node builds the update verifier; the updater hands it
              // statements and files and names the two artifacts
              members(EmbeddedRoot.class, "forUpdates(Optional)"),
              members(
                  UpdateVerifier.class,
                  "of(SuiteRegistry, TrustedRoot)",
                  "rootProfile()",
                  "digest(byte[])",
                  "verify(UpdateStatement, byte[])"),
              members(
                  UpdateStatement.class,
                  "<init>(Artifact, int, long, byte[])",
                  "checkFileLength(long)",
                  "digest()"),
              // the operator's tool signs an update file with the keys it reads
              members(UpdateSigning.class, "sign(SuiteRegistry, Artifact, long, byte[], RootKeys)"),
              members(UpdateSigning.Signed.class, "statement()", "signatureBlock()"),
              members(
                  UpdateStatement.Artifact.class,
                  "NODE_JAR",
                  "APK",
                  "of(int)",
                  "code()",
                  "values()"))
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

  /**
   * protoc's code for the messages of other schemas that embed {@code TypedKey} or {@code
   * SignatureBlock} of {@code crypto.proto} handles those two messages itself. Hand-written code
   * that reads them out of such a message still needs a listed member.
   */
  private static final DescribedPredicate<JavaAccess<?>> A_SCHEMA_EMBEDDING_A_CRYPTO_MESSAGE =
      DescribedPredicate.describe(
          "protoc's code of a message that embeds a message of crypto.proto",
          access ->
              classOrNestedIn(
                          "im.redpanda.outbound.v1.AckFetchRequest",
                          "im.redpanda.outbound.v1.FetchRequest",
                          "im.redpanda.outbound.v1.OutboundProtoV1",
                          "im.redpanda.outbound.v1.RegisterOhRequest",
                          "im.redpanda.outbound.v1.RevokeOhRequest",
                          "im.redpanda.outbound.v1.SubscribeRequest",
                          "im.redpanda.proto.Commands",
                          "im.redpanda.proto.DhtRecord")
                      .test(access.getOriginOwner())
                  && classOrNestedIn(
                          "im.redpanda.crypto.proto.CryptoProto",
                          "im.redpanda.crypto.proto.SignatureBlock",
                          "im.redpanda.crypto.proto.TypedKey")
                      .test(access.getTargetOwner()));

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
        .accessTargetWhere(
            A_CRYPTO_MEMBER_OFF_THE_LIST.and(
                DescribedPredicate.not(A_SCHEMA_EMBEDDING_A_CRYPTO_MESSAGE)))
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
                          SignatureScheme.class,
                          SignatureSet.class,
                          RootSignatureSet.class),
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
   * included). Passing a suite down as an argument is the intended way and stays open. The fields
   * javac generates for the variables an anonymous or local class captures ({@code val$suite},
   * synthetic, package-private) are left alone, as in {@link
   * #suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly()}: nobody wrote them, and no other
   * class can reach them (review round 1 pass 2, finding 9).
   */
  static ArchRule entryPointsKeepTheirSuiteToThemselves(List<String> entryPoints) {
    DescribedPredicate<JavaClass> names = classOrNestedIn(entryPoints.toArray(String[]::new));
    String why =
        "only the protocol-23 entry points pick their suite (PLAN §2.9); one that hands it out"
            + " makes every caller an entry point nobody listed";
    ArchRule accessors =
        methods()
            .that()
            .areDeclaredInClassesThat(names)
            .and(YIELD_A_SUITE_OR_A_PORT)
            .should()
            .bePrivate()
            .because(why);
    ArchRule fields =
        fields()
            .that()
            .areDeclaredInClassesThat(names)
            .and(HOLD_A_SUITE_OR_A_PORT)
            .and()
            .doNotHaveModifier(JavaModifier.SYNTHETIC)
            .should()
            .bePrivate()
            .because(why);
    return CompositeArchRule.of(accessors).and(fields);
  }

  /**
   * A type in a signature that says nothing about what it carries: a type variable ({@code <T> T}),
   * a wildcard ({@code Supplier<?>}, {@code Consumer<? super X>}), a raw generic type ({@code
   * Consumer}) or {@code Object} — anywhere in it (type arguments and arrays included).
   */
  static boolean isUntyped(JavaType type) {
    if (type instanceof JavaTypeVariable<?> || type instanceof JavaWildcardType) {
      return true;
    }
    if (type instanceof JavaGenericArrayType array) {
      return isUntyped(array.getComponentType());
    }
    if (type instanceof JavaParameterizedType parameterized) {
      return parameterized.getActualTypeArguments().stream()
          .anyMatch(BoundedContextArchitectureTest::isUntyped);
    }
    JavaClass raw = type.toErasure().getBaseComponentType();
    return raw.isEquivalentTo(Object.class) || !raw.getTypeParameters().isEmpty();
  }

  private static boolean hasAnUntypedSignature(JavaMember member) {
    if (member instanceof JavaField field) {
      return isUntyped(field.getType());
    }
    JavaCodeUnit codeUnit = (JavaCodeUnit) member;
    return isUntyped(codeUnit.getReturnType())
        || codeUnit.getParameterTypes().stream()
            .anyMatch(BoundedContextArchitectureTest::isUntyped);
  }

  /**
   * The non-private members of the protocol-23 entry points (nested classes included) whose
   * signature is untyped ({@link #isUntyped(JavaType)}), as {@link #declarationKey}. Read off the
   * compiled classes (2026-12-15, round 1 pass 3) and kept exact in both directions: four {@code
   * equals(Object)} and the {@code compute()} of {@code CryptoSelfTest}'s private {@code Step}
   * interface (interface methods are public; the interface itself is not). Not on it, on purpose:
   * {@code CryptoSelfTest.run()} returns {@code List<String>} (step 06, round 1 pass 3), a generic
   * type with a concrete, non-suite type argument, which is typed by {@link #isUntyped(JavaType)};
   * a {@code List<?>}, a raw {@code List} or a {@code List<T>} there would have to be pinned.
   */
  private static final SortedSet<String> UNTYPED_ENTRY_POINT_DECLARATIONS =
      new TreeSet<>(
          List.of(
              "im.redpanda.CryptoSelfTest$Step.compute()",
              "im.redpanda.identity.NodeId.equals(Object)",
              "im.redpanda.mailbox.ReturnPath$Hop.equals(Object)",
              "im.redpanda.mailbox.ReturnPath.equals(Object)",
              "im.redpanda.routing.GarlicMessage.equals(Object)"));

  /** An open declaration of the given entry points with an untyped signature, as a key. */
  static SortedSet<String> untypedEntryPointDeclarations(
      JavaClasses classes, List<String> entryPoints) {
    DescribedPredicate<JavaClass> names = classOrNestedIn(entryPoints.toArray(String[]::new));
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      if (!names.test(javaClass)) {
        continue;
      }
      Stream.concat(javaClass.getFields().stream(), javaClass.getCodeUnits().stream())
          .filter(member -> !member.getModifiers().contains(JavaModifier.PRIVATE))
          .filter(member -> !member.getModifiers().contains(JavaModifier.SYNTHETIC))
          .filter(BoundedContextArchitectureTest::hasAnUntypedSignature)
          .map(BoundedContextArchitectureTest::declarationKey)
          .forEach(result::add);
    }
    return result;
  }

  /**
   * Review round 1 pass 2 (finding 2): an entry point hands its suite out without a suite type in
   * the signature — {@code public static <T> T linkSuite()} (the caller writes {@code LinkSuite s =
   * PeerInHandshake.linkSuite()}, javac inserts the cast), a raw {@code Consumer}, a {@code
   * Supplier<?>}, a plain {@code Object}. None involves a suite type, so neither {@link
   * #entryPointsKeepTheirSuiteToThemselves(List)} nor {@link
   * #suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly()} sees it. The entry points are few
   * and hold a suite by definition, so for them the question is asked the other way round: a
   * non-private member (field, method, constructor; nested classes included; synthetic ones not)
   * whose signature is untyped is on {@code pinned}, today's {@code equals(Object)} and {@code
   * Step.compute()}, which a reviewer sees. Everywhere else an {@code Object} stays allowed (see
   * the "cannot see" block): Gson, the job scheduler and {@code equals} need it.
   */
  static ArchRule entryPointsHandOutNothingUntyped(List<String> entryPoints, Set<String> pinned) {
    DescribedPredicate<JavaClass> names = classOrNestedIn(entryPoints.toArray(String[]::new));
    DescribedPredicate<JavaMember> typedOrPinned =
        DescribedPredicate.describe(
            "private, synthetic, typed, or on UNTYPED_ENTRY_POINT_DECLARATIONS",
            member ->
                member.getModifiers().contains(JavaModifier.PRIVATE)
                    || member.getModifiers().contains(JavaModifier.SYNTHETIC)
                    || !hasAnUntypedSignature(member)
                    || pinned.contains(declarationKey(member)));
    String why =
        "an entry point holds a suite (PLAN §2.9); a member typed <T> T, raw, with a wildcard"
            + " or as Object hands it out without a suite type in the signature, and goes on"
            + " UNTYPED_ENTRY_POINT_DECLARATIONS on purpose";
    ArchRule fieldsTyped =
        fields().that().areDeclaredInClassesThat(names).should(be(typedOrPinned)).because(why);
    ArchRule codeUnitsTyped =
        codeUnits().that().areDeclaredInClassesThat(names).should(be(typedOrPinned)).because(why);
    return CompositeArchRule.of(fieldsTyped).and(codeUnitsTyped);
  }

  /**
   * The declarations outside {@code im.redpanda.crypto..} that are not private and whose type or
   * signature involves a suite or a port (return type, parameter types, field type; type arguments
   * and arrays included), as {@code owner.member(parameter types)} with {@code <init>} for a
   * constructor and {@code owner.field} for a field. Read off the compiled classes (2026-12-15,
   * round 1 pass 2) and kept exact in both directions: the codecs and the key schedule that take
   * their suite as a parameter (PLAN §2.9), the package-private constructors of {@code
   * GarlicMessage} and {@code PeerInHandshake} and the one of {@code OutboundAuth} that take
   * theirs, and the package-private onion helpers of routing. No field: nothing outside the crypto
   * core publishes a suite or a port.
   */
  private static final SortedSet<String> SUITE_OR_PORT_DECLARATIONS_OUTSIDE =
      new TreeSet<>(
          List.of(
              "im.redpanda.transport.v24.HandshakeV24$KemOps.decapsulate(Kem, PrivateKey, byte[])",
              "im.redpanda.transport.v24.HandshakeV24$KemOps.encapsulate(Kem, PublicKey)",
              "im.redpanda.transport.v24.HandshakeV24$KemOps.generate(Kem)",
              "im.redpanda.transport.v24.RecordKeyV24.<init>(Aead, byte[], byte[], byte[])",
              "im.redpanda.transport.v24.RecordKeyV24.<init>(Aead, byte[], byte[], byte[], long)",
              "im.redpanda.transport.v24.TranscriptV24.hash(Kdf)",
              "im.redpanda.transport.v24.TranscriptV24.retry(Kdf)",
              "im.redpanda.mailbox.OutboundAuth.<init>(Verifier)",
              "im.redpanda.mailbox.ReturnPathV24.<init>(OnionSuite, long, OhId, byte[], List)",
              "im.redpanda.mailbox.ReturnPathV24.suite()",
              "im.redpanda.routing.FlaschenpostV2.bodyHeaderLength(OnionSuite)",
              "im.redpanda.routing.FlaschenpostV2.buildPacket(OnionSuite, int, KademliaId, byte[])",
              "im.redpanda.routing.FlaschenpostV2.encryptLayer(OnionSuite, PublicKey, KademliaId,"
                  + " byte[])",
              "im.redpanda.routing.FlaschenpostV2.headerLength(OnionSuite)",
              "im.redpanda.routing.FlaschenpostV2.maxCiphertextLength(OnionSuite)",
              "im.redpanda.routing.FlaschenpostV2.minCiphertextLength(OnionSuite)",
              "im.redpanda.routing.FlaschenpostV2.parse(OnionSuite, byte[])",
              "im.redpanda.routing.GarlicMessage.<init>(OnionSuite, ServerContext, KademliaId,"
                  + " Supplier)",
              "im.redpanda.routing.GarlicMessage.<init>(OnionSuite, ServerContext, byte[])",
              "im.redpanda.routing.GarlicMessage.openLayer(OnionSuite, PrivateKey, byte[], byte[],"
                  + " byte[], byte[])",
              "im.redpanda.routing.GarlicMessage.sealLayer(OnionSuite, PrivateKey, byte[],"
                  + " PublicKey, byte[], byte[], byte[])",
              "im.redpanda.routing.HopDirectoryV24.select(BundleVerifier, List, List)",
              "im.redpanda.routing.HopDirectoryV24$Selection.<init>(OnionSuite, List, long)",
              "im.redpanda.routing.HopDirectoryV24$Selection.suite()",
              "im.redpanda.routing.OnionPacketV24.bodyHeaderLength(OnionSuite)",
              "im.redpanda.routing.OnionPacketV24.buildPacket(OnionSuite, int, KademliaId, byte[])",
              "im.redpanda.routing.OnionPacketV24.encryptLayer(OnionSuite, PublicKey, KademliaId,"
                  + " byte[])",
              "im.redpanda.routing.OnionPacketV24.getSuite()",
              "im.redpanda.routing.OnionPacketV24.headerLength(OnionSuite)",
              "im.redpanda.routing.OnionPacketV24.maxCiphertextLength(OnionSuite)",
              "im.redpanda.routing.OnionPacketV24.minCiphertextLength(OnionSuite)",
              "im.redpanda.routing.ReverseGarlic.buildOnion(OnionSuite, ReturnPath, byte[])",
              "im.redpanda.routing.ReverseGarlicV24.wrap(OnionSuite, List, byte[])",
              "im.redpanda.transport.GcmFramedStreams.<init>(Aead, byte[], byte[])",
              "im.redpanda.transport.GcmFramedStreams.frameOverhead(Aead)",
              "im.redpanda.transport.LinkKeySchedule.derive(LinkSuite, PrivateKey, byte[], byte[],"
                  + " byte[], boolean)",
              "im.redpanda.transport.PeerInHandshake.<init>(String, Peer, SocketChannel, boolean,"
                  + " LinkSuite)"));

  private static boolean involveASuiteOrAPort(JavaType type) {
    return Stream.concat(
            Stream.of(type.toErasure().getBaseComponentType()),
            type.getAllInvolvedRawTypes().stream())
        .anyMatch(A_SUITE_OR_A_PORT);
  }

  /**
   * A field or code unit that a class outside the crypto core declares, non-private, by hand. The
   * constructor of an anonymous or local class is left out like a synthetic member: javac passes
   * the captured variables through it ({@code PeerInHandshake$1.<init>(LinkSuite)}), and no source
   * outside the enclosing method can name the class to call it (round 1 pass 3, the sister of
   * finding 9). Its methods and fields stay in: one that returns a suite still needs a supertype
   * that says so to leave the method.
   */
  private static boolean anOpenDeclarationOutside(JavaMember member) {
    return !resideInAPackage(CRYPTO_CORE).test(member.getOwner())
        && !member.getModifiers().contains(JavaModifier.PRIVATE)
        && !member.getModifiers().contains(JavaModifier.SYNTHETIC)
        && !(member instanceof JavaConstructor
            && (member.getOwner().isAnonymousClass() || member.getOwner().isLocalClass()));
  }

  /** The key of {@link #SUITE_OR_PORT_DECLARATIONS_OUTSIDE} for a field or a code unit. */
  private static String declarationKey(JavaMember member) {
    String parameters =
        member instanceof JavaCodeUnit codeUnit
            ? codeUnit.getRawParameterTypes().stream()
                .map(JavaClass::getSimpleName)
                .collect(Collectors.joining(", ", "(", ")"))
            : "";
    return member.getOwner().getName() + "." + member.getName() + parameters;
  }

  private static boolean involvesASuiteOrAPort(JavaMember member) {
    if (member instanceof JavaField field) {
      return involveASuiteOrAPort(field.getType());
    }
    JavaCodeUnit codeUnit = (JavaCodeUnit) member;
    return involveASuiteOrAPort(codeUnit.getReturnType())
        || codeUnit.getParameterTypes().stream()
            .anyMatch(BoundedContextArchitectureTest::involveASuiteOrAPort);
  }

  /** The open declarations outside the crypto core that involve a suite or a port. */
  static SortedSet<String> suiteOrPortDeclarationsOutside(JavaClasses classes) {
    SortedSet<String> result = new TreeSet<>();
    for (JavaClass javaClass : classes) {
      Stream.concat(javaClass.getFields().stream(), javaClass.getCodeUnits().stream())
          .filter(BoundedContextArchitectureTest::anOpenDeclarationOutside)
          .filter(BoundedContextArchitectureTest::involvesASuiteOrAPort)
          .map(BoundedContextArchitectureTest::declarationKey)
          .forEach(result::add);
    }
    return result;
  }

  private static final DescribedPredicate<JavaMember> PINNED_OR_FREE_OF_SUITES_AND_PORTS =
      DescribedPredicate.describe(
          "private, free of suite and port types, or on SUITE_OR_PORT_DECLARATIONS_OUTSIDE",
          member ->
              !anOpenDeclarationOutside(member)
                  || !involvesASuiteOrAPort(member)
                  || SUITE_OR_PORT_DECLARATIONS_OUTSIDE.contains(declarationKey(member)));

  /**
   * {@link #entryPointsKeepTheirSuiteToThemselves(List)} looks at the entry points. A suite leaves
   * an entry point as easily through a callback ({@code public static void
   * withLinkSuite(Consumer<LinkSuite>)}), through a holder of another class ({@code Holder.link =
   * suite} into a {@code public static LinkSuite}) or a setter there, and every class that reads it
   * then picks the suite without naming {@code Protocol23Suites} (PLAN §2.9). So the question goes
   * to every declaration outside {@code im.redpanda.crypto..}: a non-private field, method or
   * constructor whose type or signature involves a suite or a port — return or parameter type, a
   * type argument ({@code Consumer<LinkSuite>}, {@code AtomicReference<Aead>}), an array — is on
   * {@link #SUITE_OR_PORT_DECLARATIONS_OUTSIDE}, which a reviewer sees. And no static field outside
   * the crypto core holds a suite or a port unless it is private, pinned or not: a static field is
   * a global, and a global suite is an entry point for everybody.
   *
   * <p>Private members, lambdas (private synthetic methods) and the fields javac generates for
   * captured variables ({@code val$suite}, synthetic) are left alone: no other class can reach
   * them.
   */
  static ArchRule suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly() {
    String why =
        "a suite is picked by the protocol-23 entry points and handed down to the codecs as a"
            + " parameter (PLAN §2.9); a field, accessor or callback that hands one on is a new"
            + " way to get a suite and goes on SUITE_OR_PORT_DECLARATIONS_OUTSIDE on purpose";
    ArchRule fieldsPinned =
        fields()
            .that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackage(CRYPTO_CORE)
            .should(be(PINNED_OR_FREE_OF_SUITES_AND_PORTS))
            .because(why);
    ArchRule codeUnitsPinned =
        codeUnits()
            .that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackage(CRYPTO_CORE)
            .should(be(PINNED_OR_FREE_OF_SUITES_AND_PORTS))
            .because(why);
    ArchRule noGlobalSuite =
        fields()
            .that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackage(CRYPTO_CORE)
            .and()
            .areStatic()
            .should(
                be(
                    DescribedPredicate.describe(
                        "private or free of suite and port types",
                        field ->
                            field.getModifiers().contains(JavaModifier.PRIVATE)
                                || !involveASuiteOrAPort(field.getType()))))
            .because(why);
    return CompositeArchRule.of(fieldsPinned).and(codeUnitsPinned).and(noGlobalSuite);
  }

  private static final String PROTOCOL_24 = "im.redpanda.transport.v24";

  /** The JDK and library classes {@link #PROTOCOL_24} uses, each exactly. */
  private static final Set<String> PROTOCOL_24_CLASSES =
      Set.of(
          "com.google.protobuf.ByteString",
          "java.io.ByteArrayOutputStream", // the handshake transcript
          "java.lang.Enum",
          "java.lang.FunctionalInterface",
          "java.lang.IllegalArgumentException",
          "java.lang.IllegalStateException",
          "java.lang.Integer",
          "java.lang.Math",
          "java.lang.Object",
          "java.lang.Record",
          "java.lang.String",
          "java.nio.ByteBuffer",
          "java.nio.charset.StandardCharsets",
          "java.security.GeneralSecurityException",
          "java.security.InvalidKeyException", // a KEM key that is malformed or degenerate
          "java.util.ArrayList",
          "java.util.Arrays",
          "java.util.Iterator",
          "java.util.List",
          "java.util.Optional",
          "java.util.function.Supplier", // the policy in force, and the nonces of the caller
          "java.util.stream.Stream");

  /**
   * The protocol-24 package is a function of what it is handed: bytes and values in, bytes and
   * values out. It sees the crypto core and the classes of {@link #PROTOCOL_24_CLASSES}, so no
   * context, socket, channel, thread, clock or random source, and it calls none of {@link
   * #IMPURE_JDK_MEMBERS}.
   */
  static ArchRule protocol24IsPureProtocol() {
    String why =
        "the protocol of a protocol-24 link has no I/O, thread, clock or randomness of its own and"
            + " knows no other context; the link around it does that";
    ArchRule dependencies =
        classes()
            .that()
            .resideInAPackage(PROTOCOL_24)
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage(
                        PROTOCOL_24,
                        "im.redpanda.crypto",
                        "im.redpanda.crypto.identity",
                        "im.redpanda.crypto.policy",
                        "im.redpanda.crypto.proto",
                        "im.redpanda.crypto.suite")
                    .or(classesNamed("PROTOCOL_24_CLASSES", PROTOCOL_24_CLASSES)))
            .because(why);
    ArchRule members =
        noClasses()
            .that()
            .resideInAPackage(PROTOCOL_24)
            .should()
            .accessTargetWhere(IMPURE_JDK_MEMBERS)
            .because(why);
    return CompositeArchRule.of(dependencies).and(members);
  }

  @Test
  void theProtocol24PackageIsPureProtocol() {
    protocol24IsPureProtocol().check(productionClasses());
  }

  @Test
  void protocol24ClassListIsExact() {
    SortedSet<String> used = new TreeSet<>();
    for (JavaClass javaClass : productionClasses()) {
      if (javaClass.getPackageName().equals(PROTOCOL_24)) {
        javaClass.getDirectDependenciesFromSelf().stream()
            .map(dependency -> dependency.getTargetClass().getBaseComponentType())
            .filter(target -> !target.isPrimitive())
            .filter(target -> !target.getName().startsWith("im.redpanda."))
            .forEach(target -> used.add(target.getName()));
      }
    }

    assertThat(used).containsExactlyInAnyOrderElementsOf(PROTOCOL_24_CLASSES);
  }

  @Test
  void protocol24Rule_rejectsSocketsThreadsClocksRandomnessAndContexts() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(Protocol24PurityFixture.class, WireRegistry.class);

    assertThatThrownBy(() -> protocol24IsPureProtocol().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("java.net.Socket")
        .hasMessageContaining("java.lang.Thread")
        .hasMessageContaining("java.lang.System.nanoTime")
        .hasMessageContaining("java.security.SecureRandom")
        .hasMessageContaining("java.lang.Math.random")
        .hasMessageContaining("java.util.stream.Stream.parallel")
        .hasMessageContaining("im.redpanda.core.Command");
  }

  /** The class that puts the two wire bytes of a negotiated suite into the key derivation. */
  private static final Set<String> SUITE_TAG_READERS = Set.of(PROTOCOL_24 + ".KeyScheduleV24");

  /**
   * The wire bytes of a {@code NegotiatedSuite} name its suite, so only {@link #SUITE_TAG_READERS}
   * read them; no other class can tell suites apart through it. This does not see a comparison with
   * literals of the plain suite numbers of a hello, or of lengths of a suite's algorithms, such as
   * a KEM public key's, once such a member is pinned.
   */
  static ArchRule onlyNamedClassesReadTheSuiteTag() {
    return noClasses()
        .that(not(classesNamed("SUITE_TAG_READERS", SUITE_TAG_READERS)))
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "NegotiatedSuite.tag()",
                access ->
                    access.getTarget() instanceof AccessTarget.CodeUnitAccessTarget
                        && access.getTargetOwner().isEquivalentTo(NegotiatedSuite.class)
                        && access.getName().equals("tag")))
        .because("protocol code hands a negotiated suite on and does not ask which one it is");
  }

  @Test
  void theSuiteTagIsReadByNamedClassesOnly() {
    onlyNamedClassesReadTheSuiteTag().check(productionClasses());
  }

  @Test
  void theListOfSuiteTagReadersIsExact() {
    SortedSet<String> readers = new TreeSet<>();
    for (JavaClass javaClass : productionClasses()) {
      javaClass.getAccessesFromSelf().stream()
          .filter(
              access ->
                  access.getTarget() instanceof AccessTarget.CodeUnitAccessTarget
                      && access.getTargetOwner().isEquivalentTo(NegotiatedSuite.class)
                      && access.getName().equals("tag"))
          .forEach(access -> readers.add(javaClass.getName()));
    }

    assertThat(readers).containsExactlyInAnyOrderElementsOf(SUITE_TAG_READERS);
  }

  @Test
  void suiteTagRule_rejectsAnyOtherClass() {
    JavaClasses offender = new ClassFileImporter().importClasses(SuiteTagFixture.class);

    assertThatThrownBy(() -> onlyNamedClassesReadTheSuiteTag().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteTagFixture");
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
        .as("listed are the packages production uses, not their sub-packages (J7r-2)")
        .hasMessageContaining("TransportHiddenCryptoFixture.sentrySha1")
        .hasMessageContaining("io.sentry.util.StringUtils.calculateStringHash")
        .hasMessageContaining("TransportHiddenCryptoFixture.log4jMd5")
        .hasMessageContaining("org.apache.logging.log4j.core.util.NameUtil.md5")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("a listed library, the JDK and the codebase itself are fine")
                    .doesNotContain("TransportHiddenCryptoFixture.allowedLibrary")
                    .doesNotContain("Peer."));
    assertThatThrownBy(() -> javaSecurityOutsideItsTwoHomesIsExceptionTypesOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportHiddenCryptoFixture.md5Uuid")
        .hasMessageContaining("java.util.UUID.nameUUIDFromBytes")
        .hasMessageContaining("TransportHiddenCryptoFixture.secureRandomByUuid")
        .hasMessageContaining("java.util.UUID.randomUUID");
  }

  /**
   * Review round 1 pass 2 (J7r-1): the JDK areas that call code by name fail the contexts' JDK
   * allow-list as well as the reflection rule — two independent locks on the same door.
   */
  @Test
  void libraryWhitelist_rejectsJdkAreasProductionDoesNotUse() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportCodeByNameFixture.class, Peer.class);

    assertThatThrownBy(() -> contextsUseTheLibrariesTheyUseToday().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportCodeByNameFixture.beansCipher")
        .hasMessageContaining("java.beans.Expression")
        .hasMessageContaining("TransportCodeByNameFixture.beansAead")
        .hasMessageContaining("java.beans.EventHandler")
        .hasMessageContaining("javax.script.ScriptEngineManager")
        .hasMessageContaining("java.lang.instrument.Instrumentation")
        .hasMessageContaining("javax.management.MBeanServer")
        .hasMessageContaining("java.rmi.Naming")
        .hasMessageContaining("javax.naming.InitialContext")
        .hasMessageContaining("jdk.net.ExtendedSocketOptions")
        .hasMessageContaining("com.sun.management.OperatingSystemMXBean")
        .hasMessageContaining("TransportCodeByNameFixture.prefs")
        .hasMessageContaining("java.util.prefs.Preferences")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("com.sun.net.httpserver is listed, and Peer uses what production uses")
                    .doesNotContain("allowedHttpServer")
                    .doesNotContain("Peer."));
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
                PeerInHandshake.class,
                WireRegistry.class);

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
        .as("java.lang.reflect.Type is closed like the rest of the package (round 1 pass 2)")
        .hasMessageContaining("TransportHiddenCryptoFixture.typeToken")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("compiler-generated invokedynamic is no reflection, WireRegistry is home")
                    .doesNotContain("allowedInvokedynamic")
                    .doesNotContain("Pair")
                    .doesNotContain("PeerInHandshake")
                    .doesNotContain("<im.redpanda.core.WireRegistry."));
    assertThatThrownBy(() -> portsAreImplementedInTheAdapterPackageOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining(TransportHiddenCryptoFixture.class.getName() + "$OwnAead")
        .hasMessageContaining(TransportHiddenCryptoFixture.class.getName() + "$OwnKdf");
  }

  /**
   * Review round 1 pass 2 (J7r-1): {@code java.beans} reached {@code javax.crypto.Cipher} by name
   * and built an {@code Aead} without a class file, and none of it named {@code java.lang.reflect}.
   * The whole family is closed, and so are the reflective members of {@code Class}; the updater's
   * {@code com.sun.net.httpserver} stays open.
   */
  @Test
  void reflectionRule_rejectsEveryJdkAreaThatCallsCodeByName() {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(TransportCodeByNameFixture.class, WireRegistry.class, Peer.class);

    assertThatThrownBy(() -> reflectionIsConfinedToTheWireRegistry().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportCodeByNameFixture.beansCipher")
        .hasMessageContaining("java.beans.Expression")
        .hasMessageContaining("java.beans.Statement")
        .hasMessageContaining("TransportCodeByNameFixture.beansAead")
        .hasMessageContaining("java.beans.EventHandler")
        .hasMessageContaining("TransportCodeByNameFixture.script")
        .hasMessageContaining("TransportCodeByNameFixture.instrumentation")
        .hasMessageContaining("TransportCodeByNameFixture.jmx")
        .hasMessageContaining("TransportCodeByNameFixture.rmi")
        .hasMessageContaining("TransportCodeByNameFixture.jndi")
        .hasMessageContaining("TransportCodeByNameFixture.jdkInternal")
        .hasMessageContaining("TransportCodeByNameFixture.vendor")
        .hasMessageContaining("TransportCodeByNameFixture.methodByName")
        .hasMessageContaining("java.lang.Class.getMethod")
        .hasMessageContaining("TransportCodeByNameFixture.constructorByName")
        .hasMessageContaining("java.lang.Class.getDeclaredConstructor")
        .hasMessageContaining("TransportCodeByNameFixture.newInstance")
        .hasMessageContaining("java.lang.Class.newInstance")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the updater's HTTP server, the real home and a real context class")
                    .doesNotContain("allowedHttpServer")
                    .doesNotContain("<im.redpanda.core.WireRegistry.")
                    .doesNotContain("<im.redpanda.transport.Peer."));
  }

  /**
   * The reflection home itself gets what {@code WireRegistry} uses: {@code getDeclaredFields},
   * reading a {@code Field}, {@code Modifier}. Opening or writing a field and reaching for methods
   * are closed there too. The fixture stands in for the home.
   */
  @Test
  void reflectionRule_givesTheHomeWhatWireRegistryReadsAndNothingElse() {
    // Peer: a class outside the home, so that every part of the rule has a subject
    JavaClasses home =
        new ClassFileImporter().importClasses(ReflectionHomeFixture.class, Peer.class);

    assertThatThrownBy(
            () -> reflectionIsConfinedTo(classOrNestedIn(ReflectionHomeFixture.class)).check(home))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("ReflectionHomeFixture.openAndWrite")
        .hasMessageContaining("java.lang.reflect.Field.setAccessible")
        .hasMessageContaining("java.lang.reflect.Field.setByte")
        .hasMessageContaining("ReflectionHomeFixture.methods")
        .hasMessageContaining("java.lang.Class.getDeclaredMethods")
        .hasMessageContaining("java.lang.reflect.Method")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("ReflectionHomeFixture.allowedConstants"));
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
  void suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly_andTheListIsExact() {
    suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly().check(productionClasses());
    assertThat(suiteOrPortDeclarationsOutside(productionClasses()))
        .as(
            "open declarations outside the crypto core whose signature involves a suite or a port:"
                + " a new one is a new way to hand a suite on and goes on"
                + " SUITE_OR_PORT_DECLARATIONS_OUTSIDE on purpose; a missing one means the list is"
                + " stale")
        .containsExactlyElementsOf(SUITE_OR_PORT_DECLARATIONS_OUTSIDE);
  }

  /**
   * Review round 1 pass 2 (J7r-4): the three ways the review handed out {@code PeerInHandshake}'s
   * suite without the entry point returning it — a callback, a global holder of another class, a
   * setter — and their relatives. {@code linkSuiteAsObject()} passes: an {@code Object} is no suite
   * type (see the "cannot see" block).
   */
  @Test
  void suiteHandOverRule_rejectsACallbackAHolderAndASetter() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(SuiteHandOverFixture.class, Peer.class);

    assertThatThrownBy(
            () -> suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteHandOverFixture.withLinkSuite(java.util.function.Consumer)")
        .hasMessageContaining("Field <im.redpanda.transport.SuiteHandOverFixture.holder>")
        .hasMessageContaining("Field <im.redpanda.transport.SuiteHandOverFixture.aeadReference>")
        .hasMessageContaining("SuiteHandOverFixture.setHolder(im.redpanda.crypto.suite.LinkSuite)")
        .hasMessageContaining("SuiteHandOverFixture.<init>(im.redpanda.crypto.suite.OnionSuite)")
        .hasMessageContaining("SuiteHandOverFixture.signers()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("private members and lambdas are allowed; an Object cannot be seen")
                    .doesNotContain("ownSuite")
                    .doesNotContain("privateUse")
                    .doesNotContain("lambda$")
                    .doesNotContain("linkSuiteAsObject"));
    assertThat(suiteOrPortDeclarationsOutside(offender))
        .as("the key format of the list")
        .contains(
            "im.redpanda.transport.SuiteHandOverFixture.holder",
            "im.redpanda.transport.SuiteHandOverFixture.<init>(OnionSuite)",
            "im.redpanda.transport.SuiteHandOverFixture.withLinkSuite(Consumer)");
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
    DescribedPredicate<JavaClass> stateHelpers =
        classOrNestedIn(
            "im.redpanda.core.LocalSettings",
            "im.redpanda.core.StateFormat",
            "im.redpanda.core.NodeIdCodec",
            "im.redpanda.core.UpdateRecord");
    DescribedPredicate<JavaClass> opsLeaves =
        classOrNestedIn(
            "im.redpanda.ops.Settings", "im.redpanda.ops.SystemUpTimeData", "im.redpanda.ops.Log");
    ArchRule rule =
        noClasses()
            .that(stateHelpers)
            .should()
            .dependOnClassesThat(
                resideInAPackage("im.redpanda..")
                    .and(not(resideInAnyPackage("im.redpanda.identity..")))
                    .and(not(stateHelpers))
                    .and(not(opsLeaves)))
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

  // -----------------------------------------------------------------------------------------------
  // MS-CA phase 1, review round 1 pass 3 (review of e462fcb): adapter randomness, exact homes,
  // untyped entry-point members, hidden randomness, weak randomness in the contexts, native code,
  // exact lists.
  // -----------------------------------------------------------------------------------------------

  @Test
  void theJdkAndLibraryListsAreExact() {
    SortedSet<String> packages = packagesOfTheContexts(productionClasses());
    assertThat(
            packages.stream().filter(name -> name.startsWith("java.") || name.startsWith("javax.")))
        .as(
            "JDK packages the classes outside the crypto core use: a new one goes on"
                + " JDK_OF_THE_CONTEXTS on purpose, a missing one means the list is stale")
        .containsExactlyInAnyOrder(JDK_OF_THE_CONTEXTS);
    assertThat(
            packages.stream()
                .filter(name -> !name.startsWith("java.") && !name.startsWith("javax.")))
        .as("library packages, the same for LIBRARIES_OF_THE_CONTEXTS")
        .containsExactlyInAnyOrder(LIBRARIES_OF_THE_CONTEXTS);
    assertThat(sentryClassesOfTheContexts(productionClasses()))
        .as("classes of io.sentry, the same for SENTRY_CLASSES_OF_THE_CONTEXTS")
        .containsExactlyInAnyOrderElementsOf(SENTRY_CLASSES_OF_THE_CONTEXTS);
    CryptoDependencies crypto = cryptoDependencies(productionClasses());
    assertThat(crypto.pure())
        .as("JDK classes of the crypto packages: PURE_JDK_CLASSES is exact")
        .containsExactlyInAnyOrderElementsOf(PURE_JDK_CLASSES);
    assertThat(crypto.adapterLibrary())
        .as("library and java.security/javax.crypto classes of the adapters")
        .containsExactlyInAnyOrderElementsOf(ADAPTER_LIBRARY_CLASSES);
    assertThat(crypto.generatorIo())
        .as("what the registry generator needs beyond the pure JDK")
        .containsExactlyInAnyOrderElementsOf(REGISTRY_GENERATOR_IO_CLASSES);
    assertThat(crypto.generatedProto())
        .as("what protoc's output needs beyond the pure JDK")
        .containsExactlyInAnyOrderElementsOf(GENERATED_PROTO_JDK_CLASSES);
  }

  /** The functions behind the exactness checks see a new package or class, and miss a stale one. */
  @Test
  void exactnessChecks_seeWhatAFixtureAddsAndWhatProductionDropped() {
    JavaClasses context =
        new ClassFileImporter().importClasses(TransportCodeByNameFixture.class, Peer.class);
    assertThat(packagesOfTheContexts(context))
        .as("a new JDK area is reported, so the list comparison fails")
        .contains("java.beans", "java.util.prefs")
        .as("a listed package Peer does not use is missing, so a stale entry fails")
        .doesNotContain("org.mapdb", "java.util.logging");
    CryptoDependencies crypto =
        cryptoDependencies(
            cryptoClassesWith(AdapterWeakRandomFixture.class, CryptoRegistry$DollarFixture.class));
    assertThat(crypto.adapterLibrary())
        .as("FixedSecureRandom is a class of its own, not a package")
        .contains("org.bouncycastle.util.test.FixedSecureRandom")
        .doesNotContain("org.bouncycastle.crypto.signers.Ed25519Signer");
    assertThat(
            cryptoDependencies(cryptoClassesWith(AdapterRandomnessFixture.class)).adapterLibrary())
        .as("BouncyCastle's randomness (step 01, 01-1); an exception type is pure JDK")
        .contains(
            "org.bouncycastle.util.test.FixedSecureRandom",
            "org.bouncycastle.crypto.prng.ThreadedSeedGenerator")
        .doesNotContain("java.security.GeneralSecurityException");
    assertThat(crypto.pure())
        .as("the dollar fixture is no generator: its Files is counted against the pure JDK")
        .contains("java.nio.file.Files");
  }

  /**
   * Finding 3: four weak {@code SecureRandom}s and the provider list moved, in the adapter package.
   * The default instance passes, so does the real {@code BcProviderRegistration}.
   */
  @Test
  void adapterRules_rejectWeakSecureRandomsAndTheProviderListMoved() throws Exception {
    JavaClasses offender =
        cryptoClassesWith(
            AdapterWeakRandomFixture.class,
            Class.forName(AdapterWeakRandomFixture.class.getName() + "$1"),
            BcProviderRegistration.class);

    assertThatThrownBy(() -> theRandomnessHomesUseTheDefaultInstancesOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("AdapterWeakRandomFixture.sha1Prng")
        .hasMessageContaining("java.security.SecureRandom.getInstance(")
        .hasMessageContaining("java.security.SecureRandom.setSeed(")
        .hasMessageContaining("AdapterWeakRandomFixture.seeded")
        .hasMessageContaining("java.security.SecureRandom.<init>([B)")
        .hasMessageContaining("AdapterWeakRandomFixture$1")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("allowedDefault")
                    .doesNotContain("<im.redpanda.crypto.provider.bc.BcAlgorithmProvider"));
    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(offender))
        .isInstanceOf(AssertionError.class)
        .as("an exact class list: org.bouncycastle.util.test is not on it")
        .hasMessageContaining("AdapterWeakRandomFixture.fixed")
        .hasMessageContaining("org.bouncycastle.util.test.FixedSecureRandom")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("allowedDefault")
                    .doesNotContain("BcProviderRegistration"));
    assertThatThrownBy(() -> securityIsTouchedByTheProviderRegistrationOnly().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("AdapterWeakRandomFixture.providerFirst")
        .hasMessageContaining("java.security.Security.insertProviderAt(")
        .hasMessageContaining("java.security.Security.getProvider(")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<" + BcProviderRegistration.class.getName()));
  }

  /**
   * Finding 6: a top-level class with {@code $} in its name is no nested class of a home. Each
   * dollar fixture is rejected by the rule its namesake is exempt from; the real home passes.
   */
  @Test
  void homeExemptions_areExactClasses_notNamePatterns() {
    JavaClasses root =
        new ClassFileImporter()
            .importClasses(App$DollarFixture.class, App.class, BcProviderRegistration.class);
    assertThatThrownBy(() -> onlyTheCompositionRootKnowsTheAdapters().check(root))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("App$DollarFixture.register")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.App."));

    JavaClasses digest =
        new ClassFileImporter()
            .importClasses(Utils$DollarFixture.class, Utils.class, Sha256Hash.class);
    assertThatThrownBy(() -> identityCryptTakesDigestAndRandomOfJavaSecurityOnly().check(digest))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("Utils$DollarFixture.md5")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.identity.crypt.Utils."));

    JavaClasses reflection =
        new ClassFileImporter()
            .importClasses(WireRegistry$DollarFixture.class, WireRegistry.class, Peer.class);
    assertThatThrownBy(() -> reflectionIsConfinedToTheWireRegistry().check(reflection))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("WireRegistry$DollarFixture.fields")
        .hasMessageContaining("java.lang.Class.getDeclaredFields()")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.core.WireRegistry."));

    JavaClasses loader =
        new ClassFileImporter()
            .importClasses(Protocol23Suites$DollarFixture.class, Protocol23Suites.class);
    assertThatThrownBy(() -> onlyProtocol23SuitesUsesTheServiceLoader().check(loader))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("Protocol23Suites$DollarFixture.providers")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<im.redpanda.crypto.suite.Protocol23Suites."));

    JavaClasses generator = cryptoClassesWith(CryptoRegistry$DollarFixture.class);
    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(generator))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("CryptoRegistry$DollarFixture.write")
        .hasMessageContaining("java.nio.file.Files")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<im.redpanda.crypto.suite.CryptoRegistry."));

    assertThat(
            classOrNestedIn(App.class)
                .test(new ClassFileImporter().importClass(App$DollarFixture.class)))
        .as("the predicate itself")
        .isFalse();
  }

  @Test
  void theEntryPointsHandOutNothingUntyped_andThePinIsExact() {
    entryPointsHandOutNothingUntyped(PROTOCOL_23_ENTRY_POINTS, UNTYPED_ENTRY_POINT_DECLARATIONS)
        .check(productionClasses());
    assertThat(untypedEntryPointDeclarations(productionClasses(), PROTOCOL_23_ENTRY_POINTS))
        .as(
            "open members of the entry points with a type variable, a wildcard, a raw type or"
                + " Object in their signature: a new one goes on"
                + " UNTYPED_ENTRY_POINT_DECLARATIONS on purpose, a missing one means it is stale")
        .containsExactlyElementsOf(UNTYPED_ENTRY_POINT_DECLARATIONS);
  }

  /** Finding 2 and finding 9 on one fixture. */
  @Test
  void entryPointRules_rejectAnUntypedHandOut_andLeaveACapturedSuiteAlone() throws Exception {
    String fixture = EntryPointUntypedFixture.class.getName();
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(EntryPointUntypedFixture.class, Class.forName(fixture + "$1"));
    Set<String> pinned = Set.of(fixture + ".equals(Object)");

    assertThatThrownBy(
            () -> entryPointsHandOutNothingUntyped(List.of(fixture), pinned).check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("EntryPointUntypedFixture.anything()")
        .hasMessageContaining("EntryPointUntypedFixture.withRaw(java.util.function.Consumer)")
        .hasMessageContaining("EntryPointUntypedFixture.supplier()")
        .hasMessageContaining("EntryPointUntypedFixture.asObject()")
        .hasMessageContaining("EntryPointUntypedFixture.asList()")
        .hasMessageContaining("EntryPointUntypedFixture.published")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("private generics, typed members, the pin and javac's val$ field pass")
                    .doesNotContain("allowedPrivateGeneric")
                    .doesNotContain("allowedTagLength")
                    .doesNotContain("allowedCapture")
                    .doesNotContain("equals")
                    .doesNotContain("val$"));
    assertThat(untypedEntryPointDeclarations(offender, List.of(fixture)))
        .as("the key format, and the pin is part of the set")
        .contains(fixture + ".equals(Object)", fixture + ".withRaw(Consumer)");
    assertThat(offender.get(fixture + "$1").getFields())
        .as("javac still generates the captured field this test is about")
        .anyMatch(field -> field.getName().startsWith("val$"));
    entryPointsKeepTheirSuiteToThemselves(List.of(fixture)).check(offender);
    suitesAndPortsAreHandedOnThroughThePinnedDeclarationsOnly().check(offender);
    assertThat(suiteOrPortDeclarationsOutside(offender))
        .as("the anonymous class's constructor carries the captured suite, and is no hand-over")
        .isEmpty();
  }

  /** Finding 7 in the crypto packages: the clock, identity hashes, threads of a pool. */
  @Test
  void bannedMethodRule_rejectsTheClockIdentityHashesAndParallelWork() {
    JavaClasses offender = cryptoClassesWith(SuiteHiddenRandomFixture.class);

    assertThatThrownBy(() -> cryptoPackagesCallNoBannedJdkMethod().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("SuiteHiddenRandomFixture.clock")
        .hasMessageContaining("java.lang.System.nanoTime()")
        .hasMessageContaining("java.lang.System.identityHashCode(")
        .hasMessageContaining("SuiteHiddenRandomFixture.objectHash")
        .hasMessageContaining("java.lang.Object.hashCode()")
        .hasMessageContaining("SuiteHiddenRandomFixture.parallelStreams")
        .hasMessageContaining("java.util.List.parallelStream()")
        .hasMessageContaining("java.util.Arrays.parallelSort(")
        .hasMessageContaining("java.util.stream.Stream.parallel()")
        .hasMessageContaining("SuiteHiddenRandomFixture.pools")
        .hasMessageContaining("java.util.concurrent.ForkJoinPool.commonPool()")
        .hasMessageContaining("java.util.concurrent.CompletableFuture.supplyAsync(")
        .hasMessageContaining("java.util.concurrent.Executors.newSingleThreadExecutor()")
        .hasMessageContaining("java.util.concurrent.ExecutorService.shutdown()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("Set.of iteration order cannot be seen (documented)")
                    .doesNotContain("SuiteHiddenRandomFixture.setOrder"));
  }

  @Test
  void weakRandomnessStaysInThePinnedClasses_andThePinIsExact() {
    weakRandomnessStaysAwayFromTheCryptoCore(WEAK_RANDOMNESS_USERS).check(productionClasses());
    assertThat(weakRandomnessUsers(productionClasses()))
        .as(
            "classes that use java.util.Random, ThreadLocalRandom, a shuffle or Math.random: a"
                + " new one goes on WEAK_RANDOMNESS_USERS on purpose, a missing one is stale")
        .containsExactlyElementsOf(WEAK_RANDOMNESS_USERS);
  }

  /** Finding 8: a nonce and a key from weak randomness, unpinned and then pinned. */
  @Test
  void weakRandomnessRule_rejectsANonceOrAKeyFromWeakRandomness() throws Exception {
    JavaClasses offender =
        new ClassFileImporter()
            .importClasses(
                RoutingWeakNonceFixture.class,
                Class.forName("im.redpanda.ops.JobScheduler"),
                LinkSuite.class);

    assertThatThrownBy(
            () -> weakRandomnessStaysAwayFromTheCryptoCore(WEAK_RANDOMNESS_USERS).check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("RoutingWeakNonceFixture.seal")
        .hasMessageContaining("java.util.concurrent.ThreadLocalRandom")
        .hasMessageContaining("RoutingWeakNonceFixture.key")
        .hasMessageContaining("java.util.Random")
        .hasMessageContaining("java.util.Collections.shuffle(java.util.List)")
        .hasMessageContaining("java.lang.Math.random()")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.ops.JobScheduler"));
    List<String> pinned =
        List.of(RoutingWeakNonceFixture.class.getName(), "im.redpanda.ops.JobScheduler");
    assertThatThrownBy(() -> weakRandomnessStaysAwayFromTheCryptoCore(pinned).check(offender))
        .isInstanceOf(AssertionError.class)
        .as("pinned, it still must not touch the crypto core")
        .hasMessageContaining("RoutingWeakNonceFixture.seal")
        .hasMessageContaining("im.redpanda.crypto.Aead")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.ops.JobScheduler"));
    assertThat(weakRandomnessUsers(offender))
        .containsExactly("im.redpanda.ops.JobScheduler", RoutingWeakNonceFixture.class.getName());
  }

  @Test
  void systemPropertiesAreWrittenAtThePinnedSitesOnly() {
    systemPropertiesAreWrittenAt(SYSTEM_PROPERTY_WRITERS).check(productionClasses());
    assertThat(systemPropertyWriters(productionClasses()))
        .as(
            "sites outside the crypto core that call System.setProperty/clearProperty/"
                + "setProperties: a new one goes on SYSTEM_PROPERTY_WRITERS on purpose, a missing"
                + " one is stale")
        .containsExactlyElementsOf(SYSTEM_PROPERTY_WRITERS);
  }

  /** Step 08: the egd switch, a method reference to clearProperty and setProperties. */
  @Test
  void systemPropertyRule_rejectsAWriteOutsideThePinnedSites() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportSystemPropertyFixture.class, Peer.class);

    assertThatThrownBy(() -> systemPropertiesAreWrittenAt(Set.of()).check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportSystemPropertyFixture.weakEgd")
        .hasMessageContaining("java.lang.System.setProperty(")
        .hasMessageContaining("TransportSystemPropertyFixture.clearByReference")
        .hasMessageContaining("java.lang.System.clearProperty(")
        .hasMessageContaining("TransportSystemPropertyFixture.replaceAll")
        .hasMessageContaining("java.lang.System.setProperties(")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("reading a property is another rule's business")
                    .doesNotContain("TransportSystemPropertyFixture.allowedRead"));
    String fixture = TransportSystemPropertyFixture.class.getName();
    String pinned = fixture + ".weakEgd()";
    assertThatThrownBy(() -> systemPropertiesAreWrittenAt(Set.of(pinned)).check(offender))
        .isInstanceOf(AssertionError.class)
        .as("a pinned site passes, the others stay red, its overload too (review 08-2)")
        .hasMessageContaining("TransportSystemPropertyFixture.clearByReference")
        .hasMessageContaining("TransportSystemPropertyFixture.weakEgd(java.lang.String)")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain(pinned));
    assertThat(systemPropertyWriters(offender))
        .containsExactly(
            fixture + ".clearByReference()",
            fixture + ".replaceAll(java.util.Properties)",
            pinned,
            fixture + ".weakEgd(java.lang.String)");
    assertThatThrownBy(() -> SYSTEM_PROPERTY_WRITERS.add(pinned))
        .as("the pinned sites are fixed in the source")
        .isInstanceOf(UnsupportedOperationException.class);
  }

  /**
   * Step 08: randomness of io.sentry ({@code SentryUUID}, {@code SpanId}) as a key, and a class of
   * io.sentry beyond the list; the listed classes pass.
   */
  @Test
  void libraryWhitelist_rejectsTheRandomnessOfSentry() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportSentryRandomFixture.class, Peer.class);

    assertThatThrownBy(() -> contextsUseTheLibrariesTheyUseToday().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportSentryRandomFixture.keyFromSentryId")
        .hasMessageContaining("io.sentry.SentryUUID.generateSentryId()")
        .hasMessageContaining("TransportSentryRandomFixture.keyFromSpanId")
        .hasMessageContaining("io.sentry.SentryUUID.generateSpanId()")
        .hasMessageContaining("TransportSentryRandomFixture.keyFromSpanIdObject")
        .hasMessageContaining("io.sentry.SpanId.<init>()")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the classes production uses are fine")
                    .doesNotContain("TransportSentryRandomFixture.allowedSentry"));
    assertThat(sentryClassesOfTheContexts(offender))
        .as("a new class of io.sentry is reported, so the list comparison fails")
        .contains("io.sentry.SentryUUID", "io.sentry.SpanId", "io.sentry.Breadcrumb")
        .as("a listed class the fixture does not use is missing, so a stale entry fails")
        .doesNotContain("io.sentry.SentryOptions", "io.sentry.IScope");
    assertThat(packagesOfTheContexts(offender))
        .as("io.sentry is counted by class, not as a package")
        .doesNotContain("io.sentry");
  }

  @Test
  void sentryIsUsedThroughThePinnedMembersOnly_andTheListIsExact() {
    sentryIsUsedThroughThePinnedMembersOnly(SENTRY_MEMBERS_OF_THE_CONTEXTS)
        .check(productionClasses());
    assertThat(sentryMembersOfTheContexts(productionClasses()))
        .as(
            "members of io.sentry the classes outside the crypto core access: a new one goes on"
                + " SENTRY_MEMBERS_OF_THE_CONTEXTS on purpose, a missing one is stale")
        .containsExactlyElementsOf(SENTRY_MEMBERS_OF_THE_CONTEXTS);
  }

  /**
   * Review 08-1: a listed class of io.sentry hands out a random {@code SentryId} through its return
   * value ({@code getLastEventId}), and an overload production does not call ({@code
   * captureMessage(String, SentryLevel)}) is no pinned member; the pinned members pass — {@code
   * captureMessage(String)} too, whose returned {@code SentryId} the rule cannot see ("cannot see"
   * block).
   */
  @Test
  void sentryMemberRule_rejectsAMemberOffTheList() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportSentryIdFixture.class, Peer.class);

    assertThatThrownBy(
            () ->
                sentryIsUsedThroughThePinnedMembersOnly(SENTRY_MEMBERS_OF_THE_CONTEXTS)
                    .check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportSentryIdFixture.keyFromLastEventId")
        .hasMessageContaining("io.sentry.Sentry.getLastEventId()")
        .hasMessageContaining("TransportSentryIdFixture.keyFromScope")
        .hasMessageContaining("io.sentry.IScope.getLastEventId()")
        .hasMessageContaining("TransportSentryIdFixture.unusedCaptureOverload")
        .hasMessageContaining(
            "io.sentry.Sentry.captureMessage(java.lang.String, io.sentry.SentryLevel)")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .as("the pinned members are fine, a dropped capture* return value included")
                    .doesNotContain("TransportSentryIdFixture.allowed"));
    assertThat(sentryMembersOfTheContexts(offender))
        .as("the key format of the list, for a pinned and an unpinned member")
        .contains(
            "io.sentry.Sentry.addBreadcrumb(Breadcrumb)",
            "io.sentry.Sentry.getLastEventId()",
            "io.sentry.Sentry.captureMessage(String, SentryLevel)")
        .as("a pinned member the fixture does not use is missing, so a stale entry fails")
        .doesNotContain("io.sentry.Sentry.flush(long)");
  }

  @Test
  void productionHasNoNativeCode() {
    noNativeCode().check(productionClasses());
  }

  @Test
  void nativeRule_rejectsANativeMethodAndLoadingALibrary() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(TransportNativeFixture.class, Peer.class);

    assertThatThrownBy(() -> noNativeCode().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportNativeFixture.aesGcmSeal")
        .hasMessageContaining("java.lang.System.loadLibrary(")
        .hasMessageContaining("java.lang.Runtime.load(");
  }
}
