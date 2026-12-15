package im.redpanda.architecture;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.properties.HasName;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.CompositeArchRule;
import im.redpanda.CompositionRootCryptoFixture;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PortsDependencyFixture;
import im.redpanda.crypto.PortsJdkFixture;
import im.redpanda.crypto.provider.bc.AdapterContextFixture;
import im.redpanda.crypto.provider.bc.AdapterDependencyFixture;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.SuiteDependencyFixture;
import im.redpanda.crypto.suite.SuiteJdkFixture;
import im.redpanda.identity.IdentityAdapterFixture;
import im.redpanda.identity.IdentityContextFixture;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.OpsCycleFixture;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.RoutingCryptoFixture;
import im.redpanda.transport.Peer;
import im.redpanda.transport.TransportCryptoLibraryFixture;
import im.redpanda.transport.TransportNodeIdViewFixture;
import java.io.IOException;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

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
 * not part of the context map.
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

  private final JavaClasses productionClasses =
      new ClassFileImporter()
          .withImportOption(new ImportOption.DoNotIncludeTests())
          .importPackages("im.redpanda");

  @Test
  void everyProductionClassLivesInAContextPackage() {
    ArchRule rule =
        classes()
            .should()
            .resideInAnyPackage(CONTEXT_PACKAGES)
            .because(
                "T118 repackaged the node by bounded context; a class outside the map means the"
                    + " map or the class is wrong");

    rule.check(productionClasses);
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

    rule.check(productionClasses);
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
    identityDependsOnlyOnTheCryptoCore().check(productionClasses);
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
    opsUtilitiesDependOnlyOnCoreAndIdentity().check(productionClasses);
  }

  @Test
  void opsRule_rejectsAnOpsClassThatReachesIntoAContext() {
    JavaClasses offender = new ClassFileImporter().importClasses(OpsCycleFixture.class, Peer.class);

    assertThatThrownBy(() -> opsUtilitiesDependOnlyOnCoreAndIdentity().check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("OpsCycleFixture");
  }

  /**
   * The part of the JDK the pure crypto packages may use (MS-CA §8.1 "JDK", narrowed): the language
   * itself ({@code java.lang} without {@code reflect}/{@code invoke}/{@code ref}), collections and
   * {@code ServiceLoader} ({@code java.util..}), buffers ({@code java.nio..}), and from {@code
   * java.security} only the checked exception types the ports declare ({@code
   * GeneralSecurityException}, {@code InvalidKeyException}, ...). Everything that computes crypto
   * in the JDK — {@code MessageDigest}, {@code SecureRandom}, {@code Signature}, {@code
   * KeyAgreement}, {@code KeyPairGenerator}, {@code javax.crypto} — and reflection stay out: they
   * belong to an adapter.
   */
  private static final DescribedPredicate<JavaClass> PURE_JDK =
      resideInAnyPackage("java.lang", "java.util..", "java.nio..")
          .or(resideInAPackage("java.security").and(assignableTo(Throwable.class)))
          .as("the pure JDK (java.lang, java.util.., java.nio.., java.security exceptions)");

  /**
   * The two JDK types beyond {@link #PURE_JDK} that {@code crypto.suite} really needs: the registry
   * generator ({@code CryptoRegistry.main}) writes the two registry files, whose {@code
   * Files.writeString} throws {@code IOException}, and prints their paths to {@code System.out}.
   * Nothing else of {@code java.io}.
   */
  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR_IO =
      belongToAnyOf(IOException.class, PrintStream.class);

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
   * {@code java..}, and {@code javax.crypto..} is named for them alone.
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
    ArchRule suites =
        classes()
            .that()
            .resideInAPackage("im.redpanda.crypto.suite")
            .should()
            .onlyDependOnClassesThat(
                resideInAnyPackage("im.redpanda.crypto", "im.redpanda.crypto.suite")
                    .or(PURE_JDK)
                    .or(REGISTRY_GENERATOR_IO))
            .because(
                "the registry is pure composition over the ports (MS-CA §8.1): no adapter, no"
                    + " other context, no library; "
                    + libraries);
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
    return CompositeArchRule.of(ports).and(suites).and(adapters);
  }

  /**
   * A context that has been moved onto the crypto ports (MS-CA phase 1, PLAN §3) reaches
   * cryptography only through {@code im.redpanda.crypto} and {@code im.redpanda.crypto.suite}: no
   * BouncyCastle, no {@code javax.crypto}, no {@code SecureRandom}/{@code MessageDigest} of its own
   * (randomness comes from {@code identity.crypt.SecureRandoms}), no {@code CryptoUtils}, not the
   * deprecated BouncyCastle views of {@code NodeId} — and no adapter.
   *
   * <p>One call per migrated context; the last step of the phase replaces these calls by the global
   * rules of SPEC-crypto-agility §8.1.
   *
   * @param packageIdentifier ArchUnit package identifier of the context, e.g. {@code
   *     "im.redpanda.transport.."}
   */
  static ArchRule contextUsesCryptoOnlyThroughPorts(String packageIdentifier) {
    ArchRule noAdapters =
        noClasses()
            .that()
            .resideInAPackage(packageIdentifier)
            .should()
            .dependOnClassesThat()
            .resideInAPackage("im.redpanda.crypto.provider.bc..")
            .because(
                packageIdentifier
                    + " reaches the adapters through the crypto ports only"
                    + WHY_PORTS);
    return CompositeArchRule.of(usesNoCryptoLibraryOfItsOwn(packageIdentifier)).and(noAdapters);
  }

  private static final String WHY_PORTS =
      " (MS-CA §8.1: the libraries live in crypto.provider.bc, randomness and hashing in"
          + " identity.crypt, everything else goes through the ports and the suite)";

  /**
   * The part of {@link #contextUsesCryptoOnlyThroughPorts} that also holds for the composition
   * root: everything but the ban on the adapter package, which the root has to name once to install
   * the provider (see {@link #onlyTheCompositionRootKnowsTheAdapters()}). {@code CryptoUtils} and
   * the two {@code NodeId} accessors are named by string because the last step of the phase deletes
   * them.
   */
  static ArchRule usesNoCryptoLibraryOfItsOwn(String packageIdentifier) {
    ArchRule noLibraries =
        noClasses()
            .that()
            .resideInAPackage(packageIdentifier)
            .should()
            .dependOnClassesThat(
                resideInAnyPackage("org.bouncycastle..", "javax.crypto..")
                    .or(HasName.Predicates.name("java.security.SecureRandom"))
                    .or(HasName.Predicates.name("java.security.MessageDigest"))
                    .or(HasName.Predicates.name("im.redpanda.identity.crypt.CryptoUtils")))
            .because(
                packageIdentifier + " uses cryptography only through the crypto ports" + WHY_PORTS);
    ArchRule noLibraryViewsOfNodeId =
        noClasses()
            .that()
            .resideInAPackage(packageIdentifier)
            .should()
            .callMethod("im.redpanda.identity.NodeId", "getEncryptionPubKey")
            .orShould()
            .callMethod("im.redpanda.identity.NodeId", "getEncryptionKey")
            .because(
                packageIdentifier
                    + " uses the key handles of NodeId (encryptionPublicKey(),"
                    + " encryptionPrivateKey(), getEncryptionPublicKeyBytes()), not its deprecated"
                    + " BouncyCastle views"
                    + WHY_PORTS);
    return CompositeArchRule.of(noLibraries).and(noLibraryViewsOfNodeId);
  }

  /**
   * TD320: the adapter package is named in exactly one place outside itself, the composition root
   * ({@code im.redpanda.App} installs the BouncyCastle provider through {@code
   * BcProviderRegistration}). Everybody else gets port implementations through the {@code
   * AlgorithmProvider} SPI, so swapping or adding a provider touches the root and nothing else.
   */
  static ArchRule onlyTheCompositionRootKnowsTheAdapters() {
    return noClasses()
        .that()
        .resideOutsideOfPackages("im.redpanda", "im.redpanda.crypto.provider.bc..")
        .should()
        .dependOnClassesThat()
        .resideInAPackage("im.redpanda.crypto.provider.bc..")
        .because(
            "the adapters are wired in the composition root and nowhere else (MS-CA §8.1, TD320);"
                + " a context that names an adapter has bypassed the ports");
  }

  @Test
  void transportUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.transport..").check(productionClasses);
  }

  @Test
  void cryptoPortsRule_rejectsATransportClassThatUsesALibraryOrADeprecatedNodeIdView() {
    JavaClasses offenders =
        new ClassFileImporter()
            .importClasses(
                TransportCryptoLibraryFixture.class, TransportNodeIdViewFixture.class, Peer.class);

    assertThatThrownBy(
            () -> contextUsesCryptoOnlyThroughPorts("im.redpanda.transport..").check(offenders))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("TransportCryptoLibraryFixture.secureRandom")
        .hasMessageContaining("TransportCryptoLibraryFixture.messageDigest")
        .hasMessageContaining("TransportCryptoLibraryFixture.javaxCrypto")
        .hasMessageContaining("TransportCryptoLibraryFixture.bouncyCastle")
        .hasMessageContaining("TransportCryptoLibraryFixture.cryptoUtils")
        .hasMessageContaining("TransportCryptoLibraryFixture.adapter")
        .hasMessageContaining("TransportNodeIdViewFixture.publicView")
        .hasMessageContaining("TransportNodeIdViewFixture.privateView");
  }

  @Test
  void theCryptoPackagesFollowTheirDependencyTable() {
    cryptoPackagesFollowTheirDependencyTable().check(productionClasses);
  }

  /**
   * One real class per crypto package, so that no part of the rule is vacuous, plus the offender
   * and what it refers to.
   */
  private static JavaClasses cryptoClassesWith(Class<?>... offenderAndTargets) {
    List<Class<?>> classes =
        new ArrayList<>(List.of(AlgId.class, LinkSuite.class, BcAlgorithmProvider.class));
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
        .hasMessageContaining("java.lang.reflect.Method");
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
        .hasMessageContaining("java.lang.reflect.Method");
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
  void routingUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.routing..").check(productionClasses);
  }

  @Test
  void cryptoPortsRule_rejectsARoutingClassThatReachesPastThePorts() {
    JavaClasses offender =
        new ClassFileImporter().importClasses(RoutingCryptoFixture.class, NodeId.class);

    assertThatThrownBy(
            () -> contextUsesCryptoOnlyThroughPorts("im.redpanda.routing..").check(offender))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("java.security.SecureRandom")
        .hasMessageContaining("java.security.MessageDigest")
        .hasMessageContaining("javax.crypto.Cipher")
        .hasMessageContaining("org.bouncycastle.crypto.params.X25519PublicKeyParameters")
        .hasMessageContaining("im.redpanda.identity.crypt.CryptoUtils")
        .hasMessageContaining("im.redpanda.crypto.provider.bc.BcAlgorithmProvider")
        .hasMessageContaining("getEncryptionPubKey()")
        .hasMessageContaining("getEncryptionKey()");
  }

  @Test
  void mailboxUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.mailbox..").check(productionClasses);
  }

  @Test
  void dhtUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.dht..").check(productionClasses);
  }

  @Test
  void updaterUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.updater..").check(productionClasses);
  }

  @Test
  void opsUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.ops..").check(productionClasses);
  }

  @Test
  void coreUsesCryptoOnlyThroughPorts() {
    contextUsesCryptoOnlyThroughPorts("im.redpanda.core..").check(productionClasses);
  }

  /** The root package itself ({@code App}), not its sub-packages. */
  @Test
  void theCompositionRootUsesNoCryptoLibraryOfItsOwn() {
    usesNoCryptoLibraryOfItsOwn("im.redpanda").check(productionClasses);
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
    onlyTheCompositionRootKnowsTheAdapters().check(productionClasses);
  }

  /**
   * The root may name the adapter package (that is its job) but no library; any other package may
   * not name an adapter. {@code CompositionRootCryptoFixture} does both things in the root package,
   * {@code RoutingCryptoFixture} names an adapter from a context.
   */
  @Test
  void adapterRules_letTheRootRegisterTheProviderAndNothingElse() {
    // Peer: a class outside the root that names no adapter, so the adapter rule has a subject
    JavaClasses root =
        new ClassFileImporter()
            .importClasses(
                CompositionRootCryptoFixture.class, BcProviderRegistration.class, Peer.class);
    JavaClasses context =
        new ClassFileImporter()
            .importClasses(RoutingCryptoFixture.class, BcAlgorithmProvider.class, NodeId.class);

    onlyTheCompositionRootKnowsTheAdapters().check(root);
    assertThatThrownBy(() -> usesNoCryptoLibraryOfItsOwn("im.redpanda").check(root))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("CompositionRootCryptoFixture.ownRandom")
        .hasMessageContaining("java.security.SecureRandom")
        .satisfies(
            e ->
                assertThat(e.getMessage()).doesNotContain("CompositionRootCryptoFixture.register"));
    assertThatThrownBy(() -> contextUsesCryptoOnlyThroughPorts("im.redpanda").check(root))
        .as("the context rule would not let the root register the provider")
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("CompositionRootCryptoFixture.register");
    assertThatThrownBy(() -> onlyTheCompositionRootKnowsTheAdapters().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("RoutingCryptoFixture.adapter")
        .hasMessageContaining("im.redpanda.crypto.provider.bc.BcAlgorithmProvider");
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

    rule.check(productionClasses);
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

    rule.check(productionClasses);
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

    rule.check(productionClasses);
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

    rule.check(productionClasses);
  }
}
