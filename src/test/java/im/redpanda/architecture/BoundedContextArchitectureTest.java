package im.redpanda.architecture;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.properties.HasName;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.CompositeArchRule;
import im.redpanda.CompositionRootCryptoFixture;
import im.redpanda.core.LocalSettings;
import im.redpanda.core.NodeIdCodec;
import im.redpanda.core.StateFormat;
import im.redpanda.core.WireRegistry;
import im.redpanda.core.WireRegistry$Bypass;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.PortsDependencyFixture;
import im.redpanda.crypto.PortsEnvironmentFixture;
import im.redpanda.crypto.PortsJdkFixture;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.provider.bc.AdapterContextFixture;
import im.redpanda.crypto.provider.bc.AdapterDependencyFixture;
import im.redpanda.crypto.provider.bc.AdapterJdkFixture;
import im.redpanda.crypto.provider.bc.AdapterRandomnessFixture;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.crypto.suite.CryptoRegistry;
import im.redpanda.crypto.suite.CryptoRegistry$Leak;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.Protocol23Suites$Loader;
import im.redpanda.crypto.suite.SuiteDependencyFixture;
import im.redpanda.crypto.suite.SuiteEnvironmentFixture;
import im.redpanda.crypto.suite.SuiteJdkFixture;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.IdentityAdapterFixture;
import im.redpanda.identity.IdentityContextFixture;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.Log;
import im.redpanda.ops.OpsCycleFixture;
import im.redpanda.ops.Settings;
import im.redpanda.ops.SystemUpTimeData;
import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.routing.RoutingCryptoFixture;
import im.redpanda.transport.Peer;
import im.redpanda.transport.TransportBypassFixture;
import im.redpanda.transport.TransportCryptoLibraryFixture;
import im.redpanda.transport.TransportNodeIdViewFixture;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.security.Security;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.BaseStream;
import java.util.stream.Collectors;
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
   * The JDK classes the crypto packages may use (MS-CA §8.1 "JDK", narrowed), as an explicit list:
   * exactly what production in {@code crypto}, {@code crypto.suite} and {@code crypto.provider.bc}
   * uses today, none of which can make randomness, reach the environment (files, sockets, logging,
   * preferences, system properties) or reflect. A package wildcard ({@code java.util..}, {@code
   * java.nio..}) would let in {@code java.util.Random}, {@code ThreadLocalRandom}, {@code
   * SplittableRandom}, {@code java.util.random}, {@code UUID.randomUUID}, {@code
   * java.util.logging}, {@code java.util.prefs}, {@code java.nio.file} and sockets. A new class
   * goes on this list on purpose, after a look at its methods; where an allowed class carries a
   * dangerous method, {@link #BANNED_JDK_METHODS} names it ({@code Throwable.printStackTrace}
   * writes to stderr).
   *
   * <p>Known gap, not checkable: {@code Object.hashCode()} and {@code String.valueOf(Object)} of an
   * object without its own {@code hashCode}/{@code toString} expose the identity hash, which is
   * neither a dependency nor a distinct method to ArchUnit (it is the same {@code hashCode()} that
   * every value type overrides). It is no randomness for key material; review catches it.
   */
  private static final Set<String> PURE_JDK_CLASSES =
      Set.of(
          "java.lang.Class",
          "java.lang.Enum",
          "java.lang.IllegalArgumentException",
          "java.lang.IllegalStateException",
          "java.lang.Integer",
          "java.lang.LinkageError",
          "java.lang.MatchException",
          "java.lang.Object",
          "java.lang.Record",
          "java.lang.RuntimeException",
          "java.lang.String",
          "java.lang.StringBuilder",
          "java.lang.Throwable",
          "java.nio.ByteBuffer",
          "java.nio.charset.StandardCharsets",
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
          "java.util.ServiceConfigurationError",
          "java.util.ServiceLoader",
          "java.util.Set",
          "java.util.SortedMap",
          "java.util.StringJoiner",
          "java.util.TreeMap",
          "java.util.function.Function",
          "java.util.stream.IntStream",
          "java.util.stream.Stream");

  /**
   * {@link #PURE_JDK_CLASSES} plus the checked exception types of {@code java.security} the ports
   * declare ({@code GeneralSecurityException}, {@code InvalidKeyException}, ...). Everything that
   * computes crypto or makes randomness in the JDK — {@code MessageDigest}, {@code SecureRandom},
   * {@code Signature}, {@code KeyAgreement}, {@code KeyPairGenerator}, {@code javax.crypto} — stays
   * out: it belongs to an adapter.
   */
  private static final DescribedPredicate<JavaClass> PURE_JDK =
      DescribedPredicate.<JavaClass>describe(
              "a whitelisted pure JDK class, a primitive, or an array of either",
              javaClass -> {
                JavaClass base = javaClass.getBaseComponentType();
                return base.isPrimitive() || PURE_JDK_CLASSES.contains(base.getName());
              })
          .or(resideInAPackage("java.security").and(assignableTo(Throwable.class)))
          .as("the pure JDK (the whitelisted JDK classes, java.security exceptions)");

  /**
   * Methods the crypto packages must not call, per owner: what a class whitelist cannot express
   * because the class is (or is likely to become) allowed for its harmless members, plus the usual
   * suspects of randomness, environment and reflection, so that the ban holds even if their class
   * is whitelisted one day. {@code "getDeclared*"} on {@code Class} is matched as a prefix. {@code
   * printStackTrace} is banned on every {@code Throwable} (the owner of the call is the static type
   * of the exception, not {@code Throwable}).
   */
  private static final Map<String, Set<String>> BANNED_JDK_METHODS =
      Map.ofEntries(
          Map.entry(
              "java.lang.System",
              Set.of(
                  "setProperty",
                  "getProperty",
                  "getProperties",
                  "setProperties",
                  "clearProperty",
                  "getenv",
                  "exit",
                  "load",
                  "loadLibrary",
                  "setIn",
                  "setOut",
                  "setErr",
                  "console",
                  "inheritedChannel",
                  "setSecurityManager")),
          Map.entry("java.lang.Integer", Set.of("getInteger")),
          Map.entry("java.lang.Long", Set.of("getLong")),
          Map.entry("java.lang.Boolean", Set.of("getBoolean")),
          Map.entry("java.lang.Math", Set.of("random")),
          Map.entry("java.lang.StrictMath", Set.of("random")),
          Map.entry(
              "java.lang.Thread",
              Set.of("<init>", "start", "startVirtualThread", "ofPlatform", "ofVirtual")),
          Map.entry(
              "java.lang.Class",
              Set.of(
                  "forName",
                  "newInstance",
                  "getDeclared*",
                  "getMethod",
                  "getMethods",
                  "getField",
                  "getFields",
                  "getConstructor",
                  "getConstructors",
                  "getRecordComponents",
                  "getResource",
                  "getResourceAsStream")),
          Map.entry("java.util.Collections", Set.of("shuffle")),
          Map.entry("java.util.UUID", Set.of("randomUUID")));

  /**
   * Threads that no {@code new Thread} shows (review round 1 pass 2, 02-4): a parallel stream
   * ({@code parallel()} on any stream, {@code parallelStream()} on any collection) runs its lambdas
   * on the common {@code ForkJoinPool}; in the static initializer of {@code Protocol23Suites} (or a
   * provider it builds) the workers block on the class-initialisation lock the caller holds, and
   * the node hangs (J2-7). {@code ForkJoinPool}, {@code Executors}, {@code ExecutorService} and the
   * {@code ...Async} methods of {@code CompletableFuture} are not on {@link #PURE_JDK_CLASSES}
   * either; they are named here so that the ban holds if their class is listed one day.
   */
  private static final DescribedPredicate<JavaAccess<?>> A_THREAD_POOL =
      DescribedPredicate.describe(
          "parallel()/parallelStream(), ForkJoinPool, Executors, ExecutorService,"
              + " CompletableFuture.*Async",
          access -> {
            JavaClass owner = access.getTargetOwner();
            String name = access.getName();
            return (owner.isAssignableTo(BaseStream.class) && name.equals("parallel"))
                || (owner.isAssignableTo(Collection.class) && name.equals("parallelStream"))
                || owner.isAssignableTo(ForkJoinPool.class)
                || owner.isEquivalentTo(Executors.class)
                || owner.isAssignableTo(ExecutorService.class)
                || (owner.isAssignableTo(CompletableFuture.class) && name.endsWith("Async"));
          });

  private static final DescribedPredicate<JavaAccess<?>> A_BANNED_JDK_METHOD =
      DescribedPredicate.describe(
          "a banned JDK method (BANNED_JDK_METHODS, ClassLoader.loadClass/findClass/defineClass,"
              + " Throwable.printStackTrace, parallel streams and thread pools)",
          access -> {
            Set<String> banned =
                BANNED_JDK_METHODS.getOrDefault(access.getTargetOwner().getName(), Set.of());
            String name = access.getName();
            return banned.contains(name)
                || (banned.contains("getDeclared*") && name.startsWith("getDeclared"))
                || (access.getTargetOwner().isAssignableTo(ClassLoader.class)
                    && Set.of("loadClass", "findClass", "findSystemClass", "defineClass")
                        .contains(name))
                || (access.getTargetOwner().isAssignableTo(Throwable.class)
                    && name.equals("printStackTrace"))
                || A_THREAD_POOL.test(access);
          });

  /**
   * The method half of the crypto dependency table: the crypto packages (adapters included) call
   * none of {@link #BANNED_JDK_METHODS}. Calls and method references are both covered.
   */
  static ArchRule cryptoPackagesCallNoBannedJdkMethod() {
    return noClasses()
        .that()
        .resideInAPackage("im.redpanda.crypto..")
        .should()
        .accessTargetWhere(A_BANNED_JDK_METHOD)
        .because(
            "crypto code makes no randomness of its own (only java.security.SecureRandom in the"
                + " adapters), reads no system property or environment, starts no thread (nor"
                + " a parallel stream or a pool: J2-7), reflects on nothing and prints no stack trace (MS-CA §8.1)");
  }

  /**
   * What the registry generator {@code CryptoRegistry} (its {@code main}) needs beyond {@link
   * #PURE_JDK}: it writes the two registry files with {@code Files} and {@code Path}, whose {@code
   * Files.writeString} throws {@code IOException}, and prints their paths to {@code System.out}
   * ({@code System}, {@code PrintStream}). For that one class only: the rest of {@code
   * crypto.suite} touches no file. The method bans hold for the generator as well ({@code
   * System.getProperty} and friends).
   */
  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR_IO =
      belongToAnyOf(IOException.class, PrintStream.class, System.class, Files.class, Path.class)
          .as(
              "the registry generator's file output (IOException, PrintStream, System, Files, Path)");

  /**
   * The registry generator with its real nested classes. A class predicate, not a name pattern:
   * {@code CryptoRegistry(\$.*)?} also matches a separate top-level class {@code
   * CryptoRegistry$Leak}, which is legal Java (review round 1 pass 2, 02-1).
   */
  private static final DescribedPredicate<JavaClass> REGISTRY_GENERATOR =
      belongToAnyOf(CryptoRegistry.class);

  /**
   * The dependency table of the crypto packages (SPEC-crypto-agility §8.1), as far as the packages
   * exist: the ports know only the pure JDK ({@link #PURE_JDK}), the registry only the ports and
   * the pure JDK (its generator also {@link #REGISTRY_GENERATOR_IO}), the adapters only the ports,
   * the classes of BouncyCastle and the JCA they use today ({@link #ADAPTER_LIBRARY_CLASSES}) and
   * the pure JDK — so the only randomness of the adapters is {@code java.security.SecureRandom}.
   * {@code crypto.suite} in particular must not see an adapter: port implementations reach it
   * through the {@code AlgorithmProvider} SPI.
   *
   * <p>Written as whitelists: whatever is not listed is forbidden, so a new library on the class
   * path (a JSON library in the registry generator, a logging facade in a port) fails the rule
   * without anybody having to think of it first. {@code javax.crypto} and BouncyCastle are named
   * for the adapters only, class by class: the package wildcards let in BouncyCastle's {@code
   * FixedSecureRandom}, {@code ThreadedSeedGenerator} (starts threads inside BouncyCastle), {@code
   * CryptoServicesRegistrar.setSecureRandom} (the process-wide default randomness) and {@code
   * Properties} (system properties past {@code System.getProperty}). {@link
   * #cryptoPackagesCallNoBannedJdkMethod()} adds the method bans, {@link
   * #adaptersTakeTheDefaultRandomnessAndProviderSetupOnly()} those of the listed JCA classes.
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
                resideInAnyPackage("im.redpanda.crypto", ADAPTERS)
                    .or(AN_ADAPTER_LIBRARY_CLASS)
                    .or(PURE_JDK))
            .because(
                "an adapter implements ports and wraps a library (MS-CA §8.1); it knows neither"
                    + " the registry nor any context, takes of BouncyCastle and the JCA only the"
                    + " classes it uses today (a new one goes on ADAPTER_LIBRARY_CLASSES on"
                    + " purpose), and its only randomness is java.security.SecureRandom");
    return CompositeArchRule.of(ports).and(suites).and(generator).and(adapters);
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

  /** The adapter package. */
  private static final String ADAPTERS = "im.redpanda.crypto.provider.bc";

  /**
   * The packages whose classes the adapters may use by name only ({@link
   * #ADAPTER_LIBRARY_CLASSES}).
   */
  private static final String[] ADAPTER_LIBRARY_PACKAGES = {
    "java.security..", "javax.crypto..", "org.bouncycastle.."
  };

  /**
   * The classes of BouncyCastle, {@code java.security} and {@code javax.crypto} that production in
   * {@code crypto.provider.bc} uses today, each by name, beyond {@link #PURE_JDK} (which admits the
   * exception types of {@code java.security} already). The list is exact both ways ({@code
   * theAdapterLibraryListIsExact}): a class the adapters stop using goes off the list, a new one
   * goes on it on purpose, after a look at its members.
   */
  static final Set<String> ADAPTER_LIBRARY_CLASSES =
      Set.of(
          "java.security.SecureRandom", // BcSecureRandom; drawn from in BcX25519, BcEd25519
          "java.security.Security", // BcProviderRegistration only, addProvider/getProvider
          "javax.crypto.AEADBadTagException", // BcAes256Gcm
          "javax.crypto.Cipher",
          "javax.crypto.spec.GCMParameterSpec",
          "javax.crypto.spec.SecretKeySpec",
          "org.bouncycastle.crypto.agreement.X25519Agreement", // BcX25519
          "org.bouncycastle.crypto.params.X25519PrivateKeyParameters",
          "org.bouncycastle.crypto.params.X25519PublicKeyParameters",
          "org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters", // BcEd25519
          "org.bouncycastle.crypto.params.Ed25519PublicKeyParameters",
          "org.bouncycastle.crypto.signers.Ed25519Signer",
          "org.bouncycastle.crypto.digests.SHA256Digest", // BcHkdfSha256
          "org.bouncycastle.crypto.generators.HKDFBytesGenerator",
          "org.bouncycastle.crypto.params.HKDFParameters",
          "org.bouncycastle.jce.provider.BouncyCastleProvider"); // BcProviderRegistration

  private static final DescribedPredicate<JavaClass> AN_ADAPTER_LIBRARY_CLASS =
      DescribedPredicate.describe(
          "a class on ADAPTER_LIBRARY_CLASSES, or an array of one",
          javaClass ->
              ADAPTER_LIBRARY_CLASSES.contains(javaClass.getBaseComponentType().getName()));

  /**
   * What {@code classes} in the adapter package use of {@link #ADAPTER_LIBRARY_PACKAGES} beyond
   * {@link #PURE_JDK}, by class name: the actual side of {@link #ADAPTER_LIBRARY_CLASSES}.
   */
  static Set<String> adapterLibraryClassesUsed(JavaClasses classes) {
    DescribedPredicate<JavaClass> library = resideInAnyPackage(ADAPTER_LIBRARY_PACKAGES);
    return classes.stream()
        .filter(resideInAPackage(ADAPTERS)::test)
        .flatMap(javaClass -> javaClass.getDirectDependenciesFromSelf().stream())
        .map(dependency -> dependency.getTargetClass().getBaseComponentType())
        .filter(target -> library.test(target) && !PURE_JDK.test(target))
        .map(JavaClass::getName)
        .collect(Collectors.toCollection(TreeSet::new));
  }

  /** The one class that makes the adapters' {@code SecureRandom}. */
  private static final String RANDOMNESS_HOME = "im.redpanda.crypto.provider.bc.BcSecureRandom";

  /** The one class that touches the JCA provider list. */
  private static final String PROVIDER_HOME =
      "im.redpanda.crypto.provider.bc.BcProviderRegistration";

  private static DescribedPredicate<JavaClass> named(String name) {
    return DescribedPredicate.describe(name, javaClass -> javaClass.getName().equals(name));
  }

  /**
   * Every way to a {@code SecureRandom} other than the JDK's default instance: the static {@code
   * getInstance*} (a seeded {@code SHA1PRNG} is fully deterministic), a constructor with arguments
   * (the seeding one, {@code SecureRandom(byte[])}) and seeding afterwards ({@code setSeed}, {@code
   * reseed}) — on {@code SecureRandom} or any subtype.
   */
  private static final DescribedPredicate<JavaAccess<?>> NOT_THE_DEFAULT_RANDOMNESS =
      DescribedPredicate.describe(
          "SecureRandom.getInstance*(..), new SecureRandom(seed), setSeed or reseed",
          access -> {
            String name = access.getName();
            return access.getTargetOwner().isAssignableTo(SecureRandom.class)
                && (name.startsWith("getInstance")
                    || name.equals("setSeed")
                    || name.equals("reseed")
                    || (name.equals(JavaConstructor.CONSTRUCTOR_NAME)
                        && access.getTarget() instanceof CodeUnitAccessTarget target
                        && !target.getRawParameterTypes().isEmpty()));
          });

  private static final DescribedPredicate<JavaAccess<?>> NEW_SECURE_RANDOM =
      DescribedPredicate.describe(
          "new SecureRandom(..)",
          access ->
              access.getName().equals(JavaConstructor.CONSTRUCTOR_NAME)
                  && access.getTargetOwner().isEquivalentTo(SecureRandom.class));

  private static final DescribedPredicate<JavaAccess<?>> SECURITY_BEYOND_ADD_AND_GET_PROVIDER =
      DescribedPredicate.describe(
          "a member of java.security.Security other than addProvider/getProvider",
          access ->
              access.getTargetOwner().isEquivalentTo(Security.class)
                  && !Set.of("addProvider", "getProvider").contains(access.getName()));

  /**
   * The member half of the adapters' JCA classes (review round 1 pass 2, 01-1): randomness is the
   * JDK's default {@code new SecureRandom()}, made in {@code BcSecureRandom} only, never seeded,
   * never subclassed (an anonymous {@code new SecureRandom() {..}} calls the allowed constructor
   * but can hand out zeros), and no adapter class is a {@code MessageDigest}. {@code
   * java.security.Security} is the process-wide JCA setup: {@code BcProviderRegistration} alone may
   * use it, and only to look up and add the BouncyCastle provider — no {@code setProperty} ({@code
   * securerandom.source}), no {@code removeProvider}/{@code insertProviderAt}.
   */
  static ArchRule adaptersTakeTheDefaultRandomnessAndProviderSetupOnly() {
    String why =
        "the adapters' only randomness is the JDK's default SecureRandom of BcSecureRandom,"
            + " unseeded and not subclassed, and the process-wide JCA setup is touched by"
            + " BcProviderRegistration's addProvider/getProvider only (MS-CA §8.1, PLAN §2.8)";
    ArchRule randomness =
        noClasses()
            .that()
            .resideInAPackage(ADAPTERS)
            .should()
            .beAssignableTo(SecureRandom.class)
            .orShould()
            .beAssignableTo(MessageDigest.class)
            .orShould()
            .accessTargetWhere(NOT_THE_DEFAULT_RANDOMNESS)
            .orShould()
            .accessTargetWhere(SECURITY_BEYOND_ADD_AND_GET_PROVIDER)
            .because(why);
    ArchRule oneSource =
        noClasses()
            .that()
            .resideInAPackage(ADAPTERS)
            .and(not(named(RANDOMNESS_HOME)))
            .should()
            .accessTargetWhere(NEW_SECURE_RANDOM)
            .because(why);
    ArchRule oneProviderHome =
        noClasses()
            .that()
            .resideInAPackage(ADAPTERS)
            .and(not(named(PROVIDER_HOME)))
            .should()
            .dependOnClassesThat(equivalentTo(Security.class))
            .because(why);
    return CompositeArchRule.of(randomness).and(oneSource).and(oneProviderHome);
  }

  @Test
  void theAdaptersTakeTheDefaultRandomnessAndProviderSetupOnly() {
    adaptersTakeTheDefaultRandomnessAndProviderSetupOnly().check(productionClasses);
  }

  @Test
  void theAdapterLibraryListIsExact() {
    assertThat(adapterLibraryClassesUsed(productionClasses))
        .as(
            "classes of BouncyCastle/java.security/javax.crypto the adapters use today: a new one"
                + " goes on ADAPTER_LIBRARY_CLASSES on purpose; one on the list that production no"
                + " longer uses makes the list stale")
        .containsExactlyInAnyOrderElementsOf(ADAPTER_LIBRARY_CLASSES);
  }

  @Test
  void adapterLibraryList_noticesAClassNotOnIt() {
    assertThat(adapterLibraryClassesUsed(cryptoClassesWith(AdapterRandomnessFixture.class)))
        .contains(
            "org.bouncycastle.util.test.FixedSecureRandom",
            "org.bouncycastle.crypto.prng.ThreadedSeedGenerator")
        .doesNotContain("java.security.GeneralSecurityException");
  }

  /**
   * Review round 1 pass 2, 01-1: BouncyCastle's own randomness and environment are not on the list;
   * the listed classes stay unreported.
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

  @Test
  void randomnessRule_rejectsSeedingOtherInstancesSubclassesAndTheJcaSetup() {
    JavaClasses offender =
        cryptoClassesWith(
            AdapterRandomnessFixture.class,
            AdapterRandomnessFixture.zeros().getClass(),
            AdapterRandomnessFixture.Zero.class,
            AdapterRandomnessFixture.NoDigest.class);

    assertThatThrownBy(() -> adaptersTakeTheDefaultRandomnessAndProviderSetupOnly().check(offender))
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

  /**
   * One real class per crypto package, so that no part of the rule is vacuous, plus the offender
   * and what it refers to.
   */
  private static JavaClasses cryptoClassesWith(Class<?>... offenderAndTargets) {
    List<Class<?>> classes =
        new ArrayList<>(
            List.of(AlgId.class, LinkSuite.class, CryptoRegistry.class, BcAlgorithmProvider.class));
    classes.addAll(List.of(offenderAndTargets));
    return new ClassFileImporter().importClasses(classes);
  }

  @Test
  void theCryptoPackagesCallNoBannedJdkMethod() {
    cryptoPackagesCallNoBannedJdkMethod().check(productionClasses);
  }

  @Test
  void cryptoRule_theRealClassesAlonePassTheSelfTestSetup() {
    cryptoPackagesFollowTheirDependencyTable().check(cryptoClassesWith());
    cryptoPackagesCallNoBannedJdkMethod().check(cryptoClassesWith());
    adaptersTakeTheDefaultRandomnessAndProviderSetupOnly().check(cryptoClassesWith());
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
      belongToAnyOf(Protocol23Suites.class);

  /**
   * The one {@code ServiceLoader} of the node is the one that finds the {@code AlgorithmProvider}
   * (review 02-1). Any other one is a second discovery path for providers, adapters or whatever
   * else a jar registers.
   */
  static ArchRule onlyProtocol23SuitesUsesTheServiceLoader() {
    return noClasses()
        .that(not(SERVICE_LOADER_HOME))
        .should()
        .dependOnClassesThat(belongToAnyOf(ServiceLoader.class))
        .because(
            "the AlgorithmProvider is discovered in one place, Protocol23Suites (MS-CA §8.1,"
                + " review 02-1)");
  }

  /**
   * §8.2: an id is a token. Only the registry, the adapters and the ports package itself turn a
   * number into an {@code AlgId} or a {@code SuiteId} (review 02-1, pulled forward from step 07;
   * same name and meaning as there).
   */
  static ArchRule idsAreNamedByNumberInTheCryptoCoreOnly() {
    return noClasses()
        .that()
        .resideOutsideOfPackage("im.redpanda.crypto..")
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "AlgId.of or SuiteId.of",
                access ->
                    access.getName().equals("of")
                        && (access.getTargetOwner().isEquivalentTo(AlgId.class)
                            || access.getTargetOwner().isEquivalentTo(SuiteId.class))))
        .because(
            "AlgId and SuiteId are opaque (MS-CA §8.2): protocol code gets a typed suite and never"
                + " names an algorithm or a suite by number. Calls and method references are both"
                + " covered");
  }

  /**
   * §8.2 gives codecs {@code writeTo}/{@code readFrom}. Phase 1 has no codec that may use them:
   * protocol 23 carries no algorithm or suite id anywhere, and one appearing on the wire would
   * break "byte-identical". It also closes the second spelling of {@code AlgId.of} that review
   * round 1 pass 2 (02-1) found: {@code AlgId.readFrom(ByteBuffer.wrap(new byte[] {0x01, (byte)
   * 0x81}))} names X25519 by number without calling {@code of}. Phase 2 (protocol 24, suite-tagged
   * formats) opens this rule for the codecs that then carry an id. Same name and meaning as on step
   * 07.
   */
  static ArchRule idsAreNotOnTheWireInPhaseOne() {
    return noClasses()
        .that()
        .resideOutsideOfPackage("im.redpanda.crypto..")
        .should()
        .accessTargetWhere(
            DescribedPredicate.describe(
                "AlgId/SuiteId.readFrom or writeTo",
                access ->
                    Set.of("readFrom", "writeTo").contains(access.getName())
                        && (access.getTargetOwner().isEquivalentTo(AlgId.class)
                            || access.getTargetOwner().isEquivalentTo(SuiteId.class))))
        .because(
            "no wire format of protocol 23 carries an AlgId or a SuiteId (MS-CA phase 1 is"
                + " byte-identical), and readFrom on constant bytes would name an id by number"
                + " past AlgId.of; phase 2 opens this for the codecs of the suite-tagged formats."
                + " Calls and method references are both covered");
  }

  @Test
  void idsAreNotOnTheWireInPhaseOne_inProduction() {
    idsAreNotOnTheWireInPhaseOne().check(productionClasses);
  }

  @Test
  void wireRule_rejectsAnIdReadFromConstantBytesOrWritten() {
    JavaClasses context =
        new ClassFileImporter()
            .importClasses(TransportBypassFixture.class, Peer.class, AlgId.class, SuiteId.class);

    assertThatThrownBy(() -> idsAreNotOnTheWireInPhaseOne().check(context))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("im.redpanda.crypto.AlgId.readFrom(java.nio.ByteBuffer)")
        .hasMessageContaining("im.redpanda.crypto.SuiteId.readFrom(java.nio.ByteBuffer)")
        .hasMessageContaining("im.redpanda.crypto.AlgId.writeTo(java.nio.ByteBuffer)")
        .hasMessageContaining("TransportBypassFixture.readFromByReference")
        .satisfies(e -> assertThat(e.getMessage()).doesNotContain("<" + Peer.class.getName()));
  }

  /** The one production class that reflects (over its own constant fields), with nested classes. */
  private static final DescribedPredicate<JavaClass> REFLECTION_HOME =
      belongToAnyOf(WireRegistry.class);

  /** The members of {@code Class} and {@code ClassLoader} that load or reflect. */
  private static final DescribedPredicate<JavaAccess<?>> A_CLASS_BY_NAME_OR_REFLECTION =
      DescribedPredicate.describe(
          "Class.forName/newInstance/getDeclared*/getMethod*/getField*/getConstructor*/"
              + "getRecordComponents or ClassLoader.loadClass/findClass/findSystemClass/"
              + "defineClass",
          access -> {
            String name = access.getName();
            if (access.getTargetOwner().isEquivalentTo(Class.class)) {
              return name.equals("forName")
                  || name.equals("newInstance")
                  || name.equals("getRecordComponents")
                  || name.startsWith("getDeclared")
                  || name.startsWith("getMethod")
                  || name.startsWith("getField")
                  || name.startsWith("getConstructor");
            }
            return access.getTargetOwner().isAssignableTo(ClassLoader.class)
                && Set.of("loadClass", "findClass", "findSystemClass", "defineClass")
                    .contains(name);
          });

  /**
   * Review 02-1: {@code Class.forName("…BcAlgorithmProvider")} plus reflection gets a context raw
   * ports without any type reference the other rules could see; a {@code Proxy} or a method handle
   * implements or calls a port the same way. Production reflects in one place, {@code
   * core.WireRegistry} (its own {@code Field}s); {@code dht.nodeinfo.NodeInfoModel} names {@code
   * java.lang.reflect.Type} for Gson's {@code TypeToken}, a marker interface without behaviour,
   * which is therefore allowed everywhere. Same name and meaning as on step 07.
   *
   * <p>Lambdas, string concatenation, records and pattern switches compile to {@code invokedynamic}
   * with bootstrap methods of {@code java.lang.invoke}; ArchUnit does not report those as
   * dependencies, so only code that names {@code java.lang.invoke} itself fails.
   */
  static ArchRule reflectionIsConfinedToTheWireRegistry() {
    return noClasses()
        .that(not(REFLECTION_HOME))
        .should()
        .dependOnClassesThat(
            resideInAnyPackage("java.lang.reflect..", "java.lang.invoke..", "java.beans..")
                .and(not(belongToAnyOf(java.lang.reflect.Type.class))))
        .orShould()
        .accessTargetWhere(A_CLASS_BY_NAME_OR_REFLECTION)
        .because(
            "the crypto ports are implemented by the adapters and reached through the registry"
                + " (MS-CA §8.1): a class loaded by name, a Proxy or a method handle implements or"
                + " calls crypto without any reference the other rules could see; production"
                + " reflects in core.WireRegistry only");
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
        .accessTargetWhere(
            DescribedPredicate.describe(
                "SuiteRegistry.Builder.allowTestOnlySuites()",
                access ->
                    access.getName().equals("allowTestOnlySuites")
                        && access.getTargetOwner().isEquivalentTo(SuiteRegistry.Builder.class)))
        .because(
            "a registry a node runs with never contains a test-only suite (0xFF00-0xFFFF); only"
                + " tests open a builder for them");
  }

  @Test
  void theAlgorithmProviderIsKnownToTheCryptoPackagesOnly_inProduction() {
    theAlgorithmProviderIsKnownToTheCryptoPackagesOnly().check(productionClasses);
  }

  @Test
  void onlyProtocol23SuitesUsesTheServiceLoader_inProduction() {
    onlyProtocol23SuitesUsesTheServiceLoader().check(productionClasses);
  }

  @Test
  void idsAreNamedByNumberInTheCryptoCoreOnly_inProduction() {
    idsAreNamedByNumberInTheCryptoCoreOnly().check(productionClasses);
  }

  @Test
  void reflectionIsConfinedToTheWireRegistry_inProduction() {
    reflectionIsConfinedToTheWireRegistry().check(productionClasses);
  }

  @Test
  void noProductionClassOpensARegistryForTestOnlySuites_inProduction() {
    noProductionClassOpensARegistryForTestOnlySuites().check(productionClasses);
  }

  /** The bypass of review 02-1, from a context class, is seen by all four rules. */
  @Test
  void bypassRules_rejectTheSpiTheServiceLoaderAnIdByNumberAndAnAdapterByName() {
    // Peer: a context class that does none of it, so every rule has a clean subject too
    JavaClasses context =
        new ClassFileImporter()
            .importClasses(
                TransportBypassFixture.class,
                Peer.class,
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
  }

  @Test
  void reflectionRule_leavesTheWireRegistryAndTheTypeOfGsonAlone() {
    JavaClasses home =
        new ClassFileImporter()
            .importClasses(WireRegistry.class, im.redpanda.dht.nodeinfo.NodeInfoModel.class);

    reflectionIsConfinedToTheWireRegistry().check(home);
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

  /**
   * Review round 1 pass 2, 02-1: a {@code $} is legal in a top-level class name, so a name pattern
   * {@code Foo(\$.*)?} would exempt {@code Foo$Bypass} along with the real nested classes of {@code
   * Foo}. The three homes are class predicates; the look-alikes are reported, the homes are not.
   */
  @Test
  void homeExemptions_doNotCoverATopLevelClassWithADollarInItsName() {
    JavaClasses reflection =
        new ClassFileImporter().importClasses(WireRegistry$Bypass.class, WireRegistry.class);
    assertThatThrownBy(() -> reflectionIsConfinedToTheWireRegistry().check(reflection))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("im.redpanda.core.WireRegistry$Bypass.rawDiffieHellman")
        .hasMessageContaining("java.lang.Class.forName(")
        .hasMessageContaining("java.lang.reflect.Method.invoke(")
        .satisfies(
            e -> assertThat(e.getMessage()).doesNotContain("<im.redpanda.core.WireRegistry."));

    JavaClasses loader =
        new ClassFileImporter()
            .importClasses(Protocol23Suites$Loader.class, Protocol23Suites.class);
    assertThatThrownBy(() -> onlyProtocol23SuitesUsesTheServiceLoader().check(loader))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("Protocol23Suites$Loader.provider()")
        .hasMessageContaining("java.util.ServiceLoader.load(")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<im.redpanda.crypto.suite.Protocol23Suites."));

    JavaClasses generator = cryptoClassesWith(CryptoRegistry$Leak.class);
    assertThatThrownBy(() -> cryptoPackagesFollowTheirDependencyTable().check(generator))
        .isInstanceOf(AssertionError.class)
        .hasMessageContaining("CryptoRegistry$Leak.leak(")
        .hasMessageContaining("java.nio.file.Files.write(")
        .hasMessageContaining("java.lang.System.out")
        .satisfies(
            e ->
                assertThat(e.getMessage())
                    .doesNotContain("<im.redpanda.crypto.suite.CryptoRegistry."));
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
    // classes with their real nested classes, not name patterns: Foo(\$.*)? also matches a
    // separate top-level class Foo$Bypass (review round 1 pass 2, 02-1)
    DescribedPredicate<JavaClass> stateHelpers =
        belongToAnyOf(LocalSettings.class, StateFormat.class, NodeIdCodec.class);
    DescribedPredicate<JavaClass> opsLeaves =
        belongToAnyOf(Settings.class, SystemUpTimeData.class, Log.class);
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
