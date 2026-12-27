package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.StringJoiner;

/**
 * Where protocol code gets its suites from while the node speaks protocol 23.
 *
 * <p>Protocol 23 negotiates nothing: each layer has exactly one suite and there is one signature
 * scheme. So the answer to "which suite?" is a constant per layer, and this class is that answer —
 * callers ask for {@link #link()}, {@link #onion()}, {@link #e2e()} or {@link #signature()} (and
 * {@code NodeId} for {@link #nodeSeedExpansion()}) and read every algorithm and every length from
 * what they get. They never need {@code StandardSuites}, a suite id or an algorithm id.
 *
 * <p><b>Phase-1 stand-in.</b> Phase 2 of MS-CA (protocol 24) replaces this class with the {@code
 * SuiteSelector} and the policy: the suite then depends on the peer and on the policy epoch, and a
 * static accessor can no longer answer the question. Do not build anything on it that would not
 * survive receiving the suite as a parameter instead.
 *
 * <p><b>Wiring.</b> The registry is built on first use from the one {@link AlgorithmProvider}
 * registered for {@link ServiceLoader} ({@code
 * META-INF/services/im.redpanda.crypto.AlgorithmProvider}), so that no class outside the adapter
 * package refers to an adapter. The lookup uses the class loader that loaded this class, not the
 * thread's context class loader: first use can happen on any thread, and the registration file
 * ships in the same jar as this class. Initialisation is lazy and thread-safe (holder idiom).
 * Exactly one provider is expected; none, several, or a provider that lacks an algorithm is a
 * configuration error that every accessor reports with the same message.
 */
public final class Protocol23Suites {

  private static final String SERVICE = "META-INF/services/" + AlgorithmProvider.class.getName();

  private Protocol23Suites() {}

  /** The suite of the transport link. */
  public static LinkSuite link() {
    return Holder.get().link;
  }

  /** The suite of the garlic layers. */
  public static OnionSuite onion() {
    return Holder.get().onion;
  }

  /**
   * The end-to-end suite. The node runs no end-to-end crypto itself; this exists because the
   * registry is shared with the light client.
   */
  public static E2eSuite e2e() {
    return Holder.get().e2e;
  }

  /** The signature scheme: today's raw Ed25519 signatures, see {@link SignatureScheme}. */
  public static SignatureScheme signature() {
    return Holder.get().registry.signature();
  }

  /**
   * The hash that expands a node seed into the private key of the onion key agreement (registry
   * value {@code fixedPurpose.nodeSeedExpansion}, SPEC-crypto-agility §3.3): {@code
   * NodeId.fromSeed} derives its encryption key pair from {@code nodeSeedExpansion().hash(seed)},
   * so that the identity context does not name the hash itself. Protocol 23: SHA-256.
   */
  public static Digest nodeSeedExpansion() {
    return Holder.get().nodeSeedExpansion;
  }

  /** The standard registry itself, for the registry generator and tests of this package. */
  static SuiteRegistry registry() {
    return Holder.get().registry;
  }

  /**
   * The provider to build from.
   *
   * @throws IllegalStateException unless exactly one provider was found; the message names what was
   *     found
   */
  static AlgorithmProvider sole(List<AlgorithmProvider> found) {
    if (found.size() == 1) {
      return found.get(0);
    }
    if (found.isEmpty()) {
      throw new IllegalStateException(
          "crypto registry: no AlgorithmProvider registered (" + SERVICE + " missing or empty)");
    }
    throw new IllegalStateException(
        several(found.stream().map(provider -> provider.getClass().getName()).toList()));
  }

  /**
   * Instantiates the registered providers. With one or none, a failure propagates as it is. With
   * two or more the configuration is wrong whatever their constructors do, so the error says that
   * first and names every provider; the failures of their constructors follow, each with its cause
   * chain, and are attached as suppressed (not as the cause, which would repeat the first one in
   * {@link #describe}). Without this a constructor that throws would hide that a second provider is
   * registered at all. Failures that {@code ServiceLoader} raises while it enumerates the providers
   * (class not found, no public no-arg constructor) still propagate alone, before the count is
   * known.
   */
  static List<AlgorithmProvider> discover() {
    List<ServiceLoader.Provider<AlgorithmProvider>> registered =
        ServiceLoader.load(AlgorithmProvider.class, Protocol23Suites.class.getClassLoader())
            .stream()
            .toList();
    if (registered.size() < 2) {
      return registered.stream().map(ServiceLoader.Provider::get).toList();
    }
    List<Throwable> failures = new ArrayList<>();
    for (ServiceLoader.Provider<AlgorithmProvider> provider : registered) {
      try {
        provider.get();
      } catch (RuntimeException | Error e) {
        if (fatal(e)) {
          throw e;
        }
        failures.add(e);
      }
    }
    String message = several(registered.stream().map(p -> p.type().getName()).toList());
    if (failures.isEmpty()) {
      throw new IllegalStateException(message);
    }
    StringJoiner causes = new StringJoiner("; and ");
    for (Throwable failure : failures) {
      causes.add(describe(failure));
    }
    IllegalStateException error = new IllegalStateException(message + "; " + causes);
    failures.forEach(error::addSuppressed);
    throw error;
  }

  private static String several(List<String> names) {
    return "crypto registry: exactly one AlgorithmProvider expected, found "
        + names.size()
        + " via "
        + SERVICE
        + ": "
        + names;
  }

  /** The suites of protocol 23, resolved once. */
  private record Resolved(
      SuiteRegistry registry,
      LinkSuite link,
      OnionSuite onion,
      E2eSuite e2e,
      Digest nodeSeedExpansion) {

    static Resolved load() {
      SuiteRegistry registry = StandardSuites.registry(sole(discover()));
      return new Resolved(
          registry,
          registry
              .link(StandardSuites.L_P23)
              .orElseThrow(() -> missing(Layer.LINK, StandardSuites.L_P23)),
          registry
              .onion(StandardSuites.O_C1)
              .orElseThrow(() -> missing(Layer.ONION, StandardSuites.O_C1)),
          registry
              .e2e(StandardSuites.E_C1)
              .orElseThrow(() -> missing(Layer.E2E, StandardSuites.E_C1)),
          registry
              .fixedPurposeDigest(StandardSuites.NODE_SEED_EXPANSION)
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "crypto registry: the standard registry has no fixed purpose "
                              + StandardSuites.NODE_SEED_EXPANSION)));
    }

    private static IllegalStateException missing(Layer layer, SuiteId id) {
      return new IllegalStateException(
          "crypto registry: the standard registry has no " + layer + " suite " + id);
    }
  }

  /**
   * The failure and every cause below it, each as {@code class: message}, so that the one-line
   * report names the root cause even where a wrapper ({@link ServiceConfigurationError}, {@link
   * ExceptionInInitializerError}) says only "provider could not be instantiated".
   */
  static String describe(Throwable failure) {
    StringJoiner chain = new StringJoiner("; caused by ");
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable t = failure; t != null && seen.add(t); t = t.getCause()) {
      chain.add(t.getClass().getName() + ": " + t.getMessage());
    }
    return chain.toString();
  }

  /**
   * Whether the failure itself is a {@link VirtualMachineError} (out of memory, stack overflow,
   * internal error). That is not ours to keep: it propagates out of the holder's static initialiser
   * to the first caller, and every later caller gets {@link NoClassDefFoundError}, as before this
   * check existed. Only the failure itself counts, not its cause chain: a {@link
   * ServiceConfigurationError} that wraps a {@link VirtualMachineError} from a provider's
   * constructor is kept and reported by every accessor like any other provider failure, so that the
   * startup check sees an {@link IllegalStateException} naming the cause.
   */
  static boolean fatal(Throwable failure) {
    return failure instanceof VirtualMachineError;
  }

  /**
   * Initialisation-on-demand holder. A failure is kept instead of thrown from the static
   * initialiser: otherwise only the first caller would see the cause and every later one a bare
   * {@link NoClassDefFoundError}. That covers every {@link RuntimeException} and every {@link
   * Error} a provider throws — configuration errors ({@link ServiceConfigurationError}), a class
   * path that lacks what an adapter needs ({@link LinkageError}), a failed assertion or a
   * provider's own error type — except a {@link VirtualMachineError} itself (see {@link
   * Protocol23Suites#fatal}): out of memory or stack overflow is not ours to keep and propagates.
   * One that {@link ServiceLoader} wrapped because a constructor threw it is kept.
   *
   * <p>While the initialiser runs, the thread that runs it sees both fields unset. That only
   * happens if building the registry itself asks for a suite — a provider or an adapter calling
   * back into this class — and is reported as such instead of handing out {@code null}.
   */
  private static final class Holder {

    private static final Resolved RESOLVED;
    private static final Throwable FAILURE;

    static {
      Resolved resolved = null;
      Throwable failure = null;
      try {
        resolved = Resolved.load();
      } catch (RuntimeException | Error e) {
        if (fatal(e)) {
          throw e;
        }
        failure = e;
      }
      RESOLVED = resolved;
      FAILURE = failure;
    }

    static Resolved get() {
      if (FAILURE != null) {
        throw new IllegalStateException(
            "crypto registry could not be built: " + describe(FAILURE), FAILURE);
      }
      if (RESOLVED == null) {
        throw new IllegalStateException(
            "crypto registry: re-entrant use of Protocol23Suites while it builds the registry;"
                + " an AlgorithmProvider and its adapters must not ask Protocol23Suites for a"
                + " suite");
      }
      return RESOLVED;
    }
  }
}
