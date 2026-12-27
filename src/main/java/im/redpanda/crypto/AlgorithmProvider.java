package im.redpanda.crypto;

import java.util.Optional;

/**
 * Service provider interface through which adapters hand their port implementations to the
 * registry: one lookup per role, by {@link AlgId}.
 *
 * <p>Implementations are discovered with {@link java.util.ServiceLoader} ({@code
 * META-INF/services/im.redpanda.crypto.AlgorithmProvider}), so that nothing outside the adapter
 * package refers to an adapter class. Tests may construct a provider directly and hand it to a
 * registry.
 *
 * <p><b>Discovery rules</b> (enforced by {@code im.redpanda.crypto.suite.Protocol23Suites}, which
 * builds the node's registry on first use):
 *
 * <ul>
 *   <li><b>Exactly one</b> provider must be registered. The lookup uses the class loader that
 *       loaded the registry ({@code Protocol23Suites.class.getClassLoader()}, the jar that also
 *       carries the registration), never the thread's context class loader: first use can happen on
 *       any thread.
 *   <li><b>None</b> registered: startup error. Every accessor of {@code Protocol23Suites} throws an
 *       {@link IllegalStateException} that names the missing service file; the node cannot run.
 *   <li><b>Two or more</b> registered: startup error that names every provider found, also when one
 *       of their constructors throws (that failure follows in the message). A failure that {@code
 *       ServiceLoader} raises while enumerating them (class not found, no public no-arg
 *       constructor) is reported alone, before the count is known. There is no "first one wins" and
 *       no merging.
 *   <li><b>A provider that throws</b> — from its constructor (reported by {@code ServiceLoader} as
 *       {@link java.util.ServiceConfigurationError}), from a lookup, with a {@link LinkageError}
 *       because its library is missing, or with any other {@link Error}: the failure is kept and
 *       every accessor reports it, with its whole cause chain, every time. That includes a {@link
 *       VirtualMachineError} from a constructor, which {@code ServiceLoader} wraps. Only a {@link
 *       VirtualMachineError} thrown as itself (out of memory, stack overflow in a lookup) is not
 *       kept; it propagates, and later callers get {@link NoClassDefFoundError}.
 *   <li>A provider and its adapters must not call {@code Protocol23Suites} while the registry is
 *       built from them, and must not start threads during construction or lookups that do: the
 *       registry is not there yet. A direct call is reported as re-entrant use; a call from another
 *       thread would block on class initialisation and can deadlock startup.
 *   <li>Test fakes are never registered via {@code META-INF/services}: the only registration is the
 *       production adapter's, and tests construct their providers and registries directly (see
 *       {@code TestSuites} in the test tree).
 * </ul>
 *
 * <p>A lookup returns the same stateless, thread-safe instance on every call, or empty if this
 * provider does not implement the algorithm in that role.
 */
public interface AlgorithmProvider {

  Optional<Kem> kem(AlgId algId);

  Optional<DiffieHellman> diffieHellman(AlgId algId);

  Optional<Signer> signer(AlgId algId);

  Optional<Verifier> verifier(AlgId algId);

  Optional<Aead> aead(AlgId algId);

  Optional<Kdf> kdf(AlgId algId);

  /** A fixed-purpose hash (SPEC-crypto-agility §8.2); role {@code HASH}. */
  Optional<Digest> digest(AlgId algId);
}
