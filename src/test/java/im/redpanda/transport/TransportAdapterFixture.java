package im.redpanda.transport;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import java.util.Optional;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * names an adapter instead of getting its port from a suite, which {@code
 * onlyTheCompositionRootKnowsTheAdapters} must reject. Test source only, so it never reaches the
 * production class set the real rule checks.
 */
public final class TransportAdapterFixture {

  private TransportAdapterFixture() {}

  public static Optional<DiffieHellman> adapter() {
    return new BcAlgorithmProvider().diffieHellman(AlgId.of(0x0181));
  }
}
