package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgorithmProvider;
import java.util.ServiceLoader;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 6): a top-level class named like a nested class of the service-loader home {@code
 * Protocol23Suites} that runs a second discovery. Test source only, never run.
 */
public final class Protocol23Suites$DollarFixture {

  private Protocol23Suites$DollarFixture() {}

  public static ServiceLoader<AlgorithmProvider> providers() {
    return ServiceLoader.load(AlgorithmProvider.class);
  }
}
