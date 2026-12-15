package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgorithmProvider;
import java.util.ServiceLoader;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, 02-1): a
 * separate top-level class named like a nested class of {@link Protocol23Suites} that runs a second
 * {@code ServiceLoader} and hands out the raw provider. Test source only, never run.
 */
public final class Protocol23Suites$Loader {

  private Protocol23Suites$Loader() {}

  /** A second discovery path. */
  public static AlgorithmProvider provider() {
    return ServiceLoader.load(AlgorithmProvider.class).findFirst().orElseThrow();
  }
}
