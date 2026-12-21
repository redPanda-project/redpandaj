package im.redpanda.crypto.suite;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 6): a top-level class named like a nested class of the registry generator {@code CryptoRegistry},
 * which gets the generator's file output. Test source only, never run.
 */
public final class CryptoRegistry$DollarFixture {

  private CryptoRegistry$DollarFixture() {}

  public static void write(String key) throws IOException {
    Files.writeString(Path.of("key.txt"), key);
  }
}
