package im.redpanda.crypto.suite;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, 02-1): a
 * separate top-level class named like a nested class of the registry generator {@link
 * CryptoRegistry}, which alone may write files and print. Test source only, never run.
 */
public final class CryptoRegistry$Leak {

  private CryptoRegistry$Leak() {}

  /** Key material to a file and to stdout. */
  public static void leak(byte[] key) throws IOException {
    Files.write(Path.of("key.bin"), key);
    System.out.println(java.util.HexFormat.of().formatHex(key));
  }
}
