package im.redpanda.crypto.suite;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.random.RandomGenerator;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in {@code crypto.suite}
 * (not the registry generator) that makes randomness without {@code SecureRandom} (also the JCA one
 * through {@code RandomGenerator.of}), touches a file, starts a thread, reflects through {@link
 * Class} methods and opens a production builder for test-only suites. {@code Collections} and
 * {@code Class} are whitelisted for their harmless members, so only the method bans see {@code
 * shuffle}, {@code forName} and {@code newInstance}. Test source only, never run.
 */
public final class SuiteEnvironmentFixture {

  private SuiteEnvironmentFixture() {}

  /** Weak and JCA randomness without naming {@code java.security}. */
  public static long randomness(byte[] seed, List<Suite> suites) {
    new Random(42).nextBytes(seed);
    Collections.shuffle(suites);
    return RandomGenerator.of("SecureRandom").nextLong();
  }

  /** A file outside the registry generator. */
  public static void file(byte[] key) throws IOException {
    Files.write(Path.of("key.bin"), key);
  }

  /** A thread, the "no threads while building" of the SPI javadoc. */
  public static void thread(Runnable task) {
    new Thread(task).start();
  }

  /** An adapter by name. */
  @SuppressWarnings("deprecation")
  public static Object adapter() throws ReflectiveOperationException {
    return Class.forName("im.redpanda.crypto.provider.bc.BcX25519").newInstance();
  }

  /** A production registry with a test-only suite in it. */
  public static SuiteRegistry openForTestOnlySuites(LinkSuite testOnly) {
    return SuiteRegistry.builder()
        .from(Protocol23Suites.registry())
        .link(testOnly)
        .allowTestOnlySuites()
        .build();
  }
}
