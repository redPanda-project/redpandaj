package im.redpanda.crypto.suite;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 7): randomness in {@code crypto.suite} without a random class — the clock, an identity hash,
 * {@code hashCode()} of a plain {@code Object} — and work handed to other threads. The iteration
 * order of {@code Set.of} varies from JVM to JVM as well; that one passes, as documented. Test
 * source only, never run.
 */
public final class SuiteHiddenRandomFixture {

  private SuiteHiddenRandomFixture() {}

  public static long clock() {
    return System.nanoTime() ^ System.identityHashCode(new Object());
  }

  public static int objectHash() {
    return new Object().hashCode();
  }

  public static long parallelStreams(List<byte[]> keys) {
    long count = keys.parallelStream().count();
    int[] values = {3, 1, 2};
    Arrays.parallelSort(values);
    return count + keys.stream().parallel().count();
  }

  public static void pools() {
    ForkJoinPool.commonPool().execute(() -> {});
    CompletableFuture.supplyAsync(() -> 1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    executor.shutdown();
  }

  /** Passes, and is documented as unseen: Set.of iterates in an order that differs per JVM. */
  public static List<String> setOrder() {
    return List.copyOf(Set.of("A", "B", "C", "D"));
  }
}
