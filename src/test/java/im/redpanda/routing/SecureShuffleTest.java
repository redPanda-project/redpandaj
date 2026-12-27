package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMethodCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import im.redpanda.identity.crypt.SecureRandoms;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The order in which garlic entry points are tried comes from {@link SecureRandoms} through {@link
 * SecureShuffle}, and {@link SecureShuffle} is a correct Fisher–Yates permutation.
 */
class SecureShuffleTest {

  private static final String SECURE_SHUFFLE = "im.redpanda.routing.SecureShuffle";

  private static List<JavaMethodCall> callsFrom(Class<?> clazz) {
    JavaClass javaClass = new ClassFileImporter().importClass(clazz);
    return new ArrayList<>(javaClass.getMethodCallsFromSelf());
  }

  private static boolean isOneArgumentCollectionsShuffle(JavaMethodCall call) {
    return call.getTargetOwner().isEquivalentTo(Collections.class)
        && call.getName().equals("shuffle")
        && call.getTarget().getRawParameterTypes().size() == 1;
  }

  @Test
  void gmParserOrdersEntryPointsWithSecureShuffleNotCollectionsShuffle() {
    List<JavaMethodCall> calls = callsFrom(GMParser.class);

    assertThat(calls)
        .as("GMParser must not draw the entry-point order from Collections.shuffle(List)")
        .noneMatch(SecureShuffleTest::isOneArgumentCollectionsShuffle);
    assertThat(calls)
        .as("GMParser orders entry points with SecureShuffle.shuffle(List)")
        .anyMatch(
            call ->
                call.getTargetOwner().getName().equals(SECURE_SHUFFLE)
                    && call.getName().equals("shuffle")
                    && call.getTarget().getRawParameterTypes().size() == 1);
  }

  @Test
  void secureShuffleDrawsFromSecureRandomsOnly() {
    List<JavaMethodCall> calls = callsFrom(SecureShuffle.class);

    assertThat(calls)
        .as("SecureShuffle draws its indices from SecureRandoms.nextInt(int)")
        .anyMatch(
            call ->
                call.getTargetOwner().isEquivalentTo(SecureRandoms.class)
                    && call.getName().equals("nextInt")
                    && call.getTarget().getRawParameterTypes().size() == 1);
    assertThat(calls)
        .as("SecureShuffle uses no other source of randomness")
        .noneMatch(
            call ->
                call.getTargetOwner().isEquivalentTo(Collections.class)
                    && call.getName().equals("shuffle"))
        .noneMatch(call -> call.getTargetOwner().isEquivalentTo(Math.class));
  }

  @Test
  void shuffleMutatesTheSameListInPlace_andHandlesSmallLists() {
    List<String> empty = new ArrayList<>();
    SecureShuffle.shuffle(empty);
    assertThat(empty).isEmpty();

    List<String> single = new ArrayList<>(List.of("x"));
    SecureShuffle.shuffle(single);
    assertThat(single).containsExactly("x");

    List<String> withNulls = new ArrayList<>(Arrays.asList("a", null, "b", null));
    SecureShuffle.shuffle(withNulls);
    assertThat(withNulls).hasSize(4).containsExactlyInAnyOrder("a", null, "b", null);
  }

  @Test
  void shuffleIsAPermutation_andEveryElementIsUniformOverEveryPosition() {
    int n = 6;
    int[][] seen = new int[n][n];

    for (int run = 0; run < 3000; run++) {
      List<Integer> list = new ArrayList<>();
      for (int i = 0; i < n; i++) {
        list.add(i);
      }
      SecureShuffle.shuffle(list);

      assertThat(list).hasSize(n).containsExactlyInAnyOrder(0, 1, 2, 3, 4, 5);
      for (int position = 0; position < n; position++) {
        seen[list.get(position)][position]++;
      }
    }

    // Expected 500 per cell, standard deviation about 20; [400, 600] is about five sigma, so a
    // correct shuffle fails this with negligible probability. A biased index draw (for example a
    // modulo-reduced or off-by-one bound) puts some cells near 750 or 0 and is caught here.
    for (int element = 0; element < n; element++) {
      for (int position = 0; position < n; position++) {
        assertThat(seen[element][position])
            .as("element %d at position %d", element, position)
            .isBetween(400, 600);
      }
    }
  }
}
