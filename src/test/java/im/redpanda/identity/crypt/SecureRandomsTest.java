package im.redpanda.identity.crypt;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.golden.GoldenRandom;
import java.security.SecureRandom;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * {@link SecureRandoms} draws from a plain {@code new SecureRandom()}, at the moment of each call
 * and in exactly the amounts a caller's own {@code SecureRandom} would draw. That is what lets a
 * context replace its {@code SecureRandom} field by this class without moving a golden byte.
 *
 * <p>The proof uses the fixed randomness of the golden tests: on a thread inside {@link
 * GoldenRandom#activate} every default {@code SecureRandom} of the JVM reads one deterministic
 * stream, so "same draws" is an equality of values.
 */
class SecureRandomsTest {

  @Test
  void nextBytes_drawsExactlyTheRequestedBytesInTheCall() {
    String seed = "SecureRandomsTest.nextBytes";
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      byte[] first = new byte[20];
      SecureRandoms.nextBytes(first);
      assertThat(session.bytesDrawn()).isEqualTo(20);
      byte[] second = SecureRandoms.randomBytes(12);
      assertThat(session.bytesDrawn()).isEqualTo(32);

      assertThat(first).isEqualTo(GoldenRandom.streamBytes(seed, 0, 20));
      assertThat(second).isEqualTo(GoldenRandom.streamBytes(seed, 20, 12));
    }
  }

  /** Each method gives what the same call on a caller-owned {@code SecureRandom} gives. */
  @Test
  void everyMethod_equalsTheSameCallOnAnOwnSecureRandom() {
    String seed = "SecureRandomsTest.equivalence";
    int[] ints = new int[4];
    long[] longs = new long[3];
    long drawnByHelper;
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      ints[0] = SecureRandoms.nextInt();
      ints[1] = SecureRandoms.nextInt(4000);
      ints[2] = SecureRandoms.nextInt(7);
      ints[3] = SecureRandoms.asRandom().nextInt(60_000);
      longs[0] = SecureRandoms.nextLong();
      longs[1] = SecureRandoms.nextLong(120_001L);
      longs[2] = SecureRandoms.asRandom().nextLong(3L);
      drawnByHelper = session.bytesDrawn();
    }
    try (GoldenRandom.Session session = GoldenRandom.activate(seed)) {
      SecureRandom own = new SecureRandom();
      assertThat(ints[0]).isEqualTo(own.nextInt());
      assertThat(ints[1]).isEqualTo(own.nextInt(4000));
      assertThat(ints[2]).isEqualTo(own.nextInt(7));
      assertThat(ints[3]).isEqualTo(own.nextInt(60_000));
      assertThat(longs[0]).isEqualTo(own.nextLong());
      assertThat(longs[1]).isEqualTo(own.nextLong(120_001L));
      assertThat(longs[2]).isEqualTo(own.nextLong(3L));
      assertThat(session.bytesDrawn()).isEqualTo(drawnByHelper).isPositive();
    }
  }

  @Test
  void boundsAreHonoured() {
    for (int i = 0; i < 2000; i++) {
      assertThat(SecureRandoms.nextInt(3)).isBetween(0, 2);
      assertThat(SecureRandoms.nextLong(5L)).isBetween(0L, 4L);
    }
    assertThatThrownBy(() -> SecureRandoms.nextInt(0)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> SecureRandoms.nextLong(0L))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(SecureRandoms.randomBytes(0)).isEmpty();
  }

  @Test
  void asRandom_isTheSharedCryptographicGenerator() {
    Random view = SecureRandoms.asRandom();

    assertThat(view).isInstanceOf(SecureRandom.class).isSameAs(SecureRandoms.asRandom());
  }

  @Test
  void withoutFixedRandomness_theBytesAreNotConstant() {
    assertThat(SecureRandoms.randomBytes(32)).isNotEqualTo(SecureRandoms.randomBytes(32));
  }
}
