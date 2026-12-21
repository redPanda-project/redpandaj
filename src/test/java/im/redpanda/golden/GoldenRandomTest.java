package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.security.SecureRandom;
import java.security.Security;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

/** The fixed-randomness mechanism itself: it must work, stay thread-confined and switch off. */
class GoldenRandomTest {

  /** Created before any activation, like a production {@code static final SecureRandom}. */
  private static final SecureRandom CREATED_AT_CLASS_INIT = new SecureRandom();

  @Test
  void theProviderWasInstalledByTheBootstrapBeforeThisClassWasInitialised() {
    // a failed install is recorded, not thrown (it must not abort the launcher); it shows here
    assertThat(GoldenRandom.installFailure()).isNull();
    assertThat(GoldenRandom.installedBy()).isEqualTo(GoldenRandom.BOOTSTRAP);
    assertThat(Security.getProviders()[0].getName()).isEqualTo(GoldenRandomProvider.NAME);
    assertThat(CREATED_AT_CLASS_INIT.getAlgorithm()).isEqualTo(GoldenRandomProvider.ALGORITHM);
    assertThat(new SecureRandom().getProvider().getName()).isEqualTo(GoldenRandomProvider.NAME);
    // what the JVM would have used without us is what we delegate to
    assertThat(GoldenRandom.realAlgorithm()).isNotEqualTo(GoldenRandomProvider.ALGORITHM);
  }

  /**
   * The install happened while the JUnit Platform launcher loaded its engines through the {@code
   * ServiceLoader} — i.e. before the launcher discovered or ran anything in this JVM — and not
   * lazily from inside some test, where production classes with a {@code static final SecureRandom}
   * could already be initialised.
   */
  @Test
  void theInstallRanWhileTheLauncherLoadedItsEnginesNotFromInsideATest() {
    assertThat(GoldenRandom.installStack())
        .contains(GoldenRandomBootstrapEngine.class.getName() + ".<clinit>")
        .contains("java.util.ServiceLoader")
        .doesNotContain("org.junit.jupiter.engine")
        .doesNotContain("im.redpanda.golden.GoldenRandomTest");
  }

  @Test
  void anActivationFeedsEverySecureRandomOfTheThreadFromOneStream() {
    byte[] first = new byte[20];
    byte[] second = new byte[7];
    int third;
    long drawn;
    try (GoldenRandom.Session session = GoldenRandom.activate("golden-random-test")) {
      CREATED_AT_CLASS_INIT.nextBytes(first); // an old instance ...
      new SecureRandom().nextBytes(second); // ... a new one ...
      third = CREATED_AT_CLASS_INIT.nextInt(); // ... and a derived draw (4 bytes, big endian)
      drawn = session.bytesDrawn();
    }
    byte[] stream = GoldenRandom.streamBytes("golden-random-test", 0, 31);
    assertThat(Reference.concat(first, second))
        .isEqualTo(java.util.Arrays.copyOfRange(stream, 0, 27));
    assertThat(third).isEqualTo(java.nio.ByteBuffer.wrap(stream, 27, 4).getInt());
    assertThat(drawn).isEqualTo(31);
  }

  @Test
  void theStreamIsSha256InCounterMode() {
    byte[] block0 = Reference.sha256(Fixtures.ascii("abc"), new byte[] {0, 0, 0, 0, 0, 0, 0, 0});
    byte[] block1 = Reference.sha256(Fixtures.ascii("abc"), new byte[] {0, 0, 0, 0, 0, 0, 0, 1});
    assertThat(GoldenRandom.streamBytes("abc", 0, 64)).isEqualTo(Reference.concat(block0, block1));
    assertThat(GoldenRandom.streamBytes("abc", 30, 4))
        .containsExactly(block0[30], block0[31], block1[0], block1[1]);
    // anchored outside of this code base: printf 'abc\\0\\0\\0\\0\\0\\0\\0\\0' | sha256sum
    assertThat(Fixtures.hex(block0))
        .isEqualTo("4b5c6fd314d0d83d29a1e129033092289834a2b50da22f2c0f74177dc3e7525e");
  }

  @Test
  void otherThreadsKeepRealRandomnessWhileAnActivationIsOpen() throws Exception {
    byte[] expected = GoldenRandom.streamBytes("golden-random-threads", 0, 32);
    byte[] elsewhere;
    try (GoldenRandom.Session session = GoldenRandom.activate("golden-random-threads")) {
      elsewhere =
          CompletableFuture.supplyAsync(
                  () -> {
                    byte[] bytes = new byte[32];
                    CREATED_AT_CLASS_INIT.nextBytes(bytes);
                    return bytes;
                  })
              .get();
      assertThat(session.bytesDrawn()).isZero();
    }
    assertThat(elsewhere).isNotEqualTo(expected);
  }

  @Test
  void afterTheActivationRandomnessIsRealAgain() {
    byte[] inside = new byte[32];
    try (GoldenRandom.Session session = GoldenRandom.activate("golden-random-off")) {
      CREATED_AT_CLASS_INIT.nextBytes(inside);
      assertThat(session.bytesDrawn()).isEqualTo(32);
    }
    byte[] after = new byte[32];
    CREATED_AT_CLASS_INIT.nextBytes(after);
    byte[] again = new byte[32];
    CREATED_AT_CLASS_INIT.nextBytes(again);
    assertThat(inside).isEqualTo(GoldenRandom.streamBytes("golden-random-off", 0, 32));
    assertThat(after).isNotEqualTo(inside).isNotEqualTo(again);
    assertThat(after).isNotEqualTo(GoldenRandom.streamBytes("golden-random-off", 32, 32));
  }

  @Test
  void activationsDoNotNest() {
    try (GoldenRandom.Session session = GoldenRandom.activate("outer")) {
      assertThatThrownBy(() -> GoldenRandom.activate("inner"))
          .isInstanceOf(IllegalStateException.class);
      assertThat(session.bytesDrawn()).isZero();
    }
  }
}
