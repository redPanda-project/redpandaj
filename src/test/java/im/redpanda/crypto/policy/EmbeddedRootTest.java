package im.redpanda.crypto.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Optional;
import org.junit.jupiter.api.Test;

class EmbeddedRootTest {

  private static final Optional<TrustedRoot> EMBEDDED =
      Optional.of(new TrustedRoot(TestRoots.PRODUCTION.profile(), 1, new byte[] {1}));
  private static final Optional<TrustedRoot> INJECTED =
      Optional.of(new TrustedRoot(TestRoots.TESTNET.profile(), 1, new byte[] {2}));

  /**
   * Main ships without a root. The bridge release changes this line on purpose, together with the
   * switch and the root file; every other test holds in both builds.
   */
  private static final boolean THIS_BUILD_EMBEDS_A_ROOT = false;

  /** The one test that pins the position of the switch and the presence of the root file. */
  @Test
  void mainBuildsWithoutAnEmbeddedRoot() {
    assertThat(EmbeddedRoot.ACTIVE).isEqualTo(THIS_BUILD_EMBEDS_A_ROOT);
    assertThat(EmbeddedRoot.class.getResource("/policy-root.json") != null)
        .isEqualTo(THIS_BUILD_EMBEDS_A_ROOT);
  }

  @Test
  void thePublicChoiceFollowsTheBuildSwitch() {
    boolean on = EmbeddedRoot.ACTIVE;
    assertThat(EmbeddedRoot.choose(() -> EMBEDDED, () -> INJECTED))
        .isEqualTo(on ? EMBEDDED : INJECTED);
    assertThat(EmbeddedRoot.choose(() -> EMBEDDED, Optional::empty))
        .isEqualTo(on ? EMBEDDED : Optional.empty());
    assertThat(EmbeddedRoot.class.getMethods())
        .filteredOn(method -> method.getName().equals("choose"))
        .singleElement()
        .satisfies(method -> assertThat(method.getParameterCount()).isEqualTo(2));
  }

  @Test
  void theUpdateRootFollowsTheBuildSwitch() {
    assertThat(EmbeddedRoot.forUpdates(EMBEDDED))
        .isEqualTo(EmbeddedRoot.ACTIVE ? EMBEDDED : Optional.empty());
    assertThat(EmbeddedRoot.class.getMethods())
        .filteredOn(method -> method.getName().equals("forUpdates"))
        .singleElement()
        .satisfies(method -> assertThat(method.getParameterCount()).isEqualTo(1));
  }

  @Test
  void offNoRootVerifiesUpdates() {
    assertThat(EmbeddedRoot.forUpdates(false, EMBEDDED)).isEmpty();
    assertThat(EmbeddedRoot.forUpdates(false, Optional.empty())).isEmpty();
  }

  @Test
  void onOnlyTheEmbeddedRootVerifiesUpdates() {
    assertThat(EmbeddedRoot.forUpdates(true, EMBEDDED)).isEqualTo(EMBEDDED);
    assertThatThrownBy(() -> EmbeddedRoot.forUpdates(true, Optional.empty()))
        .isInstanceOf(IllegalStateException.class);
  }

  private static Optional<TrustedRoot> notAsked() {
    throw new AssertionError("this root is not to be read");
  }

  @Test
  void offOnlyTheInjectedRootCountsAndTheEmbeddedOneIsNotRead() {
    assertThat(EmbeddedRoot.choose(false, EmbeddedRootTest::notAsked, () -> INJECTED))
        .isEqualTo(INJECTED);
    assertThat(EmbeddedRoot.choose(false, EmbeddedRootTest::notAsked, Optional::empty)).isEmpty();
  }

  @Test
  void onOnlyTheEmbeddedRootCountsAndTheInjectedOneIsNotRead() {
    assertThat(EmbeddedRoot.choose(true, () -> EMBEDDED, EmbeddedRootTest::notAsked))
        .isEqualTo(EMBEDDED);
    assertThatThrownBy(() -> EmbeddedRoot.choose(true, Optional::empty, EmbeddedRootTest::notAsked))
        .isInstanceOf(IllegalStateException.class);
  }
}
