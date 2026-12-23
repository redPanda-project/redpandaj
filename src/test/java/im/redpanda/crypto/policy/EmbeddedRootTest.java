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

  @Test
  void theSwitchIsOnExactlyInABuildThatEmbedsARoot() {
    assertThat(EmbeddedRoot.class.getResource("/policy-root.json") != null)
        .isEqualTo(EmbeddedRoot.ACTIVE);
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
