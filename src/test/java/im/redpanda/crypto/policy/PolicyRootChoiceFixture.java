package im.redpanda.crypto.policy;

import java.util.Optional;
import java.util.function.BiFunction;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in {@code crypto.policy}
 * that picks the position of the root switch itself. Test source only.
 */
public final class PolicyRootChoiceFixture {

  private PolicyRootChoiceFixture() {}

  public static Optional<TrustedRoot> chooseWithTheSwitchOff(Optional<TrustedRoot> root) {
    return EmbeddedRoot.choose(false, Optional::empty, () -> root);
  }

  public static Optional<TrustedRoot> updatesWithTheSwitchOn(Optional<TrustedRoot> root) {
    return EmbeddedRoot.forUpdates(true, root);
  }

  public static BiFunction<Boolean, Optional<TrustedRoot>, Optional<TrustedRoot>>
      chooserByReference() {
    return EmbeddedRoot::forUpdates;
  }

  /** Allowed: these follow the build switch. */
  public static Optional<TrustedRoot> allowed(Optional<TrustedRoot> root) {
    return EmbeddedRoot.forUpdates(EmbeddedRoot.choose(() -> root, () -> root));
  }
}
