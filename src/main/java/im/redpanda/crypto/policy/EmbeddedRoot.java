package im.redpanda.crypto.policy;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** The build switch for the embedded root, and which root a build therefore trusts. */
public final class EmbeddedRoot {

  /**
   * Off on main: no root is embedded. The bridge release turns this on and embeds the testnet root.
   */
  public static final boolean ACTIVE = false;

  private EmbeddedRoot() {}

  /**
   * The root to trust, as {@link #ACTIVE} decides. With the switch on only the embedded one counts,
   * with it off only the injected one; the other one is not asked for. The result can therefore be
   * a test root and must never verify updates; use {@link #forUpdates} for that.
   *
   * @throws IllegalStateException if the switch is on and there is no embedded root
   */
  public static Optional<TrustedRoot> choose(
      Supplier<Optional<TrustedRoot>> embedded, Supplier<Optional<TrustedRoot>> injected) {
    return choose(ACTIVE, embedded, injected);
  }

  /**
   * The only root that may verify updates: the embedded one while the switch is on, none while it
   * is off.
   *
   * @throws IllegalStateException if the switch is on and there is no embedded root
   */
  public static Optional<TrustedRoot> forUpdates(Optional<TrustedRoot> embedded) {
    return forUpdates(ACTIVE, embedded);
  }

  /** For tests: the update root with either position of the switch. */
  static Optional<TrustedRoot> forUpdates(boolean active, Optional<TrustedRoot> embedded) {
    Objects.requireNonNull(embedded, "embedded");
    return choose(active, () -> embedded, Optional::empty);
  }

  /** For tests: the choice with either position of the switch. */
  static Optional<TrustedRoot> choose(
      boolean active,
      Supplier<Optional<TrustedRoot>> embedded,
      Supplier<Optional<TrustedRoot>> injected) {
    Objects.requireNonNull(embedded, "embedded");
    Objects.requireNonNull(injected, "injected");
    if (!active) {
      return injected.get();
    }
    Optional<TrustedRoot> root = embedded.get();
    if (root.isEmpty()) {
      throw new IllegalStateException("the root switch is on but no root is embedded");
    }
    return root;
  }
}
