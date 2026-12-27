package im.redpanda.crypto.suite;

/**
 * The registry value of the key bundle exchange of protocol 24 (SPEC-crypto-agility §3.2).
 *
 * @param bundlesPerConnectionAndDay most bundles a node hands out on one connection within 24 h,
 *     counted from the establishment of the connection and again after each such period; above that
 *     its answer is empty. Empty answers do not count. Never lowered below a published value.
 */
public record BundleFetchLimits(int bundlesPerConnectionAndDay) {

  /** The value this build ships; the registry files are rendered from it. */
  public static final BundleFetchLimits STANDARD = new BundleFetchLimits(256);

  public BundleFetchLimits {
    if (bundlesPerConnectionAndDay <= 0) {
      throw new IllegalArgumentException("bundle fetch limits must be positive");
    }
  }
}
