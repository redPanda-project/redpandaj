package im.redpanda.crypto;

import java.util.List;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class of the ports package that
 * hands ids out of the crypto core — as public constants, inside a collection or an array, and
 * through a method. {@code TransportOpaqueIdFixture} is the protocol class that takes them. Test
 * source only, so it never reaches the production class set the real rules check.
 */
public final class PublicIdConstantsFixture {

  public static final AlgId X25519 = AlgId.of(0x0181);
  public static final SuiteId L_C1 = SuiteId.of(0x0101);
  public static final List<AlgId> ALL = List.of(X25519);
  protected static final AlgId[] AS_ARRAY = {X25519};

  /** Not public, and still one constant too many in the ports package. */
  static final AlgId PACKAGE_PRIVATE = AlgId.of(0x0201);

  /** Private state is nobody's business: the rules leave it alone. */
  private static final AlgId PRIVATE = AlgId.of(0x0301);

  private PublicIdConstantsFixture() {}

  public static AlgId privateIdHandedOut() {
    return PRIVATE;
  }
}
