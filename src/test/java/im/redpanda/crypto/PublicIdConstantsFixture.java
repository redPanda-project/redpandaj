package im.redpanda.crypto;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class of the ports package that
 * hands ids out of the crypto core — as public constants, inside a collection or an array, and
 * through a method. {@code TransportOpaqueIdFixture} is the protocol class that takes them. Test
 * source only, so it never reaches the production class set the real rules check.
 */
public final class PublicIdConstantsFixture {

  public static final AlgId X25519 = AlgId.of(0x0181);
  public static final SuiteId L_P23 = SuiteId.of(0x0100);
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

  /**
   * Hands ids out as a parameter: the caller gets them without calling anything that yields one.
   */
  public static void eachId(Consumer<AlgId> visitor) {
    visitor.accept(PRIVATE);
  }

  /**
   * The anonymous class captures {@code id} in a field javac generates ({@code val$id}, synthetic
   * and package-private) — not a declaration the visibility rule is about.
   */
  static Supplier<String> capturing(AlgId id) {
    return new Supplier<>() {
      @Override
      public String get() {
        return String.valueOf(id);
      }
    };
  }
}
