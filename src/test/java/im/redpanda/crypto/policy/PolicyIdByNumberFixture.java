package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.SuiteId;
import java.util.function.IntFunction;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in {@code crypto.policy},
 * a crypto package of phase 2 that is not one of the three that may name an id by number
 * (SPEC-crypto-agility §8.1, {@code idsAreNamedByNumberInTheCryptoCoreOnly} narrowed to {@code
 * crypto}, {@code crypto.suite} and {@code crypto.provider.bc}). The policy gets its ids from the
 * registry or from a codec, never from a literal. Test source only, so it never reaches the
 * production class set the real rules check.
 */
public final class PolicyIdByNumberFixture {

  private PolicyIdByNumberFixture() {}

  public static AlgId algIdByNumber() {
    return AlgId.of(0x0501);
  }

  public static SuiteId suiteIdByNumber() {
    return SuiteId.of(0x0201);
  }

  /** No call instruction: the method reference compiles to {@code invokedynamic}. */
  public static IntFunction<SuiteId> suiteIdByMethodReference() {
    return SuiteId::of;
  }
}
