package im.redpanda.transport.v24;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.BundleException;
import java.util.EnumSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Which failures the accepting side holds against the source of a connection. */
class HandshakeFailureV24Test {

  @Test
  void allButWhatAnHonestSideCanRunIntoAndThoseOfThisSideCount() {
    Set<HandshakeFailureV24> spared =
        EnumSet.of(
            HandshakeFailureV24.NO_COMMON_SUITE,
            HandshakeFailureV24.SUITE_NOT_ACCEPTED,
            HandshakeFailureV24.REF_OUTDATED,
            HandshakeFailureV24.BUNDLE_UNACCEPTABLE,
            HandshakeFailureV24.INTERNAL_ERROR,
            HandshakeFailureV24.ABORTED);

    for (HandshakeFailureV24 failure : HandshakeFailureV24.values()) {
      assertThat(failure.countsAgainstSource())
          .as(failure.name())
          .isEqualTo(!spared.contains(failure));
    }
  }

  @Test
  void aBundleRefusedForItsAgeOrThePolicyDoesNotCount() {
    for (BundleException.Reason reason : BundleException.Reason.values()) {
      boolean honest =
          reason == BundleException.Reason.EXPIRED
              || reason == BundleException.Reason.SIG_SET
              || reason == BundleException.Reason.SEQ_NOT_HIGHER;

      assertThat(HandshakeV24.failureOf(reason).countsAgainstSource())
          .as(reason.name())
          .isEqualTo(!honest);
    }
  }
}
