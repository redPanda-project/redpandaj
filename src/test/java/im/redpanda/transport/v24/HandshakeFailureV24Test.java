package im.redpanda.transport.v24;

import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.crypto.identity.BundleException;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Which failures the accepting side holds against the source of a connection. */
class HandshakeFailureV24Test {

  /** One entry per value: a new value has to be decided here. */
  private static final Map<HandshakeFailureV24, Boolean> COUNTS =
      Map.ofEntries(
          entry(HandshakeFailureV24.UNEXPECTED_TYPE, true),
          entry(HandshakeFailureV24.FRAME_TOO_LONG, true),
          entry(HandshakeFailureV24.FRAME_TOO_SHORT, true),
          entry(HandshakeFailureV24.EARLY_FRAMES_TOO_LONG, true),
          entry(HandshakeFailureV24.MALFORMED_MESSAGE, true),
          entry(HandshakeFailureV24.BODY_NOT_EMPTY, true),
          entry(HandshakeFailureV24.BAD_NONCE, true),
          entry(HandshakeFailureV24.BAD_SUITE_LIST, true),
          entry(HandshakeFailureV24.BAD_SUITE_ID, true),
          entry(HandshakeFailureV24.DUPLICATE_SUITE, true),
          entry(HandshakeFailureV24.BAD_SHARE_SUITE, true),
          entry(HandshakeFailureV24.BAD_SELECTED_SUITE, true),
          entry(HandshakeFailureV24.BAD_POLICY_EPOCH, true),
          entry(HandshakeFailureV24.BAD_LISTEN_PORT, true),
          entry(HandshakeFailureV24.BAD_CLIENT_TYPE, true),
          entry(HandshakeFailureV24.BAD_RETRY, true),
          entry(HandshakeFailureV24.BAD_ALERT, true),
          entry(HandshakeFailureV24.POLICY_REJECTED, true),
          entry(HandshakeFailureV24.KEM_WRONG_LENGTH, true),
          entry(HandshakeFailureV24.KEM_INVALID_KEY, true),
          entry(HandshakeFailureV24.KEM_DEGENERATE_KEY, true),
          entry(HandshakeFailureV24.KEM_DECAPSULATION_REJECTED, true),
          entry(HandshakeFailureV24.BAD_IDENTITY, true),
          entry(HandshakeFailureV24.REF_OUTDATED, false),
          // only a dialer has a pin
          entry(HandshakeFailureV24.PIN_MISMATCH, true),
          entry(HandshakeFailureV24.BAD_SIGNATURE_BLOCK, true),
          entry(HandshakeFailureV24.MAC_MISMATCH, true),
          entry(HandshakeFailureV24.NO_COMMON_SUITE, false),
          entry(HandshakeFailureV24.RECORD_FAILED, true),
          entry(HandshakeFailureV24.BUNDLE_MISMATCH, true),
          entry(HandshakeFailureV24.BUNDLE_REFUSED, true),
          entry(HandshakeFailureV24.BUNDLE_UNACCEPTABLE, false),
          entry(HandshakeFailureV24.SIGNATURE_INVALID, true),
          entry(HandshakeFailureV24.SUITE_NOT_ACCEPTED, false),
          entry(HandshakeFailureV24.INTERNAL_ERROR, false),
          entry(HandshakeFailureV24.ABORTED, false));

  @Test
  void allButWhatAnHonestSideCanRunIntoAndThoseOfThisSideCount() {
    assertThat(COUNTS).containsOnlyKeys(HandshakeFailureV24.values());

    COUNTS.forEach(
        (failure, counts) ->
            assertThat(failure.countsAgainstSource()).as(failure.name()).isEqualTo(counts));
  }

  @Test
  void aBundleRefusedForItsAgeThePolicyOrAnUnknownAlgorithmDoesNotCount() {
    Set<BundleException.Reason> honest =
        EnumSet.of(
            BundleException.Reason.EXPIRED,
            BundleException.Reason.NOT_AFTER_TOO_FAR,
            BundleException.Reason.SIG_SET,
            BundleException.Reason.SIG_KEY_UNKNOWN_ALGORITHM,
            BundleException.Reason.SEQ_NOT_HIGHER);

    for (BundleException.Reason reason : BundleException.Reason.values()) {
      assertThat(HandshakeV24.failureOf(reason).countsAgainstSource())
          .as(reason.name())
          .isEqualTo(!honest.contains(reason));
    }
  }
}
