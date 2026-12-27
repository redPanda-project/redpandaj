package im.redpanda.crypto.suite;

/**
 * The registry values of the protocol-24 handshake (SPEC-crypto-agility §4.1, §4.2): sizes in
 * bytes, the deadline in seconds, all of them positive. A frame size is the largest {@code length}
 * field of a frame of that type, with the tag if the body is encrypted.
 *
 * @param identityMaxBytes largest {@code Identity}
 * @param verifyMaxBytes largest {@code Verify}
 * @param policyOfferMaxBytes largest {@code PolicyOffer}
 * @param alertMaxBytes largest {@code Alert}
 * @param messageMaxBytes largest of every other handshake message
 * @param earlyFramesMaxBytes most bytes of frames held before the peer is authenticated, headers
 *     included
 * @param deadlineSeconds time a handshake has to finish
 */
public record HandshakeLimits(
    int identityMaxBytes,
    int verifyMaxBytes,
    int policyOfferMaxBytes,
    int alertMaxBytes,
    int messageMaxBytes,
    int earlyFramesMaxBytes,
    long deadlineSeconds) {

  /** The values this build ships; the registry files are rendered from them. */
  public static final HandshakeLimits STANDARD =
      new HandshakeLimits(65536, 65536, 49152, 49152, 4096, 65536, 10);

  public HandshakeLimits {
    if (identityMaxBytes <= 0
        || verifyMaxBytes <= 0
        || policyOfferMaxBytes <= 0
        || alertMaxBytes <= 0
        || messageMaxBytes <= 0
        || earlyFramesMaxBytes <= 0
        || deadlineSeconds <= 0) {
      throw new IllegalArgumentException("handshake limits must be positive");
    }
  }
}
