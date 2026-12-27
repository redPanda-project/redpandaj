package im.redpanda.transport.v24;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.proto.PolicyAnnounce;
import im.redpanda.crypto.proto.PolicyAnswer;

/**
 * The bodies of the protocol-24 service messages of {@code crypto.proto}. A body that is not valid
 * protobuf, has a varint of more than 10 bytes or a value out of range is malformed.
 */
public final class ServiceCodecV24 {

  private ServiceCodecV24() {}

  public static byte[] encodePolicyAnnounce(long epoch) {
    return PolicyAnnounce.newBuilder().setEpoch(epoch).build().toByteArray();
  }

  /**
   * @return the announced epoch, 1 to 2^63-1
   */
  public static long decodePolicyAnnounce(byte[] body) throws MalformedCryptoMessageException {
    return CryptoProtoCodec.parsePolicyAnnounce(body).getEpoch();
  }

  public static byte[] encodePolicyAnswer(byte[] signedPolicy) {
    return PolicyAnswer.newBuilder()
        .setSignedPolicy(ByteString.copyFrom(signedPolicy))
        .build()
        .toByteArray();
  }

  /** The {@code SignedPolicy} bytes, not yet looked at. */
  public static byte[] decodePolicyAnswer(byte[] body) throws MalformedCryptoMessageException {
    return CryptoProtoCodec.parsePolicyAnswer(body).getSignedPolicy().toByteArray();
  }
}
