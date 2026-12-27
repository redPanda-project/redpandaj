package im.redpanda.transport.v24;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundleAnswer;
import im.redpanda.crypto.proto.KeyBundleRequest;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;

/**
 * The bodies of {@code KeyBundleRequest} and {@code KeyBundleAnswer} of {@code crypto.proto}. A
 * body that is not valid protobuf, has a varint of more than 10 bytes or a fingerprint that is not
 * 32 bytes long is malformed.
 */
public final class BundleCodecV24 {

  /**
   * @param signedBundle the {@code SignedKeyBundle} bytes, not yet looked at; empty if the sender
   *     hands out none
   */
  public record Answer(Fingerprint fingerprint, byte[] signedBundle) {}

  private BundleCodecV24() {}

  public static byte[] encodeRequest(Fingerprint fingerprint) {
    return KeyBundleRequest.newBuilder()
        .setFingerprint(ByteString.copyFrom(fingerprint.bytes()))
        .build()
        .toByteArray();
  }

  public static Fingerprint decodeRequest(byte[] body) throws MalformedCryptoMessageException {
    return new Fingerprint(
        CryptoProtoCodec.parseKeyBundleRequest(body).getFingerprint().toByteArray());
  }

  public static byte[] encodeAnswer(Fingerprint fingerprint, byte[] signedBundle) {
    return KeyBundleAnswer.newBuilder()
        .setFingerprint(ByteString.copyFrom(fingerprint.bytes()))
        .setSignedKeyBundle(ByteString.copyFrom(signedBundle))
        .build()
        .toByteArray();
  }

  public static Answer decodeAnswer(byte[] body) throws MalformedCryptoMessageException {
    KeyBundleAnswer answer = CryptoProtoCodec.parseKeyBundleAnswer(body);
    return new Answer(
        new Fingerprint(answer.getFingerprint().toByteArray()),
        answer.getSignedKeyBundle().toByteArray());
  }
}
