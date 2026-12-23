package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.MalformedCryptoMessageException;
import im.redpanda.crypto.suite.Protocol24Suites;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class that picks the registry
 * itself and branches on the number of an id. Test source only.
 */
public final class IdByValueFixture {

  private IdByValueFixture() {}

  public static boolean isFirstAnchorAlgorithm(int wire) throws MalformedCryptoMessageException {
    AlgId first = Protocol24Suites.nodeAnchorSet().algIds().get(0);
    return CryptoProtoCodec.wireValue(first)
        == CryptoProtoCodec.wireValue(CryptoProtoCodec.algId(wire));
  }
}
