package im.redpanda.routing;

import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;

/**
 * Gets at the bytes of a suite id in a class that may not, for the negative test of the
 * architecture rule. Never called.
 */
public final class SuiteIdBytesFixture {

  byte[] idBytes(OnionSuite suite) {
    ByteBuffer id = ByteBuffer.allocate(2);
    suite.writeId(id);
    return id.array();
  }

  boolean suiteOf(SuiteRegistry suites, ByteBuffer wire) {
    return suites.readOnion(wire).isPresent();
  }
}
