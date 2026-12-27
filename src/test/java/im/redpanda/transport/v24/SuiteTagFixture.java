package im.redpanda.transport.v24;

import im.redpanda.crypto.policy.NegotiatedSuite;

/**
 * Reads the suite number off the wire bytes in a class that may not, for the negative test of the
 * architecture rule. Never called.
 */
public final class SuiteTagFixture {

  boolean branchesOnTheTag(NegotiatedSuite negotiated) {
    return negotiated.tag()[1] == 0x11;
  }
}
