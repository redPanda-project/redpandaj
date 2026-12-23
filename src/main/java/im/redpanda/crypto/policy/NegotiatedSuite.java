package im.redpanda.crypto.policy;

import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.LinkSuite;
import java.nio.ByteBuffer;

/**
 * A LINK suite both sides of a link can use, as {@link LinkNegotiator} yields it: the suite and its
 * id as the two bytes of the wire ({@code u16(suite_id)}).
 */
public final class NegotiatedSuite {

  private final LinkSuite suite;
  private final byte[] tag;

  NegotiatedSuite(LinkSuite suite) {
    this.suite = suite;
    ByteBuffer encoded = ByteBuffer.allocate(SuiteId.ENCODED_LENGTH);
    suite.id().writeTo(encoded);
    this.tag = encoded.array();
  }

  public LinkSuite suite() {
    return suite;
  }

  /** A copy of {@code u16(suite_id)}. */
  public byte[] tag() {
    return tag.clone();
  }

  /** The suite id as the number of the hello fields. */
  public int number() {
    return ByteBuffer.wrap(tag).getShort() & 0xFFFF;
  }
}
