package im.redpanda.transport;

import im.redpanda.crypto.PortsIdLeakFixture;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.SuiteIdLeakFixture;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a transport class that gets the
 * id of an algorithm or a suite as an {@code Object}, as bytes, as text and as a number from
 * members of the crypto core that no production class uses — none of them yields an {@code AlgId}
 * or a {@code SuiteId} by its static type, and two carry names a list of harmless names would
 * admit. Reading ports and sizes from a suite, which transport does today, is allowed. Test source
 * only, so it never reaches the production class set the real rules check.
 */
public final class TransportIdLeakFixture {

  private TransportIdLeakFixture() {}

  public static String idAsObject() {
    return String.valueOf(PortsIdLeakFixture.idObject());
  }

  public static byte[] idAsBytes() {
    return PortsIdLeakFixture.idBytes();
  }

  public static String idAsName(LinkSuite suite) {
    return SuiteIdLeakFixture.name(suite);
  }

  public static int idAsLength(LinkSuite suite) {
    return SuiteIdLeakFixture.idLength(suite);
  }

  /** {@code Object.toString()} through the record's static type is a member of the core too. */
  public static boolean suiteByItsText(LinkSuite suite) {
    return suite.toString().contains("X25519");
  }

  /** Allowed: what protocol code does with a suite today. */
  public static int allowedKeyLength(LinkSuite suite) {
    return suite.aead().keyLength() + suite.keyAgreement().publicKeyLength();
  }
}
