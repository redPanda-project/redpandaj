package im.redpanda.transport;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PublicIdConstantsFixture;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.SignatureScheme;
import im.redpanda.crypto.suite.Suite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;
import java.util.function.IntFunction;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * does everything SPEC-crypto-agility §8.2 closes to protocol code — it names ids by number, puts
 * them on the wire, composes suites and a registry of its own, asks a suite what it is and branches
 * on the layer. One method per forbidden access. Test source only, so it never reaches the
 * production class set the real rules check.
 */
public final class TransportOpaqueIdFixture {

  private TransportOpaqueIdFixture() {}

  public static AlgId algIdByNumber() {
    return AlgId.of(0x0181);
  }

  public static SuiteId suiteIdByNumber() {
    return SuiteId.of(0x0101);
  }

  /** No call instruction: the method reference compiles to {@code invokedynamic}. */
  public static IntFunction<AlgId> algIdByMethodReference() {
    return AlgId::of;
  }

  public static AlgId algIdFromTheWire(ByteBuffer buffer) {
    return AlgId.readFrom(buffer);
  }

  public static void algIdOntoTheWire(AlgId algId, ByteBuffer buffer) {
    algId.writeTo(buffer);
  }

  public static SuiteId suiteIdFromTheWire(ByteBuffer buffer) {
    return SuiteId.readFrom(buffer);
  }

  public static void suiteIdOntoTheWire(SuiteId suiteId, ByteBuffer buffer) {
    suiteId.writeTo(buffer);
  }

  /** No number and no call: a constant somebody published in the crypto core. */
  public static AlgId algIdConstantOfTheCore() {
    return PublicIdConstantsFixture.X25519;
  }

  public static SuiteId suiteIdConstantOfTheCore() {
    return PublicIdConstantsFixture.L_P23;
  }

  /** The raw type of the field is {@code List}; only its generic signature mentions the id. */
  public static List<AlgId> idsInACollection() {
    return PublicIdConstantsFixture.ALL;
  }

  public static AlgId idFromAMethod() {
    return PublicIdConstantsFixture.privateIdHandedOut();
  }

  public static SuiteRegistry registryOfItsOwn() {
    return SuiteRegistry.builder().build();
  }

  public static LinkSuite suiteOfItsOwn(SuiteId id, LinkSuite template) {
    return new LinkSuite(id, "X", template.keyAgreement(), template.aead(), template.kdf(), "x");
  }

  public static SignatureScheme schemeOfItsOwn(SignatureScheme template) {
    return new SignatureScheme("X", template.signer(), template.verifier(), "x");
  }

  public static Optional<Layer> layerOfAnId(SuiteId suiteId) {
    return suiteId.layer();
  }

  public static boolean testOnlyId(SuiteId suiteId) {
    return suiteId.isTestOnly();
  }

  public static String nameOfASuite(Suite suite) {
    return suite.name();
  }

  /** Through the record type, where the call targets {@code LinkSuite}, not {@code Suite}. */
  public static String nameOfALinkSuite(LinkSuite suite) {
    return suite.name();
  }

  public static String nameOfTheScheme(SignatureScheme scheme) {
    return scheme.name();
  }

  public static AlgId algorithmOfAPort(Aead aead) {
    return aead.algId();
  }

  public static AlgId algorithmOfAKey(PublicKey key) {
    return key.algId();
  }

  public static Optional<String> algorithmName(SuiteRegistry registry, Aead aead) {
    return registry.algorithmName(aead.algId());
  }

  public static List<SuiteId> shippedSuites(SuiteRegistry registry) {
    return registry.shipped(Layer.LINK);
  }

  /** The classic enum switch: javac emits the synthetic {@code $SwitchMap} class for it. */
  public static int branchOnTheLayer(Suite suite) {
    switch (suite.layer()) {
      case LINK:
        return 1;
      case ONION:
        return 2;
      default:
        return 0;
    }
  }
}
