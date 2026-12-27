/**
 * MS-CA registry: the suite types per layer ({@link im.redpanda.crypto.suite.LinkSuite}, {@link
 * im.redpanda.crypto.suite.OnionSuite}, {@link im.redpanda.crypto.suite.E2eSuite}), the {@link
 * im.redpanda.crypto.suite.SuiteRegistry} that owns them, and {@link
 * im.redpanda.crypto.suite.StandardSuites}, the single source of truth for what the node ships
 * (SPEC-crypto-agility §2.1, §8).
 *
 * <p>A suite is pure composition: it names the ports a layer uses and the sizes that are registry
 * values for that layer. This package depends on {@code im.redpanda.crypto} and the JDK only
 * (§8.1); the port implementations arrive through the {@link im.redpanda.crypto.AlgorithmProvider}
 * SPI, never by naming an adapter. {@code BoundedContextArchitectureTest} enforces that from step
 * 02 of T189 on (an explicit whitelist of JDK classes, the file output of {@code CryptoRegistry} as
 * its one exception), and that the SPI is known to the crypto packages only and loaded by {@code
 * Protocol23Suites} only.
 *
 * <p>Protocol code obtains its suite from {@link im.redpanda.crypto.suite.Protocol23Suites} and
 * reads everything else from the suite and its ports. It never touches {@code StandardSuites} or
 * names an algorithm or suite by number (§8.2).
 *
 * <p>{@link im.redpanda.crypto.suite.SignatureSet} is a named set of signature algorithms that
 * signs and verifies a composite {@link im.redpanda.crypto.SignatureBlock} (§2.4); the registry
 * holds the signature sets of §2.3 and the anchor sets of §3.1.
 *
 * <p>{@link im.redpanda.crypto.suite.CryptoRegistry} renders the registry into {@code
 * src/main/resources/crypto-registry.md} and {@code crypto-registry.json}.
 */
package im.redpanda.crypto.suite;
