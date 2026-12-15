/**
 * MS-CA crypto core: one port per cryptographic role ({@link im.redpanda.crypto.Kem}, {@link
 * im.redpanda.crypto.DiffieHellman}, {@link im.redpanda.crypto.Signer}, {@link
 * im.redpanda.crypto.Verifier}, {@link im.redpanda.crypto.Aead}, {@link im.redpanda.crypto.Kdf}),
 * the opaque identifiers {@link im.redpanda.crypto.AlgId} and {@link im.redpanda.crypto.SuiteId},
 * and the key handles.
 *
 * <p>This package depends on the JDK only (SPEC-crypto-agility §8.1). Libraries are reached through
 * adapters in {@code im.redpanda.crypto.provider.bc}, which are found through the {@link
 * im.redpanda.crypto.AlgorithmProvider} SPI; protocol code depends on the ports and never on an
 * adapter or an algorithm constant. {@code BoundedContextArchitectureTest} enforces the §8.1
 * dependency table of the crypto packages (this package: an explicit whitelist of JDK classes, no
 * library, no reflection, no randomness) from step 01 of T189 on; the open/closed rules of §8.2 and
 * "BouncyCastle and {@code javax.crypto} nowhere else" for the rest of the node follow in step 07.
 *
 * <p><b>Failure signalling, the same for every port.</b>
 *
 * <ul>
 *   <li>A key the algorithm cannot use — handle of another algorithm, wrong length, malformed or
 *       degenerate encoding — is a checked {@link java.security.InvalidKeyException}. Packet
 *       parsing paths already drop the packet on {@link java.security.GeneralSecurityException}.
 *   <li>{@link im.redpanda.crypto.Aead#open} signals a failed authentication with {@link
 *       im.redpanda.crypto.AeadAuthenticationException}.
 *   <li>{@link im.redpanda.crypto.Verifier#verify} never throws for bad keys or signatures; it
 *       returns {@code false}.
 *   <li>{@code null} arguments (where not documented as allowed) and out-of-range lengths requested
 *       by the caller are programming errors: {@link java.lang.NullPointerException} / {@link
 *       java.lang.IllegalArgumentException}.
 * </ul>
 *
 * <p>All port implementations must be stateless and safe for concurrent use.
 */
package im.redpanda.crypto;
