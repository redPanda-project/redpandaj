/**
 * Identity anchor and key bundle (SPEC-crypto-agility §3.1, §3.2): the {@code identity_tlv} and its
 * fingerprint, the proof of work, the codec of {@code KeyBundle} and {@code SignedKeyBundle} and
 * their verification. Only {@link im.redpanda.crypto.identity.BundleVerifier} verifies signatures
 * and holds state, in memory; the registry, the clock and the policy come in as parameters.
 *
 * <p>The package depends on {@code crypto}, {@code crypto.suite}, {@code crypto.proto} and the JDK
 * (§8.1), and on protobuf for its {@code ByteString} only.
 */
package im.redpanda.crypto.identity;
