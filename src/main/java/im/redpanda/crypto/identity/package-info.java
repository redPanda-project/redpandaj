/**
 * Identity anchor and key bundle (SPEC-crypto-agility §3.1, §3.2): the {@code identity_tlv} and its
 * fingerprint, the proof of work, the codec of {@code KeyBundle} and {@code SignedKeyBundle} and
 * their verification ({@link im.redpanda.crypto.identity.BundleVerifier}) and the node's own anchor
 * and bundle ({@link im.redpanda.crypto.identity.OwnIdentity}). Also the direct identities of §3.3
 * ({@link im.redpanda.crypto.identity.DirectIdentity}, {@link
 * im.redpanda.crypto.identity.DirectSigner}). The registry, the clock, the policy and the stores
 * come in as parameters; the package touches no file.
 *
 * <p>The package depends on {@code crypto}, {@code crypto.suite}, {@code crypto.proto} and the JDK
 * (§8.1), and on protobuf for its {@code ByteString} only.
 */
package im.redpanda.crypto.identity;
