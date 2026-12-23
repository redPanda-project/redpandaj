/**
 * Identity anchor and key bundle (SPEC-crypto-agility §3.1, §3.2): the {@code identity_tlv} and its
 * fingerprint, the proof of work and the codec of {@code KeyBundle} and {@code SignedKeyBundle}.
 * Everything here is stateless and verifies no signature; the registry comes in as a parameter.
 *
 * <p>The package depends on {@code crypto}, {@code crypto.suite}, {@code crypto.proto} and the JDK
 * (§8.1), and on protobuf for its {@code ByteString} only.
 */
package im.redpanda.crypto.identity;
