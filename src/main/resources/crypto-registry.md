<!-- Redpanda crypto registry - GENERATED FILE, do not edit by hand.
     Source: im.redpanda.crypto.suite.StandardSuites
     Regenerate: mvn -q -DskipTests package && java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry
     Verified by: im.redpanda.crypto.suite.CryptoRegistryTest
     Published rows: src/main/resources/crypto-registry-published.txt (append-only, by hand)
     Machine-readable twin: crypto-registry.json (format version 2) -->

## Notes

- Registry phase 2: the suites L-P23, O-C1, E-C1 and the signature scheme are what the node runs today under protocol 23 (MS-CA phase 1, crypto core). The protocol-24 suites L-H1, L-H2, O-C2, the protocol-24 signature sets and the anchor sets in values (MS-CA phase 2) are registered but unused until protocol 24; the algorithms they need are rows of the algorithm table. Further post-quantum and drill rows arrive with their phases.
- Key agreement of every DH row is a raw Diffie-Hellman whose shared secret always goes through the suite's KDF: algorithm 0x0181 X25519 Diffie-Hellman (raw, RFC 7748). Key agreement of every KEM row is a KEM whose shared secret always goes through the suite's KDF: algorithm 0x0120 RP-MLKEM1024-X25519 (named hybrid KEM, ML-KEM-1024 + raw X25519). The X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped.
- The signature scheme S-C is one algorithm producing raw signatures over the message as given (protocol 23). The composite signature prefix "rp-sig-v1" of SPEC-crypto-agility 2.4 is not applied to it; the signature sets and anchor sets in values use it.
- The node does not run end-to-end crypto itself; E-C1 is listed because the registry is shared with the clients.
- Ids are unsigned 16-bit numbers written as 0xNNNN (four upper-case hex digits). The high byte of a suite id is the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.
- All lengths and sizes are in bytes. Algorithm lengths are read from the port implementations, not written down in the registry.
- Suite ids 0xFF00-0xFFFF are test-only; production registries reject them and they never appear in this file.
- The LINK row 0x0100 L-P23 is the link of protocol 23 (raw X25519) and is removed with protocol 23 at the flag day. L-C1 (0x0101) and L-C2 (0x0102) are reserved ids in SPEC-crypto-agility 2.3 and are not shipped; protocol 24 uses 0x0111 L-H1, 0x0112 L-H2 over the KEM of the key agreement note, registered but unused until protocol 24. A registry id is never redefined.
- Algorithms are addressed by the pair (id, role), suites by id. Algorithm ids and suite ids are separate namespaces, so one number can name both: 0x0201 is Ed25519 (RFC 8032) in the algorithm table and O-C1 in the suite table.
- The prose fields notes, purpose and usedFor are informative; a mirror of this registry must not compare them.
- Values (JSON values, format 2) hold registry values that are not rows: limits, lifetimes, signatureSets, anchorSets, fixedPurpose, rootProfiles. Keys are lower camel case, algorithm ids are 0xNNNN strings. Integers in limits are counts, bytes or bits and in lifetimes seconds, as the name says. A name with Max is an inclusive upper bound, and a name that starts with node is the node's default for its own stores, not a rule both sides must share. A mirror compares values exactly and fails on an unknown key; a new key inside values does not raise formatVersion but needs a mirror sync.
- values.signatureSets (protocol 24, SPEC-crypto-agility 2.3) and values.anchorSets (3.1) map a set name to its algorithm ids, ascending. Every member signs with the encoding rp-sig-v1 of SPEC-crypto-agility 2.4: "rp-sig-v1" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ... u16(alg_id_n) || message, with the set's complete id list; a signature block holds exactly one signature per member. Set names are a namespace of their own, apart from the signature scheme: the signature set S-C (rp-sig-v1) is not the signature scheme S-C (raw).
- Identity key bundles (SPEC-crypto-agility 3.2), the limits and lifetimes whose names contain bundle, Bundle or pow: powNonceBytes is an exact length and powLeadingZeroBits the least number of zero bits. A bundle has at least one sig key, and its seq and not_after are 1 to 2^63-1. A receiver rejects it once now >= not_after, and accepts a not_after up to and including now + bundleMaxLifetimeSeconds + bundleNotAfterToleranceSeconds. bundleRenewAfterSeconds is a rule for the issuer of a bundle only; no receiver checks it.
- values.rootProfiles (SPEC-crypto-agility 7) maps the name of a root profile to its id, its algorithm ids and its use. Ids 1..0x7FFF are the rotation, 0x8000..0xFFFF are testnet profiles, every other value is invalid. Every member signs a crypto policy over "rp-policy-v1" || policy bytes, without the id list and context of rp-sig-v1. The values.limits whose names contain policy or Policy are the limits of a signed policy; policyMaxSigSetAlgorithms bounds both the algorithms of one node signature set and the entries of root_sigs. None of these limits is ever lowered below a published value, and a published root profile id is never redefined.
- Protocol 24 handshake (SPEC-crypto-agility 4.1, 4.2), the limits and lifetimes whose names start with handshake: handshakeIdentityMaxBytes, handshakeVerifyMaxBytes, handshakeOfferMaxBytes (PolicyOffer) and handshakeAlertMaxBytes are the largest length field of a frame of that message, handshakeMessageMaxBytes that of every other handshake message; length counts the body as sent, with the tag if it is encrypted. handshakeEarlyFramesMaxBytes bounds the traffic frames a dialer sends before it has opened the first traffic frame of the node; this binds nodes and light clients that dial. Each traffic frame counts as its 5-byte header plus its length (tag included), so the largest single one has a length of the value minus 5. The Identity with the bundle that answers NeedBundle is no traffic frame and does not count. A node holds such frames unopened until it has verified the dialer and closes the connection if they exceed the value. handshakeDeadlineSeconds runs from the moment the dialer starts to connect, at the node from accepting the connection. It ends when the peer's Verify has verified; a node that waits for a bundle is still inside it. At the node, for a light client, it ends when the client's Finished is accepted. A dialing node keeps it until it has opened the first traffic frame of the node. A connection that is still inside the deadline when it passes is closed. None of the handshake limits is ever lowered below a published value, and the deadline is never shortened.
- Key bundle exchange (protocol 24, SPEC-crypto-agility 3.2): bundleFetchesPerConnectionAndDay is the most key bundles a node hands out on one connection within a day. A day is a period of 24 h counted from the establishment of the connection; the count starts again with each period. An answer with an empty bundle hands out none and does not count; above the value every answer of that period is such an empty one. A light client asks for no further bundle once it has received that many in a period. The value is never lowered below a published one.
- DHT records (protocol 24, SPEC-crypto-agility 3.3): the content of a channel record is exactly dhtChannelRecordBytes long, that of a mailbox announce record exactly dhtMailboxRecordBytes.

## Algorithms

| AlgId | Algorithm | Role | Lengths (bytes) |
| --- | --- | --- | --- |
| `0x0120` | RP-MLKEM1024-X25519 (named hybrid KEM, ML-KEM-1024 + raw X25519) | KEM | publicKey 1600, privateKey 32, seed 32, ciphertext 1600, sharedSecret 32 |
| `0x0181` | X25519 Diffie-Hellman (raw, RFC 7748) | DH | publicKey 32, privateKey 32, seed 32, sharedSecret 32 |
| `0x0201` | Ed25519 (RFC 8032) | SIG | publicKey 32, privateKey 32, seed 32, signature 64 |
| `0x0203` | ML-DSA-87 (FIPS 204) | SIG | publicKey 2592, privateKey 32, seed 32, signature 4627 |
| `0x0210` | SLH-DSA-SHA2-256s (FIPS 205) | SIG | publicKey 64, privateKey 96, seed 96, signature 29792 |
| `0x0301` | AES-256-GCM | AEAD | key 32, nonce 12, tag 16 |
| `0x0302` | ChaCha20-Poly1305 (RFC 8439) | AEAD | key 32, nonce 12, tag 16 |
| `0x0401` | HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash) | KDF | hash 32, maxExpand 8160 |
| `0x0402` | HKDF-SHA-512 (RFC 5869; SHA-512 is the suite's hash) | KDF | hash 64, maxExpand 16320 |
| `0x0501` | SHA-256 (FIPS 180-4) | HASH | hash 32 |
| `0x0502` | SHA-512 (FIPS 180-4) | HASH | hash 64 |

## Suites

| SuiteId | Name | Layer | Key agreement | AEAD | KDF / hash | Sizes (bytes) | Purpose |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `0x0100` | L-P23 | LINK | DH `0x0181` | `0x0301` | `0x0401` | - | Protocol 23 link; removed with protocol 23 at the flag day |
| `0x0111` | L-H1 | LINK | KEM `0x0120` | `0x0301` | `0x0402` | - | Standard; PREFERRED at the flag day (D7) |
| `0x0112` | L-H2 | LINK | KEM `0x0120` | `0x0302` | `0x0402` | - | Second hybrid, way out of an AES-256-GCM break, drill suite; ACTIVE at the flag day |
| `0x0201` | O-C1 | ONION | DH `0x0181` | `0x0301` | `0x0401` | cellSize 2048 | Today's layers, cell 2048 B |
| `0x0202` | O-C2 | ONION | DH `0x0181` | `0x0302` | `0x0402` | cellSize 2048 | Drill suite, cell 2048 B |
| `0x0301` | E-C1 | E2E | DH `0x0181` | `0x0301` | `0x0401` | - | Today's ratchet and group crypto |

## Signature schemes

| Name | Algorithms | Signature encoding | Used for |
| --- | --- | --- | --- |
| S-C | `0x0201` | raw | Usage under protocol 23: node identity records, DHT record signers, mailbox auth, group members and channel auth keys (clients), update signature. With protocol 24 node identities move to S-H and the update signature to the root profile (spec section 7) |

## Values

- limits: signedKeyBundleMaxBytes 57344, powNonceBytes 8, powLeadingZeroBits 8, bundleMaxKemKeys 8, bundleMaxSigKeys 8, bundleMaxAnchorSigs 8, bundleMaxSuites 16, nodeBundleCacheMaxEntries 256, nodeBundleTombstoneMaxEntries 65536, nodeBundleNegativeCacheMaxEntries 4096, signedPolicyMaxBytes 40960, policyMaxRules 64, policyMaxSigSets 8, policyMaxSigSetAlgorithms 8, handshakeIdentityMaxBytes 65536, handshakeVerifyMaxBytes 65536, handshakeOfferMaxBytes 49152, handshakeAlertMaxBytes 49152, handshakeMessageMaxBytes 4096, handshakeEarlyFramesMaxBytes 65536, bundleFetchesPerConnectionAndDay 256, dhtChannelRecordBytes 1024, dhtMailboxRecordBytes 256
- lifetimes: bundleMaxLifetimeSeconds 2592000, bundleNotAfterToleranceSeconds 86400, bundleRenewAfterSeconds 1296000, nodeBundleNegativeCacheSeconds 600, handshakeDeadlineSeconds 10, returnPathMaxLifetimeSeconds 86400
- signatureSets: S-C [`0x0201`], S-H [`0x0201` `0x0203`]
- anchorSets: anchor-node-v1 [`0x0201` `0x0203` `0x0210`]
- fixedPurpose: fingerprint `0x0501`, proofOfWork `0x0501`, negativeCache `0x0501`, updateDigest `0x0502`, nodeSeedExpansion `0x0501`
- rootProfiles: root-v1 {id `0x0001`, algorithms [`0x0201` `0x0210`], use `rotation`}, root-testnet {id `0x8001`, algorithms [`0x0201` `0x0210`], use `testnet`}
