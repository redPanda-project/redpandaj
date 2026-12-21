<!-- Redpanda crypto registry - GENERATED FILE, do not edit by hand.
     Source: im.redpanda.crypto.suite.StandardSuites
     Regenerate: mvn -q -DskipTests package && java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry
     Verified by: im.redpanda.crypto.suite.CryptoRegistryTest
     Published rows: src/main/resources/crypto-registry-published.txt (append-only, by hand)
     Machine-readable twin: crypto-registry.json (format version 2) -->

## Notes

- Registry phase 1: the suites and the signature scheme are exactly what the node ships today under protocol 23 (MS-CA phase 1, crypto core); the phase becomes 2 when the protocol-24 suite rows arrive. The protocol-24 signature sets and the anchor sets in values (MS-CA phase 2) are registered but not yet used; the algorithms they need are rows of the algorithm table. Further post-quantum and drill rows arrive with their phases.
- Key agreement of every suite is a raw Diffie-Hellman whose shared secret always goes through the suite's KDF: algorithm 0x0181 X25519 Diffie-Hellman (raw, RFC 7748). No suite uses a KEM yet (format 2 has the role KEM for the protocol-24 rows); in particular the X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped.
- The signature scheme S-C is one algorithm producing raw signatures over the message as given (protocol 23). The composite signature prefix "rp-sig-v1" of SPEC-crypto-agility 2.4 is not applied to it; the signature sets and anchor sets in values use it.
- The node does not run end-to-end crypto itself; E-C1 is listed because the registry is shared with the clients.
- Ids are unsigned 16-bit numbers written as 0xNNNN (four upper-case hex digits). The high byte of a suite id is the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.
- All lengths and sizes are in bytes. Algorithm lengths are read from the port implementations, not written down in the registry.
- Suite ids 0xFF00-0xFFFF are test-only; production registries reject them and they never appear in this file.
- The LINK row 0x0100 L-P23 is the link of protocol 23 (raw X25519) and is removed with protocol 23 at the flag day. L-C1 (0x0101) and L-C2 (0x0102) are reserved ids in SPEC-crypto-agility 2.3 and are not shipped; protocol 24 uses L-H1 (0x0111) and L-H2 (0x0112) over the named hybrid KEM RP-MLKEM1024-X25519 (algorithm 0x0120), which arrive with phase 2. A registry id is never redefined.
- Algorithms are addressed by the pair (id, role), suites by id. Algorithm ids and suite ids are separate namespaces, so one number can name both: 0x0201 is Ed25519 (RFC 8032) in the algorithm table and O-C1 in the suite table.
- The prose fields notes, purpose and usedFor are informative; a mirror of this registry must not compare them.
- Values (JSON values, format 2) hold registry values that are not rows: limits, lifetimes, signatureSets, anchorSets, fixedPurpose. Keys are lower camel case, integers are bytes or seconds, algorithm ids are 0xNNNN strings. A mirror compares values exactly and fails on an unknown key; a new key inside values does not raise formatVersion but needs a mirror sync.
- values.signatureSets (protocol 24, SPEC-crypto-agility 2.3) and values.anchorSets (3.1) map a set name to its algorithm ids, ascending. Every member signs with the encoding rp-sig-v1 of SPEC-crypto-agility 2.4: "rp-sig-v1" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ... u16(alg_id_n) || message, with the set's complete id list; a signature block holds exactly one signature per member. Set names are a namespace of their own, apart from the signature scheme: the signature set S-C (rp-sig-v1) is not the signature scheme S-C (raw).

## Algorithms

| AlgId | Algorithm | Role | Lengths (bytes) |
| --- | --- | --- | --- |
| `0x0181` | X25519 Diffie-Hellman (raw, RFC 7748) | DH | publicKey 32, privateKey 32, seed 32, sharedSecret 32 |
| `0x0201` | Ed25519 (RFC 8032) | SIG | publicKey 32, privateKey 32, seed 32, signature 64 |
| `0x0203` | ML-DSA-87 (FIPS 204) | SIG | publicKey 2592, privateKey 32, seed 32, signature 4627 |
| `0x0210` | SLH-DSA-SHA2-256s (FIPS 205) | SIG | publicKey 64, privateKey 96, seed 96, signature 29792 |
| `0x0301` | AES-256-GCM | AEAD | key 32, nonce 12, tag 16 |
| `0x0401` | HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash) | KDF | hash 32, maxExpand 8160 |
| `0x0501` | SHA-256 (FIPS 180-4) | HASH | hash 32 |
| `0x0502` | SHA-512 (FIPS 180-4) | HASH | hash 64 |

## Suites

| SuiteId | Name | Layer | Key agreement | AEAD | KDF / hash | Sizes (bytes) | Purpose |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `0x0100` | L-P23 | LINK | DH `0x0181` | `0x0301` | `0x0401` | - | Protocol 23 link; removed with protocol 23 at the flag day |
| `0x0201` | O-C1 | ONION | DH `0x0181` | `0x0301` | `0x0401` | cellSize 2048 | Today's layers, cell 2048 B |
| `0x0301` | E-C1 | E2E | DH `0x0181` | `0x0301` | `0x0401` | - | Today's ratchet and group crypto |

## Signature schemes

| Name | Algorithms | Signature encoding | Used for |
| --- | --- | --- | --- |
| S-C | `0x0201` | raw | Usage under protocol 23: node identity records, DHT record signers, mailbox auth, group members and channel auth keys (clients), update signature. With protocol 24 node identities move to S-H and the update signature to the root profile (spec section 7) |

## Values

- limits: none yet
- lifetimes: none yet
- signatureSets: S-C [`0x0201`], S-H [`0x0201` `0x0203`]
- anchorSets: anchor-node-v1 [`0x0201` `0x0203` `0x0210`]
- fixedPurpose: fingerprint `0x0501`, proofOfWork `0x0501`, negativeCache `0x0501`, updateDigest `0x0502`, nodeSeedExpansion `0x0501`
