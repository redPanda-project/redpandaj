<!-- Redpanda crypto registry - GENERATED FILE, do not edit by hand.
     Source: im.redpanda.crypto.suite.StandardSuites
     Regenerate: mvn -q -DskipTests package && java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry
     Verified by: im.redpanda.crypto.suite.CryptoRegistryTest
     Machine-readable twin: crypto-registry.json (format version 1) -->

## Notes

- MS-CA phase 1 (crypto core): this registry lists exactly what the node ships today under protocol 23. Reserved, drill and post-quantum rows arrive with their phases.
- Key agreement of every suite is a raw Diffie-Hellman whose shared secret always goes through the suite's KDF: algorithm 0x0181 X25519 Diffie-Hellman (raw, RFC 7748). No suite uses a KEM; in particular the X25519 DHKEM (0x0101 in SPEC-crypto-agility 2.2) is not shipped.
- The signature scheme S-C is one algorithm producing raw signatures over the message as given. The composite signature prefix "rp-sig-v1" of SPEC-crypto-agility 2.4 is not applied in phase 1.
- The node does not run end-to-end crypto itself; E-C1 is listed because the registry is shared with the clients.
- Ids are unsigned 16-bit numbers written as 0xNNNN (four upper-case hex digits). The high byte of a suite id is the layer: 0x01 LINK, 0x02 ONION, 0x03 E2E.
- All lengths and sizes are in bytes. Algorithm lengths are read from the port implementations, not written down in the registry.
- Suite ids 0xFF00-0xFFFF are test-only; production registries reject them and they never appear in this file.

## Algorithms

| AlgId | Algorithm | Role | Lengths (bytes) |
| --- | --- | --- | --- |
| `0x0181` | X25519 Diffie-Hellman (raw, RFC 7748) | DH | publicKey 32, privateKey 32, seed 32, sharedSecret 32 |
| `0x0201` | Ed25519 (RFC 8032) | SIG | publicKey 32, privateKey 32, seed 32, signature 64 |
| `0x0301` | AES-256-GCM | AEAD | key 32, nonce 12, tag 16 |
| `0x0401` | HKDF-SHA-256 (RFC 5869; SHA-256 is the suite's hash) | KDF | hash 32, maxExpand 8160 |

## Suites

| SuiteId | Name | Layer | Key agreement | AEAD | KDF / hash | Sizes (bytes) | Purpose |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `0x0101` | L-C1 | LINK | DH `0x0181` | `0x0301` | `0x0401` | - | Today's protocol-23 handshake |
| `0x0201` | O-C1 | ONION | DH `0x0181` | `0x0301` | `0x0401` | cellSize 2048 | Today's layers, cell 2048 B |
| `0x0301` | E-C1 | E2E | DH `0x0181` | `0x0301` | `0x0401` | - | Today's ratchet and group crypto |

## Signature schemes

| Name | Algorithms | Signature encoding | Used for |
| --- | --- | --- | --- |
| S-C | `0x0201` | raw | Node identity records, DHT record signers, mailbox auth, group members and channel auth keys (clients), update signature (interim; the root gets its own profile, spec section 7) |
