# RP-MLKEM1024-X25519 test vectors

`vectors.json` holds the five known-answer vectors of the named hybrid KEM `RP-MLKEM1024-X25519`
(AlgId `0x0120`, SPEC-crypto-agility §2.4, §8.4). Copied unchanged (SHA-256
`541fcd15859a508e7aab4b0536181107a31be08ff6a5275e6b279f6207c5f44f`, 2026-12-21) from the
cross-language spike S1 (`combiner/vectors.json`): a Java composition over BouncyCastle 1.85 and a
Dart composition over `pqcrypto` and `package:cryptography` produced them byte-identically, and the
hash part was recomputed a third time in Python.

Top level: `kem` (name) and `label` (hex of ASCII `rp-MLKEM1024-X25519-UG-v1`). Per vector, all
hex:

| Field | Bytes | Meaning |
| --- | --- | --- |
| `seed` | 32 | Private key; `deriveKeyPair(seed, empty label)` |
| `m` | 32 | ML-KEM encapsulation randomness, the first 32-byte draw of `encapsulate` |
| `sk_e` | 32 | Ephemeral X25519 private key, the second 32-byte draw of `encapsulate` |
| `ek` | 1600 | Public key `ek_M ‖ ek_X` |
| `ek_x` | 32 | X25519 part of `ek` |
| `ct` | 1600 | Ciphertext `ct_M ‖ ct_X` |
| `ss_m`, `ss_x` | 32 each | ML-KEM and X25519 shared secrets |
| `ss` | 32 | `SHA3-256(ss_M ‖ ss_X ‖ ct_M ‖ ct_X ‖ ek_M ‖ ek_X ‖ Label)` |
| `ct_bad` | 1600 | `ct` with a modified `ct_M` |
| `ss_bad` | 32 | Secret of `ct_bad`: ML-KEM's implicit-rejection secret enters the hash |

Used by `BcMlKem1024X25519Test`. Test data only, not shipped in the node's jar.
