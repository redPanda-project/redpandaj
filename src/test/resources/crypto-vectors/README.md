# Cross-language crypto vectors

Known-answer files of SPEC-crypto-agility §8.4 (T216). Java generates them through the production
BouncyCastle adapters; the Dart light client verifies the same files byte for byte. The path
`src/test/resources/crypto-vectors/` and the file names are fixed: the Dart side reads them from
here.

| File | Content |
| --- | --- |
| `kem-0x0120.json` | Hybrid KEM `RP-MLKEM1024-X25519` (AlgId `0x0120`, §2.4): the five S1 vectors plus three generated ones |
| `signature-block-S-H.json` | Composite signatures (`rp-sig-v1`) of set S-H: Ed25519 `0x0201` + ML-DSA-87 `0x0203` |
| `signature-block-S-C.json` | Composite signatures (`rp-sig-v1`) of set S-C: Ed25519 `0x0201` |

No SLH-DSA (anchor set) vectors: a signature is about 30 KB; the anchor set is not needed by the
light client today.

Test data only, not shipped in the node's jar.

## Format

JSON, UTF-8, two-space indentation, `\n` line ends, final newline. Every byte string is lower-case
hex without prefix; an empty byte string is `""`. AlgIds are four lower-case hex digits (`"0201"`).
Every file has `formatVersion: 1`; a reader must reject any other version.

### Input derivation

Every input that is not an S1 value is derived from a counter, so the files are reproducible
without any random source:

```
derive(file, field, index, length) = SHAKE256(ASCII("rp-crypto-vectors-v1/" + file + "/" + field + "/" + index), length)
```

`file` is the file name (e.g. `kem-0x0120.json`), `field` a name below, `index` a decimal integer
(the vector or case index), `length` the output length in bytes (`length = 0` gives `""`). The
string is also stored as `derivation` in each file.

### `kem-0x0120.json`

Top level: `kem` (name), `algId`, `label` (ASCII `rp-MLKEM1024-X25519-UG-v1`), `derivation`,
`ct_bad_flip` / `ct_bad_x_flip` (`{index, xor}`: which byte of `ct` is XORed with which mask), and
`vectors`. Per vector:

| Field | Bytes | Meaning |
| --- | --- | --- |
| `source` | – | `"S1"` (vectors 0–4, values identical to `../vectors/rp-mlkem1024-x25519/vectors.json`) or `"generated"` (vectors 5–7, generated index 0–2) |
| `seed` | 32 | Private key; `deriveKeyPair(seed, empty label)`, expanded with SHAKE256 to `d ‖ z ‖ sk_X` (§2.4). Generated: `derive(file, "seed", i, 32)` |
| `m` | 32 | ML-KEM encapsulation randomness, the first 32-byte draw of `encapsulate`. Generated: `derive(file, "m", i, 32)` |
| `sk_e` | 32 | Ephemeral X25519 private key, the second 32-byte draw. Generated: `derive(file, "sk_e", i, 32)` |
| `ek` | 1600 | Public key `ek_M ‖ ek_X` |
| `ct` | 1600 | Ciphertext `ct_M ‖ ct_X` |
| `ss` | 32 | `SHA3-256(ss_M ‖ ss_X ‖ ct_M ‖ ct_X ‖ ek_M ‖ ek_X ‖ label)` |
| `ct_bad` | 1600 | `ct` with byte 777 (inside `ct_M`) XOR `0x10` — the same flip as S1 |
| `ss_bad` | 32 | `decapsulate(seed, ct_bad)`: ML-KEM's implicit-rejection secret enters the hash; no error |
| `ct_bad_x` | 1600 | `ct` with byte 1568 (first byte of `ct_X`) XOR `0x01` |
| `ss_bad_x` | 32 | `decapsulate(seed, ct_bad_x)`: X25519 has no rejection, so decapsulation succeeds with another `ss_X` (and the changed `ct_X` enters the hash): a different secret, no error |

A verifier must: derive `ek` from `seed`; encapsulate with `m`, `sk_e` and get `ct`, `ss`;
decapsulate `ct`, `ct_bad`, `ct_bad_x` and get `ss`, `ss_bad`, `ss_bad_x` (all three distinct).

### `signature-block-S-*.json`

Top level: `set` (name), `encoding` (`rp-sig-v1`), `algIds` (the set's members, ascending),
`derivation`, `signing` (how the signatures were made), and `cases`. Per case:

| Field | Meaning |
| --- | --- |
| `name` | Case name |
| `valid` | Expected result of verifying `block` against `members[].publicKey`, `context`, `message` under this set |
| `reason` | Why (human-readable) |
| `context` | Context, 0–255 bytes (`derive(file, "context", i, n)`) |
| `message` | Message (`derive(file, "message", i, n)`) |
| `members` | One per set member, ascending: `algId`, `seed` (Ed25519: RFC 8032 32-byte secret, `derive(file, "ed25519-seed", i, 32)`; ML-DSA-87: FIPS 204 32-byte `ξ`, `derive(file, "ml-dsa-87-xi", i, 32)`), `publicKey` |
| `signedBytes` | `"rp-sig-v1" ‖ u8(len(context)) ‖ context ‖ u16(n) ‖ u16(algId_1) … u16(algId_n) ‖ message` (big-endian, the set's own id list), for this case's `context` and `message` |
| `block` | The signature block: entries `{algId, signature}` in ascending `algId` order |

Every member signs `signedBytes`. Ed25519 is pure RFC 8032 (no context). ML-DSA-87 is pure FIPS 204
ML-DSA with an empty FIPS 204 context string, signed **deterministically** with `rnd` = 32 zero
bytes so the files are reproducible. Production signs hedged (fresh `rnd`), so a node never
produces these exact ML-DSA signatures again; this does not matter for verification. Dart only
verifies these signatures; it need not reproduce them.

Cases (index `i` in file order): three valid ones (empty context and message; 16-byte context and
100-byte message; 255-byte context), then negative ones, each built from a valid signature of its
own keys, context and message:

- `missing-entry`: the entry of the highest member is dropped (S-C: empty block).
- `extra-foreign-entry`: a valid block plus an entry for an AlgId outside the set
  (`0210` in S-H, `0203` in S-C; 64 bytes `derive(file, "foreign", i, 64)`).
- `swapped-context`: the block was signed under `derive(file, "context", i, 16)`, the case
  presents `derive(file, "other-context", i, 16)`; `signedBytes` is for the presented context.
- `tampered-<algId>`: byte 0 of that member's signature XOR `0x01`.
- `cross-set-component`: the Ed25519 entry is a valid signature by the same key over the same
  context and message, but taken from a block of the other set (S-C resp. S-H; the other set's
  ML-DSA key, if any, is `derive(file, "other-set-xi", i, 32)`); it fails because the signed id
  list differs.

A verifier must reject a block whose AlgId list is not exactly the set's (missing or foreign
entry) before running any signature check, and require every member to verify.

## Regenerating

The files are written by `CrossLanguageVectorsTest`
(`src/test/java/im/redpanda/crypto/provider/bc/`). Normally it regenerates every file in memory and
fails if a committed file differs (drift check), and verifies every case through the production
adapters and `SignatureSet` (positive cases verify, negative cases are rejected). To rewrite the
files after an intended change, from the project root:

```
mvn -B test -Dtest=CrossLanguageVectorsTest -Dcrypto.vectors.write=true
mvn -B test -Dtest=CrossLanguageVectorsTest
```

The first run writes the files to `src/test/resources/crypto-vectors/` (its verification tests
still read the old copies on the classpath and may fail); the second run must be green. A changed
file is a cross-language change: the Dart verifier has to pass against it too.
