# Cross-language crypto vectors

Known-answer files of SPEC-crypto-agility §8.4 (T216). Java generates them through the production
BouncyCastle adapters; the Dart light client verifies the same files byte for byte. The path
`src/test/resources/crypto-vectors/` and the file names are fixed: the Dart side reads them from
here. The exception is `ed25519-verify-bc.json`, which comes from the app's repository (see
[below](#ed25519-verify-bcjson)).

| File | Content |
| --- | --- |
| `kem-0x0120.json` | Hybrid KEM `RP-MLKEM1024-X25519` (AlgId `0x0120`, §2.4): the five S1 vectors plus three generated ones, with intermediates, and 17 must-fail cases |
| `signature-block-S-H.json` | Composite signatures (`rp-sig-v1`) of set S-H: Ed25519 `0x0201` + ML-DSA-87 `0x0203` |
| `signature-block-S-C.json` | Composite signatures (`rp-sig-v1`) of set S-C: Ed25519 `0x0201` |
| `ed25519-verify-bc.json` | Reference verdicts of Ed25519 signature verification, shared with the app; not generated here |

No SLH-DSA (anchor set) vectors: a signature is about 30 KB; the anchor set is not needed by the
light client today.

Test data only, not shipped in the node's jar.

## `ed25519-verify-bc.json`

Reference verdicts of Ed25519 (`0x0201`) signature verification, shared with the app (T237). The
file is a byte-identical copy from the repository `redpanda-mobile`, directory
`packages/redpanda_light_client/test/crypto_core/vectors/bc/`; the scripts that write it
(`gen_ed25519_verify_cases.py` for the cases, `Ed25519Verdicts.java` for the verdicts) and how to
run them are there. It was made with BouncyCastle 1.85 (`producer`: `java-bc-1.85`). If the test
turns red after a BouncyCastle upgrade, do not just regenerate the file here: a changed verdict has
to be decided for node and app together. Then the file is regenerated in `redpanda-mobile` and
copied here again, with its new SHA-256 and counts.

SHA-256: `c0feb57aadc783e96af54087c6a811d77b93b524d8276c6a6fbb4088a6f17f7a`

JSON, UTF-8, one case per line: `{"producer": …, "cases": [ … ]}`. 4085 cases, 1330 accepted and
2755 rejected. It has no `formatVersion` and the format rules below do not apply to it.

| Field | Meaning |
| --- | --- |
| `kind` | What the case is about |
| `pk` | Public key, hex (32 bytes) |
| `msg` | Message, hex |
| `sig` | Signature, hex (64 bytes) |
| `valid` | Verdict. `false` also where the key is not taken as a key at all; the file does not distinguish the two |

`Ed25519VerifyVectorsTest` runs every case through `publicKey` and `verify` of the production
adapter and checks the SHA-256.

## Format

The generated files (all but `ed25519-verify-bc.json`):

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
`ct_bad_flip` / `ct_bad_x_flip` (`{index, xor}`: which byte of `ct` is XORed with which mask),
`vectors`, `errors_input` and `errors`. Per vector:

| Field | Bytes | Meaning |
| --- | --- | --- |
| `source` | – | `"S1"` (vectors 0–4, values identical to `../vectors/rp-mlkem1024-x25519/vectors.json`) or `"generated"` (vectors 5–7, generated index 0–2) |
| `seed` | 32 | Private key; `deriveKeyPair(seed, empty label)`, expanded with SHAKE256 to `d ‖ z ‖ sk_X` (§2.4). Generated: `derive(file, "seed", i, 32)` |
| `e` | 96 | `SHAKE256(seed, 96)` = `d (0:32) ‖ z (32:64) ‖ sk_X (64:96)`; `(ek_M, dk_M) = ML-KEM-1024.KeyGen_internal(d, z)` |
| `m` | 32 | ML-KEM encapsulation randomness, the first 32-byte draw of `encapsulate`. Generated: `derive(file, "m", i, 32)` |
| `sk_e` | 32 | Ephemeral X25519 private key, the second 32-byte draw. Generated: `derive(file, "sk_e", i, 32)` |
| `ek` | 1600 | Public key `ek_M ‖ ek_X` |
| `ek_x` | 32 | `ek_X = X25519(sk_X, 9)`, the last 32 bytes of `ek` |
| `ct` | 1600 | Ciphertext `ct_M ‖ ct_X`, `ct_X = X25519(sk_e, 9)` |
| `ss_m` | 32 | ML-KEM-1024 shared secret of `Encaps(ek_M)` with message `m` |
| `ss_x` | 32 | `X25519(sk_e, ek_X)` |
| `ss` | 32 | `SHA3-256(ss_M ‖ ss_X ‖ ct_M ‖ ct_X ‖ ek_M ‖ ek_X ‖ label)` |
| `ct_bad` | 1600 | `ct` with byte 777 (inside `ct_M`) XOR `0x10` — the same flip as S1 |
| `ss_bad` | 32 | `decapsulate(seed, ct_bad)`: ML-KEM's implicit-rejection secret enters the hash; no error |
| `ct_bad_x` | 1600 | `ct` with byte 1568 (first byte of `ct_X`) XOR `0x01` |
| `ss_bad_x` | 32 | `decapsulate(seed, ct_bad_x)`: the flipped `ct_X` is another valid point (not of small order), so decapsulation succeeds with another, non-zero `ss_X` (and the changed `ct_X` enters the hash): a different secret, no error |

For the five S1 vectors every field the S1 file has (`seed`, `m`, `sk_e`, `ek`, `ek_x`, `ct`,
`ss_m`, `ss_x`, `ss`, `ct_bad`, `ss_bad`) is identical to it; `e`, `ct_bad_x` and `ss_bad_x` are
added.

A verifier must: expand `seed` to `e` and derive `ek` (with `ek_x`); encapsulate with `m`, `sk_e`
and get `ct`, `ss_m`, `ss_x`, `ss`; decapsulate `ct`, `ct_bad`, `ct_bad_x` and get `ss`, `ss_bad`,
`ss_bad_x` (all three distinct).

#### Must-fail cases (`errors`)

Each case modifies `ek` or `ct` of one vector (`vector`, always 0 here) instead of repeating 1600
bytes. The input is

```
F      = vectors[vector][field]                      (1600 bytes; 0 <= offset <= len(F))
S      = F[offset + len(replace):]  if offset + len(replace) < len(F), else empty
input  = (F[0:offset] ‖ replace ‖ S)[0:length]        (length <= offset + len(replace) + len(S))
```

`S` is the bytes of `F` after the replaced range, empty if that range ends at or beyond the end of
`F`; no step relies on slice clamping (in the `*-1601` cases `offset` = 1600 and `replace` = `00`,
so `S` is empty and the input is `F ‖ 00`). `errors_input` states the same. `operation` is `encapsulate` (`field` = `ek`; encapsulate to
`input`, with the vector's `m`, `sk_e` as draws if the implementation gets that far) or
`decapsulate` (`field` = `ct`; decapsulate `input` with the vector's `seed`). `expect` is
`"error"`: the operation MUST fail and MUST NOT return any shared secret. `reason` states why:

| `name` | Input | Reason |
| --- | --- | --- |
| `encaps-ek-x-zero` | `ek_X` = 32 zero bytes | small-order point, `ss_X` all zero (§2.4, RFC 7748 §6.1) |
| `encaps-ek-x-order-8` | `ek_X` = `e0eb7a7c…5f49b800` | point of order 8, `ss_X` all zero |
| `encaps-ek-x-one` | `ek_X` = `0100…00` | u = 1, point of order 4, `ss_X` all zero |
| `encaps-ek-x-p-minus-1` | `ek_X` = `ecff…ff7f` | u = p − 1 = −1, point of order 4 (on the twist), `ss_X` all zero |
| `encaps-ek-x-p` | `ek_X` = `edff…ff7f` | u = p, non-canonical encoding of u = 0 (decoded modulo p), `ss_X` all zero |
| `encaps-ek-x-zero-high-bit` | `ek_X` = `00…0080` | u = 0 with bit 255 set (masked by RFC 7748), `ss_X` all zero |
| `encaps-ek-m-coefficient-q` | bytes 0–1 of `ek_M` set so that coefficient 0 of its first polynomial is 3329 (`ByteEncode_12`, 12-bit little-endian; the other nibble kept) | FIPS 203 §7.2 encapsulation key (modulus) check |
| `encaps-ek-1599` / `encaps-ek-1601` | `ek` truncated by one byte / one `00` byte appended | wrong length |
| `decaps-ct-x-zero` | `ct_X` = 32 zero bytes | small-order point, `ss_X` all zero |
| `decaps-ct-x-order-8` | `ct_X` = the order-8 point | `ss_X` all zero |
| `decaps-ct-x-one` / `-p-minus-1` / `-p` / `-zero-high-bit` | `ct_X` = the four encodings above | `ss_X` all zero |
| `decaps-ct-1599` / `decaps-ct-1601` | `ct` one byte short / long | wrong length |

The all-zero check is on the X25519 output, so it must catch every small-order point and every
encoding of one (non-canonical u ≥ p is reduced modulo p, bit 255 is masked), not a fixed list of
byte strings; the six encodings here (each checked in Java to give an all-zero `ss_X` for several
scalars) only probe that. All six give an all-zero output because the clamped scalar is a multiple
of 8, so none of them is a "non-zero but rejected" case. (Java: `encapsulate` throws `InvalidKeyException`, `decapsulate`
`GeneralSecurityException`; `publicKey(ek)` already rejects the wrong lengths and the modulus
failure, but accepts a small-order `ek_X`, which only `encapsulate` detects.)

### `signature-block-S-*.json`

Top level: `set` (name), `encoding` (`rp-sig-v1`), `algIds` (the set's members, ascending),
`derivation`, `signing` (how the signatures were made), and `cases`. Per case:

| Field | Meaning |
| --- | --- |
| `name` | Case name |
| `valid` | Expected result of verifying `block` against `members[].publicKey`, `context`, `message` under this set |
| `expect` | `"valid"` or one of two informative rejection categories: `"invalid"` (Java decodes it into a `SignatureBlock`, and `SignatureSet.verify` returns `false`) or `"malformed"` (Java cannot even build a `SignatureBlock` from the list: a duplicate AlgId or not strictly ascending). Normative for any verifier is only valid versus rejected; it need not reject in the same stage (see below) |
| `reason` | Why, precisely: which entry is wrong and that every other entry is valid over `signedBytes` (the Java test checks each claim) |
| `context` | Context, 0–255 bytes (`derive(file, "context", i, n)`) |
| `message` | Message (`derive(file, "message", i, n)`) |
| `members` | One per set member, ascending: `algId`, `seed` (Ed25519: RFC 8032 32-byte secret, `derive(file, "ed25519-seed", i, 32)`; ML-DSA-87: FIPS 204 32-byte `ξ`, `derive(file, "ml-dsa-87-xi", i, 32)`), `publicKey` |
| `signedBytes` | `"rp-sig-v1" ‖ u8(len(context)) ‖ context ‖ u16(n) ‖ u16(algId_1) … u16(algId_n) ‖ message` (big-endian, the set's own id list), for this case's `context` and `message` |
| `block` | The signature block exactly as presented: a raw, ordered list of entries `{algId, signature}`. Valid blocks are strictly ascending by `algId`; the `malformed` cases are not |
| `signedContext` | `swapped-context` only: the context the block was actually signed under |
| `otherSignedBytes` | `cross-set-component` only: the other set's signed bytes for this `context` and `message`; the `0201` entry is valid over these |

Every member signs `signedBytes`. Ed25519 is pure RFC 8032 (no context). ML-DSA-87 is pure FIPS 204
ML-DSA (the external `ML-DSA.Sign` / `ML-DSA.Verify`, not `HashML-DSA` and not `Sign_internal` /
`Verify_internal`) with an empty FIPS 204 context string: the message given to the internal
functions is `M' = 0x00 ‖ 0x00 ‖ signedBytes` (domain byte 0 for pure ML-DSA, then
`len(ctx)` = 0, then no context bytes). A Dart library that only exposes the internal variant
must be given `M'`, not `signedBytes`. It is signed **deterministically** with `rnd` = 32 zero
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
- `tampered-<algId>`: byte 0 of that member's signature XOR `0x01`; every other entry is valid.
- `cross-set-component`: the Ed25519 entry is a valid signature by the same key over the same
  context and message, but taken from a block of the other set (S-C resp. S-H; the other set's
  ML-DSA key, if any, is `derive(file, "other-set-xi", i, 32)`); it fails because the signed id
  list differs. It verifies over `otherSignedBytes`.
- `duplicate-entry` (`malformed`): the `0201` entry twice (the same valid signature), then the
  other entries: `[0201, 0201, 0203]` in S-H, `[0201, 0201]` in S-C.
- `duplicate-replaces-member` (`malformed`, S-H only): `[0201, 0201]`, both the same valid
  signature over `signedBytes` and no `0203` entry; see below.
- `unsorted-entries` (`malformed`, S-H only; S-C has a single member): `[0203, 0201]`, both valid
  signatures over `signedBytes`.
- `wrong-length-<algId>`: that member's valid signature followed by one `00` byte (65 instead of
  64 bytes for Ed25519, 4628 instead of 4627 for ML-DSA-87); every other entry is valid.

A verifier MUST reject a block, before running any signature check, if its entries for the set
are not exactly one per member (§2.4: "exactly one valid signature for every signing key", an entry
for any other AlgId "or two entries for one, is rejected before any verification"). That covers the
`missing-entry` and `extra-foreign-entry` cases (tagged `invalid` only because Java's
`SignatureBlock` accepts those lists and `SignatureSet.verify` rejects them, still before any
signature check) as well as `duplicate-entry` and `duplicate-replaces-member` (`[0201, 0201]` in
S-H: length n, every entry a valid signature, but no ML-DSA-87 entry; a check of only
`len(block) == n` plus a non-strict order check would accept this downgrade to Ed25519 alone). It
then requires every member to verify. It MUST process `block` as the ordered list it is and MUST
NOT sort, deduplicate or read the list into a map keyed by AlgId (where the last duplicate would
win). A list not in strictly ascending AlgId order MUST be rejected: §2.4 defines a block as a list
"in ascending AlgId order", and this project reads that as a requirement on received blocks
(Java's `SignatureBlock` refuses anything else), not only on blocks it produces. A signature of the
wrong length for its AlgId MUST be rejected; whether a decoder does that structurally or the
signature check returns `false` is up to the implementation. (Java: `new SignatureBlock(...)`
throws `IllegalArgumentException` for the `malformed` lists; `SignatureSet.verify` returns `false`
for every `invalid` case.)

## Regenerating

The generated files are written by `CrossLanguageVectorsTest`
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
