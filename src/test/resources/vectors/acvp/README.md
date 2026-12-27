# NIST ACVP test vectors (ML-KEM-1024, ML-DSA-87, SLH-DSA-SHA2-256s)

Source: [usnistgov/ACVP-Server](https://github.com/usnistgov/ACVP-Server), commit
`c719d09ba78c58c8a2083f0967c23fafb2e088bc` (downloaded 2026-12-21), files
`gen-val/json-files/<dir>/internalProjection.json`. Only the test groups with
`"parameterSet": "ML-KEM-1024"` were kept (`jq '.testGroups |= map(select(.parameterSet=="ML-KEM-1024"))'`);
everything else is unchanged.

| File | Source directory | sha256 of the unfiltered source file | Groups kept | Used by |
| --- | --- | --- | --- | --- |
| `ML-KEM-keyGen-FIPS203-1024.json` | `ML-KEM-keyGen-FIPS203` | `1708c2d54d17a53577cd56694c002ef7a6687baaf05d567a077fee770a56d713` | tgId 3 (25 AFT) | `BcMlKem1024Test` |
| `ML-KEM-encapDecap-FIPS203-1024.json` | `ML-KEM-encapDecap-FIPS203` | `42d4cf0816c9998fd43259ffd28773944be096a94dff2140346fa3f6de75f055` | tgId 3 encapsulation (25), 6 decapsulation (10), 11 decapsulationKeyCheck (10), 12 encapsulationKeyCheck (10) | `BcMlKem1024Test` |

## ML-DSA-87 and SLH-DSA-SHA2-256s (added 2026-12-21)

Same source and commit (`c719d09ba78c58c8a2083f0967c23fafb2e088bc`, downloaded 2026-12-21), files
`gen-val/json-files/<dir>/internalProjection.json` (it carries the prompt and the expected results
in one file). Only groups with `"parameterSet": "ML-DSA-87"` or `"SLH-DSA-SHA2-256s"` were kept;
for sigGen and sigVer only the groups with `"signatureInterface": "external"` and
`"preHash": "pure"` (and `"externalMu": false` for ML-DSA), deterministic and hedged/randomized.
To keep the repository small, only the listed test cases (`tcId`) of these groups were kept,
among them one case with an empty context per group (the adapters sign and verify with an empty
context only); the cases themselves are unchanged. Filter: a short Python script equivalent to
`jq '.testGroups |= map(select(.tgId == G) | .tests |= map(select(.tcId | IN(...))))'`, output
re-indented with two spaces.

| File | Source directory | sha256 of the unfiltered source file | Groups and cases kept | Used by |
| --- | --- | --- | --- | --- |
| `ML-DSA-keyGen-FIPS204-87.json` | `ML-DSA-keyGen-FIPS204` | `d4f2771fcb883f8cb77503b6e10416b0e2d4f7c20f5cd4998fa387a3b8ac9c8c` | tgId 3: tcId 51-60 (10 of 25) | `BcMlDsa87Test` |
| `ML-DSA-sigGen-FIPS204-87.json` | `ML-DSA-sigGen-FIPS204` | `ba88872cab864233a00a440bd8702fc6592ab28c46f556d608c82e36a6b0d3b6` | tgId 5 deterministic: 65, 66, 70, 75 (4 of 15); tgId 17 hedged: 247, 248, 249, 251 (4 of 15) | `BcMlDsa87Test` |
| `ML-DSA-sigVer-FIPS204-87.json` | `ML-DSA-sigVer-FIPS204` | `4854f7925098fab1a5d934ad9d18c7173588257fded326749977630d5fe9173a` | tgId 5: 61, 63, 66, 70, 72, 74 (6 of 15) | `BcMlDsa87Test` |
| `SLH-DSA-keyGen-FIPS205-SHA2-256s.json` | `SLH-DSA-keyGen-FIPS205` | `37e3005b8c9592ea602157e46eb7d9cd17d95455b9c5fc0c1a1a4726609c8592` | tgId 9: all 10 | `BcSlhDsaSha2256sTest` |
| `SLH-DSA-sigGen-FIPS205-SHA2-256s.json` | `SLH-DSA-sigGen-FIPS205` | `88ebee9d9aa95a38cd4ecf6c0bb63668782c3af9a931acbcd6364f86e6693347` | tgId 23 deterministic: 195, 196 (2 of 7); tgId 59 randomized: 510, 513 (2 of 7) | `BcSlhDsaSha2256sTest` |
| `SLH-DSA-sigVer-FIPS205-SHA2-256s.json` | `SLH-DSA-sigVer-FIPS205` | `fc63f0985992bad1e68d24a74b3eec2b82199b4a94b06ba7195b61c44ec092d0` | tgId 23: 309, 310, 311, 316 (4 of 14) | `BcSlhDsaSha2256sTest` |

What runs through the adapters (exact counts in the javadoc of the two test classes):

- **ML-DSA-87:** the adapter signs no ACVP sigGen case: sigGen gives only the expanded `sk`, never
  the seed `ξ` the adapter holds. Every sigGen and sigVer case runs through BouncyCastle directly;
  the adapter verifies only the one empty-context signature of each sigGen group (tcId 66, 247,
  both valid) and the one empty-context sigVer case (tcId 72), which is **negative** (modified
  signature; the only valid sigVer case, tcId 63, has a context and runs through BouncyCastle).
  The adapter's signing is tied to NIST data indirectly: from the seeds of the 10 keyGen cases it
  signs (deterministic and hedged), and each signature equals BouncyCastle's with NIST's expanded
  `sk` of that keyGen case (`adapterSigningEqualsBouncyCastleWithTheNistExpandedKey`).
- **SLH-DSA-SHA2-256s:** the adapter's key is the first 96 bytes of the ACVP `sk`, so it signs the
  one empty-context case of each sigGen group (deterministic and randomized) and verifies it; the
  cases with a context run through BouncyCastle. The one empty-context sigVer case (tcId 316,
  modified R) is **negative**; the only valid sigVer case (tcId 309) has a context and runs through
  BouncyCastle.

## Source and license

Source: National Institute of Standards and Technology (NIST). License: the "License" section of
the repository's `README.md` (NIST software notice): NIST-developed software is provided as a public
service, may be used, copied, modified and distributed provided the notice is kept and NIST is
acknowledged as the source; software developed by NIST employees is not subject to copyright
protection within the United States (public domain). Modification by this project (2026-12-21):
filtered to the ML-KEM-1024 test groups as described above; no test case was altered.
The files are provided "AS IS" by NIST, are test data only and are not shipped in the node's jar.
