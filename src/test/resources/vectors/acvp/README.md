# NIST ACVP test vectors (ML-KEM-1024)

Source: [usnistgov/ACVP-Server](https://github.com/usnistgov/ACVP-Server), commit
`c719d09ba78c58c8a2083f0967c23fafb2e088bc` (downloaded 2026-12-21), files
`gen-val/json-files/<dir>/internalProjection.json`. Only the test groups with
`"parameterSet": "ML-KEM-1024"` were kept (`jq '.testGroups |= map(select(.parameterSet=="ML-KEM-1024"))'`);
everything else is unchanged.

| File | Source directory | sha256 of the unfiltered source file | Groups kept | Used by |
| --- | --- | --- | --- | --- |
| `ML-KEM-keyGen-FIPS203-1024.json` | `ML-KEM-keyGen-FIPS203` | `1708c2d54d17a53577cd56694c002ef7a6687baaf05d567a077fee770a56d713` | tgId 3 (25 AFT) | `BcMlKem1024Test` |
| `ML-KEM-encapDecap-FIPS203-1024.json` | `ML-KEM-encapDecap-FIPS203` | `42d4cf0816c9998fd43259ffd28773944be096a94dff2140346fa3f6de75f055` | tgId 3 encapsulation (25), 6 decapsulation (10), 11 decapsulationKeyCheck (10), 12 encapsulationKeyCheck (10) | `BcMlKem1024Test` |

Source: National Institute of Standards and Technology (NIST). License: the "License" section of
the repository's `README.md` (NIST software notice): NIST-developed software is provided as a public
service, may be used, copied, modified and distributed provided the notice is kept and NIST is
acknowledged as the source; software developed by NIST employees is not subject to copyright
protection within the United States (public domain). Modification by this project (2026-12-21):
filtered to the ML-KEM-1024 test groups as described above; no test case was altered.
The files are provided "AS IS" by NIST, are test data only and are not shipped in the node's jar.
