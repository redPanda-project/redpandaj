# Recipes

"nothing" means that no test or compiler warns.

## New setting

1. Value and `parseX` method in `src/main/java/im/redpanda/ops/Settings.java`: system property `redpanda.x`,
   environment variable `REDPANDA_X`, the property wins, blank means default, a wrong value is reported
   (nothing).
2. Test the parser, as `src/test/java/im/redpanda/ops/SettingsHiddenTest.java` does (nothing).
3. `App` hands the value to `ServerContext`; other code reads it there (nothing, except in the crypto
   packages, where `BoundedContextArchitectureTest` forbids reading properties).
4. Only for protocol 24? Then it must have no effect with the switch off (nothing).
5. Describe it in `docs/configuration.md` (nothing).

## New file the node stores

1. A class of its own; the file is in `data/` and carries the port in its name, as
   `src/main/java/im/redpanda/core/PolicyFile.java` does (nothing).
2. JSON with `StateFormat.document` and `StateFormat.parse`, never Java serialization (nothing).
3. Write with `StateFormat.writeOwnerOnly` (owner only, needed for private keys) or
   `StateFormat.writeAtomically` (nothing).
4. Decide what an unreadable file means: a cache starts empty (`KeyBundleCacheFile`), keys are kept and
   reported, never replaced (`IdentityAnchorFile`). Test both the round trip and the broken file (nothing).
5. Who writes it, and does it have to happen at shutdown? See `ops/driver/SaveJobs` and `Server.shutdown`
   (nothing).
6. Keys or counters that must not go back: add it to [never-copy-or-turn-back.md](never-copy-or-turn-back.md)
   (nothing).

## New field in a `.proto`

1. Add it in `src/main/proto/` with a number never used in that message; `mvn compile` or `tool/t` generates
   the code (`protoc` rejects a number which is in use
   or `reserved`, nothing notices a reused one which was only removed).
2. A new top-level message or enum also changes `wire-registry.md`: regenerate it, see `AGENTS.md`
   (`WireRegistryTest`). A new field does not.
3. In `crypto.proto` the fields of the key, signature and policy messages are pinned: extend
   `theSchemaIsPinned` (`CryptoProtoCodecTest`).
4. Write and read it. Old peers skip it, so its absence needs a meaning (nothing).
5. In a signed request: it is only signed if you add it to the signed bytes (nothing).
6. The app: run `sync_protos.sh` and `generate_protos.sh` from the tool folder of `redpanda-mobile`. After the
   merge here, its CI is red on every PR until that is done.
