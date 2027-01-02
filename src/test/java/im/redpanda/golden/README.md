# Golden tests (`im.redpanda.golden`)

Byte-level pins of every cryptographic format of the node (protocol 23), generated from production
code identical to `main` at `0bcb045`. They are **frozen**: branches after `ms-ca-p1-00-golden`
must keep this package, `src/test/resources/golden/**`,
`src/test/resources/META-INF/services/org.junit.platform.engine.TestEngine` and the bridges listed
below unchanged. A red golden test means a changed byte (or a changed API below, see "frozen API").

- Fixed randomness without a production seam: `GoldenRandom` (test JCA provider, installed by
  `GoldenRandomBootstrapEngine` before any production class is loaded).
- Independent reference implementation on BouncyCastle/JDK primitives: `Reference` (never calls
  production code).
- Golden values: `GoldenFile`, one `src/test/resources/golden/<name>.golden` per file. Existing
  values are immutable; new values go into new files. Recording needs both
  `-Dredpanda.golden.regenerate=true` and `REDPANDA_GOLDEN_REGENERATE=yes-i-am-on-unchanged-main`
  and then fails on purpose:

  ```
  REDPANDA_GOLDEN_REGENERATE=yes-i-am-on-unchanged-main \
    mvn -o test -Dtest='im/redpanda/golden/**' -Dredpanda.golden.regenerate=true
  ```

  A full-class run fails if the file has keys no test reads any more.
- `SentrySeam` captures what reaches `Log.sentry(Throwable)` on the test thread.
- Values the tests compute themselves (with `Reference` or the JDK, not taken from production
  output) are labelled in the test source with an `NB:` comment; production bytes are checked
  against them right next to it:
  - `handshake-key-order.golden`: `*.key.*` (`Reference.hkdfSha256`) and
    `*.client-verify-key-is-the-smaller-one` (`Arrays.compareUnsigned`), `HandshakeGoldenTest`;
  - `update-signing.golden`: `key-file.base58` (`Reference.base58`), `UpdateSigningGoldenTest`;
  - `mailbox-auth.golden`: `*.signing-bytes` (the documented layout), `MailboxAuthGoldenTest`.

## What the golden tests cannot see

- `SentrySeam` sees only `Log.sentry(Throwable)`, and only on the thread that opened it (with
  Sentry off, that method logs through `Log`'s log4j logger at WARN). Invisible to it:
  `Log.sentry(String)` (returns without a trace while Sentry is off), a direct
  `io.sentry.Sentry.captureException` / `captureMessage`, a new logging helper that bypasses
  `Log.sentry(Throwable)`, and anything reported from another thread (selector, reader, executor
  threads). The quiet-drop pins therefore drive the code under test synchronously on the test
  thread (`HandshakeTestSupport` for the handshake handler). A later step that routes a quiet path
  to Sentry by one of those other ways stays green here; guarding that needs a rule outside this
  package (for example an ArchUnit rule that allows `io.sentry.*` only in `ops.Log`).

## JVM-wide state

`GarlicMessageGoldenTest` and `FlaschenpostGoldenTest` go through the node's static dedup stores
(`GMStoreManager`: seen garlic messages, seen flaschenpost-v2 packet ids) and the static
`ReverseGarlic.reflectionRateLimiter` (60 emissions, +1/s). Their results therefore depend on the
other classes of a reused Surefire fork, and a second run of the same class in one JVM fails
(every packet is a duplicate by then). Surefire runs each class once per fork, which is fine.

## Frozen API

Everything the golden package calls outside itself. It must exist with the same signature and
meaning on every later branch (checked by compiling and running this package on top of
`ms-ca-p1-07-enforce`). Protobuf messages are used through their generated builders/parsers only.

### Test bridges (same-package, frozen with the tests)

- `im.redpanda.transport.PeerTestSupport`: `initWriteBuffer(Peer, int)`, `writeBuffer(Peer)`
  (needs `Peer.writeBuffer` and `Peer.getWriteBuffer()`).
- `im.redpanda.updater.UpdaterTestSupport`: `trust(NodeId)` → `Session.awaitRestartTrigger(long)`,
  `close()` (needs `Updater.setPublicUpdaterKeyForTests(NodeId)`, `resetPublicUpdaterKeyForTests()`,
  `UpdateTransfer.updateTaskPool`, `SAME_THREAD_TASK_POOL`, `restartAction`).
- `im.redpanda.transport.HandshakeTestSupport`: `handleHandshakeEvent(ConnectionHandler,
  SelectionKey)` (needs the private `ConnectionHandler.handlePeerInHandshake(SelectionKey)`,
  reached by reflection — the only reflection of the package; used by `HandshakeWireGoldenTest`,
  `HandshakeReceiveGoldenTest` and `HandshakeQuietDropGoldenTest`).

### Production API

- `core.ServerContext`: `new ServerContext()`, `buildDefaultServerContext()`, `setPort(int)`,
  `setNodeId(NodeId)`, `getPeerList()` (`add`, `get(KademliaId)`, `size`), `setNodeStore`,
  `getNodeStore()`, `setOutboundService`, `getLocalSettings()`.
- `core.LocalSettings`: `load(int)`, `settingsFile(int)`, `tmpSettingsFile(int)`,
  `getUpdateTimestamp / getUpdateSignature / getUpdateAndroidTimestamp /
  getUpdateAndroidSignature`.
- `core.Command`: `FLASCHENPOST_PUT`, `FLASCHENPOST_V2`, `JOB_ACK`, `SEND_PEERLIST`,
  `REQUEST_PEERLIST`, `UPDATE_ANSWER_CONTENT`, `ANDROID_UPDATE_ANSWER_CONTENT`,
  `OUTBOUND_REGISTER_OH_RES`, `OUTBOUND_FETCH_RES`, `OUTBOUND_REVOKE_OH_RES`,
  `OUTBOUND_SUBSCRIBE_RES`, `OUTBOUND_ACK_FETCH_RES`.
- `identity.NodeId`: `fromSeed`, `importWithPrivate`, `importPublic`, `exportPublic`,
  `exportWithPrivate`, `getVerifyKeyBytes`, `getKademliaId`, `sign`, `verify`, `hasPrivate`,
  `hasKey`, `checkValid`, `generateWithSimpleKey`, `new NodeId()` (with
  `redpanda.hashcash.skip=false`), `equals`.
- `identity.KademliaId`: `new KademliaId()`, `new KademliaId(byte[])`, `getBytes()`.
- `transport.Peer`: `new Peer(String, int)`, `new Peer(String, int, NodeId)`, `setConnected`,
  `getNodeId`, `getIp`, `getPort`, `isConnected`.
- `transport.PeerInHandshake`: `new PeerInHandshake(String, SocketChannel)`, `new
  PeerInHandshake(String, Peer, SocketChannel)`, `setNodeId`, `setStatus`, `getStatus`, `setKey`,
  `getIdentity`, `getPort`, `getNodeId`, `getPeer`, `getEphemeralPublicFromUs`,
  `setEphemeralPublicFromThem`,
  `calculateSharedSecret(ServerContext) throws PeerProtocolException`, `activateEncryption`
  (`IllegalStateException` without keys), `isEncryptionActive`, `getPeerChiperStreams`.
- `transport.PeerChiperStreams`: `encrypt(ByteBuffer, ByteBuffer)`, `decrypt(ByteBuffer,
  ByteBuffer) throws PeerProtocolException`, `pendingDecryptBytes()`; `transport.PeerProtocolException`.
- `transport.ConnectionReaderThread`: `sendHandshake(ServerContext, PeerInHandshake)`,
  `parseHandshake(ServerContext, PeerInHandshake, ByteBuffer)`, `sendPublicKeyToPeer(ServerContext,
  PeerInHandshake)`.
- `transport.ConnectionHandler`: `new ConnectionHandler(ServerContext, boolean)`,
  `addPeerInHandshake(PeerInHandshake)`, `removePeerInHandshake(PeerInHandshake)`, the
  `peerInHandshakes` list of a handler; `transport.ByteBufferPool.init()`.
- `transport.InboundCommandProcessor`: `new InboundCommandProcessor(ServerContext)`,
  `parseCommand(byte, ByteBuffer, Peer)`.
- `routing`: `GMParser.parse(ServerContext, byte[])`, `GMContent.getContent()`, `new
  GarlicMessage(ServerContext, NodeId)`, `GarlicMessage.addGMContent / getContent / getGMContent /
  getDestination / isTargetedToUs`, `new GMAck(int)`, `GMAck.getAckid()`, `new
  PeerPerformanceTestGarlicMessageJob(ServerContext).calculateNestedGarlicMessages(List<Node>,
  int)`, `GarlicRouter.handle(ServerContext, byte[])`, `ReverseGarlic.sendTaggedPayload(ServerContext,
  ReturnPath, byte[])`.
- `routing.graph`: `new Node(ServerContext, NodeId)`, `NodeStore.buildWithMemoryCacheOnly`,
  `NodeStore.close()`.
- `dht`: `new KadContent(long, byte[], byte[])`, `new KadContent(long, byte[], byte[], byte[])`,
  `signWith(NodeId)`, `verify()`, `getSignature / getContent / getPubkey / getTimestamp / getId`,
  `KadContent.createKademliaId(long, byte[])`; `ChannelDht.deriveRecordNodeId /
  rendezvousKademliaId / buildRecordContent / validateRecord / isValidRecord / extractNewest /
  RECORD_SIZE_BYTES / RecordValidation`; `new KademliaCommandHandler(ServerContext)
  .handleKademliaStore(Peer, byte[])`.
- `mailbox`: `OhId.fromBytes`, `new ReturnPath(OhId, byte[], List<Hop>)`, `new
  ReturnPath.Hop(KademliaId, byte[])`, `ReturnPath.serialize()`, `OhDht.deriveAnnounceNodeId /
  announceKademliaId / buildAnnounceContent / extractValidRecord / RECORD_SIZE_BYTES`, `new
  OutboundAuth()`, `OutboundAuth.verify(byte[] authKey, byte[], byte[], long, OhId, byte[])`,
  `OutboundAuth.AuthResult`, `new OutboundService(OutboundStore, KademliaId)`, `handleRegister /
  handleFetch / handleRevoke / handleSubscribe / handleAckFetch(Peer, request)`, `depositMessage(OhId, byte[])`,
  `OutboundService.DepositResult`, `OutboundStore.inMemory / handles / mailbox`,
  `OutboundHandleStore.put`, `new OutboundHandleStore.HandleRecord(byte[], long, long)` and its
  six-argument form with the owner signature,
  `OutboundMailboxStore.fetchMessages(OhId, int)`.
- `updater`: `Updater.MIN_UPDATE_TIMESTAMP_MS`, `Updater.getPublicUpdaterKey()`,
  `Updater.main(String[])` (by class name in a child JVM).
- `ops.Log`: `sentry(Throwable)`, `sentryAllowed`, its log4j logger name (`Log.class.getName()`)
  and that `sentry(Throwable)` logs through it at WARN when Sentry is off.
- Protobuf: `im.redpanda.proto.{FlaschenpostPut, JobAck, KademliaStore, NodeIdProto,
  PeerInfoProto, SendPeerList}`, `im.redpanda.outbound.v1.{MailItem, RoutingAck, OhNodeRecord,
  Status, RegisterOh*, Fetch*, RevokeOh*, Subscribe*, AckFetch*}`.
- System properties: `redpanda.hashcash.skip`, `redpanda.update.install.path`,
  `redpanda.update.jar.path`, `redpanda.update.apk.path`, `redpanda.updater.signing.key.path`,
  `redpanda.android.apk.source`.
