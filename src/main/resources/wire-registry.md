<!-- Redpanda wire registry - GENERATED FILE, do not edit by hand.
     Sources: im.redpanda.core.Command, im.redpanda.routing.FlaschenpostV2,
     im.redpanda.transport.v24.FrameTypeV24, im.redpanda.transport.v24.CommandV24,
     src/main/proto/*.proto
     Regenerate: mvn -q compile && java -cp target/classes im.redpanda.core.WireRegistry
     Verified by: im.redpanda.core.WireRegistryTest -->

## Top-level commands (`im.redpanda.core.Command`)

First byte of every frame on a peer connection.

| Constant | Dec | Hex |
| --- | ---: | --- |
| `REQUEST_PUBLIC_KEY` | 1 | `0x01` |
| `SEND_PUBLIC_KEY` | 2 | `0x02` |
| `ACTIVATE_ENCRYPTION` | 3 | `0x03` |
| `PING` | 5 | `0x05` |
| `PONG` | 6 | `0x06` |
| `REQUEST_PEERLIST` | 7 | `0x07` |
| `SEND_PEERLIST` | 8 | `0x08` |
| `UPDATE_REQUEST_TIMESTAMP` | 9 | `0x09` |
| `UPDATE_ANSWER_TIMESTAMP` | 10 | `0x0A` |
| `UPDATE_REQUEST_CONTENT` | 11 | `0x0B` |
| `UPDATE_ANSWER_CONTENT` | 12 | `0x0C` |
| `ANDROID_UPDATE_REQUEST_TIMESTAMP` | 13 | `0x0D` |
| `ANDROID_UPDATE_ANSWER_TIMESTAMP` | 14 | `0x0E` |
| `ANDROID_UPDATE_REQUEST_CONTENT` | 15 | `0x0F` |
| `ANDROID_UPDATE_ANSWER_CONTENT` | 16 | `0x10` |
| `UPDATE_V2_OFFER` | 17 | `0x11` |
| `UPDATE_V2_REQUEST` | 18 | `0x12` |
| `UPDATE_V2_ANSWER` | 19 | `0x13` |
| `KADEMLIA_STORE` | 120 | `0x78` |
| `KADEMLIA_GET` | 121 | `0x79` |
| `KADEMLIA_GET_ANSWER` | 122 | `0x7A` |
| `JOB_ACK` | 130 | `0x82` |
| `FLASCHENPOST_PUT` | 141 | `0x8D` |
| `FLASCHENPOST_V2` | 142 | `0x8E` |
| `OUTBOUND_REGISTER_OH_REQ` | 150 | `0x96` |
| `OUTBOUND_REGISTER_OH_RES` | 151 | `0x97` |
| `OUTBOUND_FETCH_REQ` | 152 | `0x98` |
| `OUTBOUND_FETCH_RES` | 153 | `0x99` |
| `OUTBOUND_REVOKE_OH_REQ` | 154 | `0x9A` |
| `OUTBOUND_REVOKE_OH_RES` | 155 | `0x9B` |
| `OUTBOUND_ACK_FETCH_REQ` | 156 | `0x9C` |
| `OUTBOUND_ACK_FETCH_RES` | 157 | `0x9D` |
| `FLASCHENPOST_PUT_RES` | 158 | `0x9E` |
| `OUTBOUND_SUBSCRIBE_REQ` | 159 | `0x9F` |
| `OUTBOUND_SUBSCRIBE_RES` | 160 | `0xA0` |
| `OUTBOUND_NOTIFY` | 161 | `0xA1` |

## Garlic layer commands (`im.redpanda.routing.FlaschenpostV2`)

First byte of a decrypted garlic layer, inside a `FLASCHENPOST_V2` (142) packet.

| Constant | Dec | Hex |
| --- | ---: | --- |
| `CMD_FORWARD` | 1 | `0x01` |
| `CMD_DELIVER` | 2 | `0x02` |
| `CMD_DELIVER_TAGGED` | 3 | `0x03` |
| `CMD_DELIVER_ACKED` | 4 | `0x04` |
| `CMD_RECORD_STORE` | 5 | `0x05` |
| `CMD_RECORD_LOOKUP` | 6 | `0x06` |

## Protocol 24 handshake types (`im.redpanda.transport.v24.FrameTypeV24`)

Type byte of a protocol-24 frame `u8(type) || u32(length) || body`; the types share
the u8 space of the top-level commands. `PING` and `PONG` keep their command bytes.

| Constant | Dec | Hex |
| --- | ---: | --- |
| `CLIENT_HELLO` | 32 | `0x20` |
| `SERVER_HELLO` | 33 | `0x21` |
| `POLICY_OFFER` | 34 | `0x22` |
| `IDENTITY` | 35 | `0x23` |
| `NEED_BUNDLE` | 36 | `0x24` |
| `VERIFY` | 37 | `0x25` |
| `FINISHED` | 38 | `0x26` |
| `ALERT` | 39 | `0x27` |

## Protocol 24 commands (`im.redpanda.transport.v24.CommandV24`)

Frames after the handshake. Limit: the largest `length` field, tag included; a
longer frame closes the connection. `N`: node to node, `C>`: light client to node,
`>C`: node to light client. A type from another direction is skipped like an
unknown one and gets the smaller of its limit and the unknown one. Unknown types are
skipped; their limit is 65536. Not on protocol 24: command bytes
1, 2, 3, 9, 10, 11, 12, 13, 14, 15, 16. They count as unknown types.
A sender does not send a frame above the limit of its type.

Types 32 to 39 are the handshake messages: after the handshake they close the
connection and are not skipped (except the one `NEED_BUNDLE` a dialer may still get
before the first traffic frame). `PING`, `PONG`, `REQUEST_PEERLIST` and
`POLICY_REQUEST` have an empty body: a `PING` or `PONG` with a body closes the
connection, the other two are then skipped and counted. Type 254 (`0xFE`) is
never assigned.

| Name | Byte | Limit | Directions |
| --- | --- | ---: | --- |
| `PING` | 5 (`0x05`) | 64 | N, C>, >C |
| `PONG` | 6 (`0x06`) | 64 | N, C>, >C |
| `REQUEST_PEERLIST` | 7 (`0x07`) | 64 | N, C> |
| `SEND_PEERLIST` | 8 (`0x08`) | 65536 | N, >C |
| `UPDATE_V2_OFFER` | 17 (`0x11`) | 65536 | N |
| `UPDATE_V2_REQUEST` | 18 (`0x12`) | 64 | N |
| `UPDATE_V2_ANSWER` | 19 (`0x13`) | 65536 | N |
| `KEY_BUNDLE_REQUEST` | 40 (`0x28`) | 1024 | N, C> |
| `KEY_BUNDLE_ANSWER` | 41 (`0x29`) | 65536 | N, >C |
| `POLICY_ANNOUNCE` | 42 (`0x2A`) | 64 | N, C>, >C |
| `POLICY_REQUEST` | 43 (`0x2B`) | 64 | N, C>, >C |
| `POLICY_ANSWER` | 44 (`0x2C`) | 49152 | N, C>, >C |
| `KADEMLIA_STORE` | 120 (`0x78`) | 65536 | N |
| `KADEMLIA_GET` | 121 (`0x79`) | 1024 | N |
| `KADEMLIA_GET_ANSWER` | 122 (`0x7A`) | 65536 | N |
| `JOB_ACK` | 130 (`0x82`) | 1024 | N |
| `FLASCHENPOST_PUT` | 141 (`0x8D`) | 73728 | N, C> |
| `FLASCHENPOST_V2` | 142 (`0x8E`) | 32768 | N, C> |
| `OUTBOUND_REGISTER_OH_REQ` | 150 (`0x96`) | 16384 | C> |
| `OUTBOUND_REGISTER_OH_RES` | 151 (`0x97`) | 1024 | >C |
| `OUTBOUND_FETCH_REQ` | 152 (`0x98`) | 16384 | C> |
| `OUTBOUND_FETCH_RES` | 153 (`0x99`) | 262144 | >C |
| `OUTBOUND_REVOKE_OH_REQ` | 154 (`0x9A`) | 16384 | C> |
| `OUTBOUND_REVOKE_OH_RES` | 155 (`0x9B`) | 1024 | >C |
| `OUTBOUND_ACK_FETCH_REQ` | 156 (`0x9C`) | 16384 | C> |
| `OUTBOUND_ACK_FETCH_RES` | 157 (`0x9D`) | 1024 | >C |
| `FLASCHENPOST_PUT_RES` | 158 (`0x9E`) | 1024 | >C |
| `OUTBOUND_SUBSCRIBE_REQ` | 159 (`0x9F`) | 16384 | C> |
| `OUTBOUND_SUBSCRIBE_RES` | 160 (`0xA0`) | 1024 | >C |
| `OUTBOUND_NOTIFY` | 161 (`0xA1`) | 1024 | >C |

## Protobuf definitions (`src/main/proto`)

| File | Kind | Name |
| --- | --- | --- |
| `commands.proto` | message | `KademliaIdProto` |
| `commands.proto` | message | `NodeIdProto` |
| `commands.proto` | message | `PeerInfoProto` |
| `commands.proto` | message | `SendPeerList` |
| `commands.proto` | message | `Ping` |
| `commands.proto` | message | `Pong` |
| `commands.proto` | message | `RequestPeerList` |
| `commands.proto` | message | `KademliaGet` |
| `commands.proto` | message | `KademliaGetAnswer` |
| `commands.proto` | message | `KademliaStore` |
| `commands.proto` | message | `DhtRecord` |
| `commands.proto` | message | `JobAck` |
| `commands.proto` | message | `FlaschenpostPut` |
| `commands.proto` | message | `PandaMessage` |
| `crypto.proto` | message | `TypedKey` |
| `crypto.proto` | message | `KeyBundle` |
| `crypto.proto` | message | `Signature` |
| `crypto.proto` | message | `SignatureBlock` |
| `crypto.proto` | message | `SignedKeyBundle` |
| `crypto.proto` | enum | `SuiteState` |
| `crypto.proto` | message | `SuiteRule` |
| `crypto.proto` | message | `SigSet` |
| `crypto.proto` | message | `CryptoPolicy` |
| `crypto.proto` | message | `SignedPolicy` |
| `crypto.proto` | message | `ClientHello` |
| `crypto.proto` | message | `ServerHello` |
| `crypto.proto` | message | `PolicyOffer` |
| `crypto.proto` | message | `Identity` |
| `crypto.proto` | message | `NeedBundle` |
| `crypto.proto` | message | `Verify` |
| `crypto.proto` | message | `Finished` |
| `crypto.proto` | message | `Alert` |
| `crypto.proto` | message | `KeyBundleRequest` |
| `crypto.proto` | message | `KeyBundleAnswer` |
| `crypto.proto` | message | `PolicyAnnounce` |
| `crypto.proto` | message | `PolicyAnswer` |
| `outbound.proto` | enum | `Status` |
| `outbound.proto` | message | `RegisterOhRequest` |
| `outbound.proto` | message | `RegisterOhResponse` |
| `outbound.proto` | message | `FetchRequest` |
| `outbound.proto` | message | `MailItem` |
| `outbound.proto` | message | `FetchResponse` |
| `outbound.proto` | message | `AckFetchRequest` |
| `outbound.proto` | message | `AckFetchResponse` |
| `outbound.proto` | message | `FlaschenpostPutResponse` |
| `outbound.proto` | message | `OhNodeRecord` |
| `outbound.proto` | message | `RoutingAck` |
| `outbound.proto` | message | `RevokeOhRequest` |
| `outbound.proto` | message | `RevokeOhResponse` |
| `outbound.proto` | message | `SubscribeRequest` |
| `outbound.proto` | message | `SubscribeResponse` |
| `outbound.proto` | message | `Notify` |
