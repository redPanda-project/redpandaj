package im.redpanda.mailbox;

import static im.redpanda.testutil.VectorInputs.hex;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.DirectIdentity;
import im.redpanda.crypto.identity.DirectSigner;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RegisterOhResponse;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.RevokeOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.outbound.v1.SubscribeResponse;
import im.redpanda.testutil.VectorInputs;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/**
 * {@code mailbox-auth-v24.json}: the five signed mailbox requests of protocol 24 and requests a
 * node refuses. The generator builds the signed bytes from the inputs as outbound.proto says; the
 * file is judged by the {@link OutboundService}, with the clock and the host fingerprint of the
 * file.
 */
class MailboxAuthVectorsTest {

  private static final VectorInputs INPUTS = new VectorInputs("mailbox-auth-v24.json");
  private static final SuiteRegistry REGISTRY = Protocol24Suites.registry();
  private static final long NOW = 1_800_000_000_000L;
  private static final long WINDOW = 5 * 60 * 1000;
  private static final List<String> REQUESTS =
      List.of("register", "fetch", "subscribe", "ack", "revoke");

  @Test
  void theCommittedFileMatchesTheGenerator() throws Exception {
    INPUTS.checkOrWrite(generate());
  }

  // ---- generator

  private static final class Owner {
    final DirectSigner signer;
    final byte[] tlv;
    final OhId ohId;

    Owner(int index) {
      signer = DirectSigner.fromSeed(REGISTRY, INPUTS.derive("seed", index, 32));
      tlv = signer.identity().tlv();
      ohId = OhId.derivedFrom(tlv);
    }
  }

  private static final Owner OWNER = new Owner(0);
  private static final Owner STRANGER = new Owner(1);
  private static final byte[] HOST = INPUTS.derive("host", 0, 32);
  private static final byte[] OTHER_HOST = INPUTS.derive("host", 1, 32);

  /** What is signed and what is sent; a negative case changes one of the two. */
  private static final class Draft {
    final String request;
    DirectSigner signer = OWNER.signer;
    String context;
    byte[] tlv = OWNER.tlv;
    byte[] host = HOST;
    OhId signedOhId = OWNER.ohId;
    OhId ohId = OWNER.ohId;
    long signedTimestamp = NOW;
    long timestamp = NOW;
    byte[] signedNonce;
    byte[] nonce;
    List<TypedKey> keys = OWNER.signer.identity().toProto();
    long expires = NOW + 3_600_000;
    long signedExpires = expires;
    int limit = 10;
    long cursor = 1;
    long acked = 1;

    Draft(String request) {
      this.request = request;
      context = "mailbox " + request;
      nonce = INPUTS.derive("nonce", REQUESTS.indexOf(request), 16);
      signedNonce = nonce;
    }

    byte[] fields() {
      return switch (request) {
        case "register" -> ByteBuffer.allocate(8).putLong(signedExpires).array();
        case "fetch" -> ByteBuffer.allocate(12).putInt(10).putLong(1).array();
        case "ack" -> ByteBuffer.allocate(8).putLong(1).array();
        default -> new byte[0];
      };
    }

    byte[] message() {
      byte[] fields = fields();
      ByteBuffer message =
          ByteBuffer.allocate(
              2 + tlv.length + host.length + 20 + 8 + 1 + signedNonce.length + fields.length);
      message.putShort((short) tlv.length).put(tlv).put(host).put(signedOhId.toBytes());
      message.putLong(signedTimestamp).put((byte) signedNonce.length).put(signedNonce).put(fields);
      return message.array();
    }

    SignatureBlock signature() {
      return CryptoProtoCodec.toProto(
          signer.sign(context.getBytes(StandardCharsets.US_ASCII), message()));
    }

    Message build(SignatureBlock signature) {
      ByteString id = ohId.toByteString();
      ByteString sent = ByteString.copyFrom(nonce);
      return switch (request) {
        case "register" ->
            RegisterOhRequest.newBuilder()
                .setOhId(id)
                .addAllAuthKeys(keys)
                .setRequestedExpiresAt(expires)
                .setTimestampMs(timestamp)
                .setNonce(sent)
                .setAuthSignature(signature)
                .build();
        case "fetch" ->
            FetchRequest.newBuilder()
                .setOhId(id)
                .setLimit(limit)
                .setCursor(cursor)
                .setTimestampMs(timestamp)
                .setNonce(sent)
                .setAuthSignature(signature)
                .build();
        case "ack" ->
            AckFetchRequest.newBuilder()
                .setOhId(id)
                .setAckedSequenceId(acked)
                .setTimestampMs(timestamp)
                .setNonce(sent)
                .setAuthSignature(signature)
                .build();
        case "revoke" ->
            RevokeOhRequest.newBuilder()
                .setOhId(id)
                .setTimestampMs(timestamp)
                .setNonce(sent)
                .setAuthSignature(signature)
                .build();
        default ->
            SubscribeRequest.newBuilder()
                .setOhId(id)
                .setTimestampMs(timestamp)
                .setNonce(sent)
                .setAuthSignature(signature)
                .build();
      };
    }

    Message build() {
      return build(signature());
    }
  }

  private static JsonObject generate() throws Exception {
    JsonObject root = INPUTS.root();
    root.addProperty("note", "Test keys only. Times are Unix milliseconds.");
    root.addProperty("now", NOW);
    root.addProperty("hostFingerprint", hex(HOST));
    JsonObject identity = new JsonObject();
    identity.addProperty("seed", hex(INPUTS.derive("seed", 0, 32)));
    identity.addProperty(
        "publicKey", hex(OWNER.signer.identity().toProto().get(0).getKey().toByteArray()));
    identity.addProperty("tlv", hex(OWNER.tlv));
    identity.addProperty("signerId", hex(OWNER.signer.identity().signerId()));
    identity.addProperty("ohId", hex(OWNER.ohId.toBytes()));
    root.add("identity", identity);

    JsonArray requests = new JsonArray();
    for (String name : REQUESTS) {
      Draft draft = new Draft(name);
      JsonObject entry = new JsonObject();
      entry.addProperty("request", name);
      entry.addProperty("context", draft.context);
      entry.addProperty("timestampMs", draft.timestamp);
      entry.addProperty("nonce", hex(draft.nonce));
      entry.addProperty("fields", hex(draft.fields()));
      entry.addProperty("message", hex(draft.message()));
      entry.addProperty("authSignature", hex(draft.signature().toByteArray()));
      entry.addProperty("protobuf", hex(draft.build().toByteArray()));
      requests.add(entry);
    }
    root.add("requests", requests);

    JsonArray negative = new JsonArray();
    for (String name : REQUESTS) {
      shared(negative, name);
    }
    fields(negative);
    keySets(negative);
    signatureBlocks(negative);
    root.add("negative", negative);
    return root;
  }

  private static void add(
      JsonArray cases, String name, String request, Status expect, Message protobuf) {
    JsonObject entry = new JsonObject();
    entry.addProperty("name", request + "-" + name);
    entry.addProperty("request", request);
    entry.addProperty("expect", expect.name());
    entry.addProperty("protobuf", hex(protobuf.toByteArray()));
    cases.add(entry);
  }

  /** The cases every one of the five requests has. */
  private static void shared(JsonArray cases, String name) throws Exception {
    boolean register = name.equals("register");
    Status invalid = Status.INVALID_SIGNATURE;

    add(cases, "protocol23Signature", name, register ? Status.BAD_REQUEST : invalid, old(name));

    Draft draft = new Draft(name);
    draft.host = OTHER_HOST;
    add(cases, "signedForAnotherHost", name, invalid, draft.build());

    draft = new Draft(name);
    draft.context = "mailbox " + REQUESTS.get((REQUESTS.indexOf(name) + 1) % REQUESTS.size());
    add(cases, "contextOfAnotherRequest", name, invalid, draft.build());

    draft = new Draft(name);
    draft.signer = STRANGER.signer;
    add(cases, "signedByAnotherKey", name, invalid, draft.build());

    draft = new Draft(name);
    draft.tlv = Arrays.copyOf(draft.tlv, draft.tlv.length + 1);
    add(cases, "trailingByteInTheSignedKeySet", name, invalid, draft.build());

    draft = new Draft(name);
    draft.ohId = STRANGER.ohId;
    add(
        cases,
        "wrongOhId",
        name,
        register ? Status.OH_ID_MISMATCH : Status.NOT_FOUND,
        draft.build());

    draft = new Draft(name);
    draft.signedOhId = STRANGER.ohId;
    add(cases, "signedForAnotherOhId", name, invalid, draft.build());

    draft = new Draft(name);
    draft.timestamp++;
    add(cases, "changedTimestamp", name, invalid, draft.build());

    draft = new Draft(name);
    draft.nonce = INPUTS.derive("otherNonce", 0, 16);
    add(cases, "changedNonce", name, invalid, draft.build());

    draft = new Draft(name);
    draft.timestamp = NOW - WINDOW - 1;
    draft.signedTimestamp = draft.timestamp;
    add(cases, "tooOld", name, Status.INVALID_TIMESTAMP, draft.build());

    draft = new Draft(name);
    draft.timestamp = NOW + WINDOW + 1;
    draft.signedTimestamp = draft.timestamp;
    add(cases, "tooFarAhead", name, Status.INVALID_TIMESTAMP, draft.build());

    draft = new Draft(name);
    SignatureBlock signature = draft.signature();
    ByteString bytes = signature.getSigs(0).getSig();
    Signature shortened =
        signature.getSigs(0).toBuilder().setSig(bytes.substring(0, bytes.size() - 1)).build();
    add(
        cases,
        "truncatedSignature",
        name,
        invalid,
        draft.build(signature.toBuilder().setSigs(0, shortened).build()));
    add(cases, "noSignature", name, invalid, draft.build(SignatureBlock.getDefaultInstance()));
  }

  /** The request as protocol 23 makes it: key and signature in the old fields only. */
  private static Message old(String name) throws Exception {
    Draft draft = new Draft(name);
    Message built = draft.build();
    Message.Builder builder = built.toBuilder();
    var fields = built.getDescriptorForType();
    builder.clearField(fields.findFieldByName("auth_signature"));
    if (name.equals("register")) {
      builder.clearField(fields.findFieldByName("auth_keys"));
      builder.setField(fields.findFieldByName("oh_auth_public_key"), draft.keys.get(0).getKey());
    }
    builder.setField(fields.findFieldByName("signature"), draft.signature().getSigs(0).getSig());
    return builder.build();
  }

  /** A changed field of each request that has one of its own. */
  private static void fields(JsonArray cases) {
    Draft draft = new Draft("register");
    draft.expires++;
    add(cases, "changedExpiry", "register", Status.INVALID_SIGNATURE, draft.build());
    draft = new Draft("fetch");
    draft.limit++;
    add(cases, "changedLimit", "fetch", Status.INVALID_SIGNATURE, draft.build());
    draft = new Draft("fetch");
    draft.cursor++;
    add(cases, "changedCursor", "fetch", Status.INVALID_SIGNATURE, draft.build());
    draft = new Draft("ack");
    draft.acked++;
    add(cases, "changedSequence", "ack", Status.INVALID_SIGNATURE, draft.build());
  }

  /** Key sets that are no direct identity; only register carries one. */
  private static void keySets(JsonArray cases) {
    TypedKey key = OWNER.signer.identity().toProto().get(0);
    TypedKey unknown = key.toBuilder().setAlgId(0x02ff).build();
    TypedKey second = key.toBuilder().setAlgId(0x0203).build();
    ByteString bytes = key.getKey();
    // the encoding of y = p, which is not canonical
    byte[] noPoint = new byte[32];
    Arrays.fill(noPoint, (byte) 0xff);
    noPoint[0] = (byte) 0xed;
    noPoint[31] = 0x7f;

    keySet(cases, "noKey", List.of());
    keySet(cases, "duplicateKey", List.of(key, key));
    keySet(cases, "unorderedKeys", List.of(second, key));
    keySet(cases, "additionalKey", List.of(key, second));
    keySet(cases, "unknownAlgorithm", List.of(unknown));
    keySet(
        cases,
        "keyWithTrailingByte",
        List.of(withKey(key, bytes.concat(ByteString.copyFrom(new byte[1])))));
    keySet(cases, "shortKey", List.of(withKey(key, bytes.substring(0, bytes.size() - 1))));
    keySet(cases, "invalidPublicKey", List.of(withKey(key, ByteString.copyFrom(noPoint))));
  }

  private static TypedKey withKey(TypedKey key, ByteString bytes) {
    return key.toBuilder().setKey(bytes).build();
  }

  private static void keySet(JsonArray cases, String name, List<TypedKey> keys) {
    Draft draft = new Draft("register");
    draft.keys = keys;
    add(cases, name, "register", Status.BAD_REQUEST, draft.build());
  }

  /** Signature blocks a receiver refuses although they hold the valid signature. */
  private static void signatureBlocks(JsonArray cases) {
    Draft draft = new Draft("register");
    SignatureBlock good = draft.signature();
    Signature one = good.getSigs(0);
    block(cases, "duplicateSignature", draft, good.toBuilder().addSigs(one).build());
    block(
        cases,
        "additionalSignature",
        draft,
        good.toBuilder().addSigs(one.toBuilder().setAlgId(0x0203)).build());
    block(
        cases,
        "signatureOfUnknownAlgorithm",
        draft,
        good.toBuilder().setSigs(0, one.toBuilder().setAlgId(0x02ff)).build());
  }

  private static void block(JsonArray cases, String name, Draft draft, SignatureBlock block) {
    add(cases, name, "register", Status.INVALID_SIGNATURE, draft.build(block));
  }

  // ---- judged by the service

  /** A node at the clock and with the fingerprint of a file, over an empty store. */
  private static final class Host implements AutoCloseable {
    private final OutboundStore store = OutboundStore.inMemory();
    private final OutboundService service;
    private final Peer peer = new Peer("127.0.0.1", 12345);

    Host(JsonObject file) throws ReflectiveOperationException {
      ServerContext node = ServerContext.buildDefaultServerContext();
      node.setProtocol24(true);
      node.setSuiteRegistry(REGISTRY);
      service = new OutboundService(store, node);
      byte[] fingerprint = hex(file, "hostFingerprint");
      long now = file.get("now").getAsLong();
      set(
          get(service, "requests"),
          "hostFingerprint",
          (Supplier<Optional<byte[]>>) () -> Optional.of(fingerprint));
      ((OutboundAuth) get(service, "auth")).wallClockMs = () -> now;
      PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
      PeerTestSupport.writeBuffer(peer).clear();
      peer.setConnected(true);
    }

    private static Object get(Object target, String name) throws ReflectiveOperationException {
      Field field = target.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(target);
    }

    private static void set(Object target, String name, Object value)
        throws ReflectiveOperationException {
      Field field = target.getClass().getDeclaredField(name);
      field.setAccessible(true);
      field.set(target, value);
    }

    Status send(String request, byte[] protobuf) throws InvalidProtocolBufferException {
      switch (request) {
        case "register" -> {
          service.handleRegister(peer, RegisterOhRequest.parseFrom(protobuf));
          return RegisterOhResponse.parseFrom(answer(Command.OUTBOUND_REGISTER_OH_RES)).getStatus();
        }
        case "fetch" -> {
          service.handleFetch(peer, FetchRequest.parseFrom(protobuf));
          return FetchResponse.parseFrom(answer(Command.OUTBOUND_FETCH_RES)).getStatus();
        }
        case "ack" -> {
          service.handleAckFetch(peer, AckFetchRequest.parseFrom(protobuf));
          return AckFetchResponse.parseFrom(answer(Command.OUTBOUND_ACK_FETCH_RES)).getStatus();
        }
        case "revoke" -> {
          service.handleRevoke(peer, RevokeOhRequest.parseFrom(protobuf));
          return RevokeOhResponse.parseFrom(answer(Command.OUTBOUND_REVOKE_OH_RES)).getStatus();
        }
        case "subscribe" -> {
          service.handleSubscribe(peer, SubscribeRequest.parseFrom(protobuf));
          return SubscribeResponse.parseFrom(answer(Command.OUTBOUND_SUBSCRIBE_RES)).getStatus();
        }
        default -> throw new AssertionError("unknown request " + request);
      }
    }

    private byte[] answer(byte command) {
      long deadline = System.nanoTime() + 10_000_000_000L;
      while (service.openAnswerLanes() > 0) {
        assertThat(System.nanoTime()).as("an answer").isLessThan(deadline);
        Thread.onSpinWait();
      }
      ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
      buffer.flip();
      assertThat(buffer.get()).isEqualTo(command);
      byte[] body = new byte[buffer.getInt()];
      buffer.get(body);
      buffer.compact();
      return body;
    }

    @Override
    public void close() {
      store.close();
    }
  }

  private static JsonObject request(JsonObject file, String name) {
    for (JsonElement element : file.getAsJsonArray("requests")) {
      if (element.getAsJsonObject().get("request").getAsString().equals(name)) {
        return element.getAsJsonObject();
      }
    }
    throw new AssertionError("no request " + name);
  }

  @Test
  void theServiceAcceptsEveryRequest() throws Exception {
    for (JsonObject file : INPUTS.committedFiles()) {
      byte[] tlv = hex(file.getAsJsonObject("identity"), "tlv");
      DirectIdentity owner = DirectIdentity.fromTlv(REGISTRY, tlv);
      assertThat(owner.signerId()).isEqualTo(hex(file.getAsJsonObject("identity"), "signerId"));
      assertThat(OhId.derivedFrom(tlv).toBytes())
          .isEqualTo(hex(file.getAsJsonObject("identity"), "ohId"));
      try (Host host = new Host(file)) {
        for (String name : REQUESTS) {
          JsonObject entry = request(file, name);
          assertThat(
                  owner.verify(
                      entry.get("context").getAsString().getBytes(StandardCharsets.US_ASCII),
                      hex(entry, "message"),
                      CryptoProtoCodec.fromProto(
                          SignatureBlock.parseFrom(hex(entry, "authSignature")))))
              .as(name)
              .isTrue();
          assertThat(host.send(name, hex(entry, "protobuf"))).as(name).isEqualTo(Status.OK);
        }
      }
    }
  }

  @Test
  void theServiceAnswersEveryRefusedRequestAsTheFileSays() throws Exception {
    for (JsonObject file : INPUTS.committedFiles()) {
      // the Java file has them, see the drift check; one made elsewhere may do without
      JsonArray cases = file.has("negative") ? file.getAsJsonArray("negative") : new JsonArray();
      for (JsonElement element : cases) {
        JsonObject refused = element.getAsJsonObject();
        String name = refused.get("request").getAsString();
        try (Host host = new Host(file)) {
          if (!name.equals("register")) {
            assertThat(host.send("register", hex(request(file, "register"), "protobuf")))
                .isEqualTo(Status.OK);
          }
          assertThat(host.send(name, hex(refused, "protobuf")))
              .as(refused.get("name").getAsString())
              .isEqualTo(Status.valueOf(refused.get("expect").getAsString()));
        }
      }
    }
  }

  @Test
  void theFileNamesEveryRequestOnce() throws IOException {
    for (JsonObject file : INPUTS.committedFiles()) {
      assertThat(file.getAsJsonArray("requests"))
          .extracting(entry -> entry.getAsJsonObject().get("request").getAsString())
          .containsExactlyElementsOf(REQUESTS);
    }
  }
}
