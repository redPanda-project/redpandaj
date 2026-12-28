package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import im.redpanda.crypto.AeadAuthenticationException;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.OnionSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.crypto.suite.TestSuites;
import im.redpanda.dht.ChannelDht;
import im.redpanda.dht.KadContent;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhId;
import im.redpanda.mailbox.ReturnPath;
import im.redpanda.mailbox.ReturnPathV24;
import im.redpanda.proto.KademliaStore;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import org.bouncycastle.crypto.digests.SHAKEDigest;
import org.junit.jupiter.api.Test;

/**
 * The onion vectors of protocol 24, {@code crypto-vectors/onion-v24.json} (format and regeneration:
 * the {@code README.md} there).
 *
 * <p>The generator assembles the packets itself from the documented layout and fixed inputs, as the
 * production code draws ephemeral keys, nonces and padding at random. The committed file has to
 * equal what the generator makes, and the production code has to read every packet, open every
 * layer, rebuild what a relay sends on, and refuse every negative case.
 */
class OnionVectorsV24Test {

  private static final String FILE = "onion-v24.json";
  private static final Path SOURCE = Path.of("src", "test", "resources", "crypto-vectors", FILE);
  private static final String PREFIX = "rp-crypto-vectors-v1/" + FILE + "/";

  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().create();

  /** The clock of the return path cases, Unix seconds. */
  private static final long NOW = 1_800_000_000L;

  private static final SuiteRegistry SUITES = TestSuites.standardRegistry();
  private static final List<SuiteId> IDS = List.of(SuiteId.of(0x0201), SuiteId.of(0x0202));

  /** A, B and C carry the packet, B, A and S the answer. */
  private static final List<String> NODES = List.of("S", "A", "B", "C");

  @Test
  void theCommittedFileMatchesTheGenerator() throws Exception {
    String generated = generate();
    if (Boolean.getBoolean("crypto.vectors.write")) {
      Files.writeString(SOURCE, generated);
    } else {
      assertThat(committed())
          .as(FILE + " drifted from its generator; see crypto-vectors/README.md")
          .isEqualTo(generated);
    }
  }

  @Test
  void theProductionCodePeelsEveryPacket() throws Exception {
    JsonArray suites = file().getAsJsonArray("suites");
    assertThat(suites).hasSize(IDS.size());
    for (JsonElement element : suites) {
      JsonObject root = element.getAsJsonObject();
      OnionSuite suite = suite(root.get("suite").getAsString());
      for (JsonElement flow : root.getAsJsonArray("flows")) {
        peel(suite, root, flow.getAsJsonObject());
      }
    }
  }

  private static void peel(OnionSuite suite, JsonObject root, JsonObject flow) throws Exception {
    JsonArray packets = flow.getAsJsonArray("packets");
    assertThat(packets).hasSize(3);
    for (int i = 0; i < packets.size(); i++) {
      JsonObject step = packets.get(i).getAsJsonObject();
      byte[] bytes = hex(step, "packet");
      assertThat(bytes).hasSize(suite.cellSize());
      var parsed = (OnionPacketV24.Readable) OnionPacketV24.parse(SUITES, bytes);
      OnionPacketV24 packet = parsed.packet();
      JsonObject hop = node(root, step.get("hop").getAsString());
      assertThat(packet.getSuite()).isSameAs(suite);
      assertThat(packet.getPacketId()).isEqualTo(step.get("packetId").getAsInt());
      assertThat(packet.getNextHop().getBytes()).isEqualTo(hex(hop, "id"));
      byte[] plaintext = packet.decryptLayer(privateKey(suite, hop));
      assertThat(plaintext).isEqualTo(hex(step, "plaintext"));
      if (i + 1 == packets.size()) {
        continue;
      }
      assertThat(plaintext[0]).isEqualTo(FlaschenpostV2.CMD_FORWARD);
      ByteBuffer layer = ByteBuffer.wrap(plaintext, 1, plaintext.length - 1);
      KademliaId next = KademliaId.fromBuffer(layer);
      byte[] body = new byte[layer.remaining()];
      layer.get(body);
      assertThat(ReverseGarlic.forwardLayer(next, body)).isEqualTo(plaintext);
      JsonObject following = packets.get(i + 1).getAsJsonObject();
      byte[] rebuilt =
          OnionPacketV24.buildPacket(suite, following.get("packetId").getAsInt(), next, body);
      int used = suite.cellSize() - hex(following, "padding").length;
      assertThat(Arrays.copyOf(rebuilt, used))
          .isEqualTo(Arrays.copyOf(hex(following, "packet"), used));
    }
  }

  @Test
  void theProductionSendersMakeTheSameInnermostLayers() throws Exception {
    for (JsonElement element : file().getAsJsonArray("suites")) {
      JsonObject root = element.getAsJsonObject();
      OnionSuite suite = suite(root.get("suite").getAsString());
      JsonObject message = root.getAsJsonObject("message");
      OhId ohId = OhId.fromBytes(hex(message, "ohId"));
      byte[] payload = hex(message, "payload");
      ReturnPathV24 back = ReturnPathV24.parseExact(SUITES, hex(message, "returnPath"));
      assertThat(back.serialize()).isEqualTo(hex(message, "returnPath"));

      JsonObject c = node(root, "C");
      var way =
          new HopDirectoryV24.Selection(
              suite,
              List.of(new ReturnPath.Hop(new KademliaId(hex(c, "id")), hex(c, "publicKey"))),
              NOW);
      byte[] sent =
          OnionOriginV24.deliverAcked(way, ohId, new byte[0], back, payload).orElseThrow();

      assertThat(opened(suite, c, sent)).isEqualTo(innermost(root, "deliverAcked"));
      byte[] sessionTag = hex(message, "sessionTag");
      assertThat(opened(suite, c, OnionOriginV24.deliver(way, ohId, payload).orElseThrow()))
          .isEqualTo(innermost(root, "deliver"));
      assertThat(
              opened(
                  suite,
                  c,
                  OnionOriginV24.deliverAcked(way, ohId, sessionTag, back, payload).orElseThrow()))
          .isEqualTo(innermost(root, "deliverAckedTagged"));

      // lookup and store have no builder in the node: read them as its handlers do
      ByteBuffer lookup = ByteBuffer.wrap(innermost(root, "recordLookup"));
      assertThat(lookup.get()).isEqualTo(FlaschenpostV2.CMD_RECORD_LOOKUP);
      assertThat(KademliaId.fromBuffer(lookup).getBytes()).isEqualTo(hex(message, "recordKey"));
      assertThat(ReturnPathV24.parse(SUITES, lookup).serialize())
          .isEqualTo(hex(message, "returnPath"));
      assertThat(lookup.hasRemaining()).isFalse();
      ByteBuffer store = ByteBuffer.wrap(innermost(root, "recordStore"));
      assertThat(store.get()).isEqualTo(FlaschenpostV2.CMD_RECORD_STORE);
      byte[] proto = new byte[store.getInt()];
      store.get(proto);
      assertThat(store.hasRemaining()).isFalse();
      KademliaStore parsedStore = KademliaStore.parseFrom(proto);
      KadContent record =
          new KadContent(
              parsedStore.getTimestamp(),
              parsedStore.getPublicKey().toByteArray(),
              parsedStore.getContent().toByteArray(),
              parsedStore.getSignature().toByteArray());
      assertThat(ChannelDht.validateRecord(record, NOW * 1000))
          .isEqualTo(ChannelDht.RecordValidation.VALID);

      assertThat(
              ReverseGarlic.deliverTaggedLayer(
                  back.ackOhId(), back.ackSessionTag(), hex(message, "answer")))
          .isEqualTo(innermost(root, "answer"));
    }
  }

  @Test
  void theNegativePacketsAreRefused() throws Exception {
    for (JsonElement element : file().getAsJsonArray("suites")) {
      JsonObject root = element.getAsJsonObject();
      OnionSuite suite = suite(root.get("suite").getAsString());
      JsonObject first =
          root.getAsJsonArray("flows")
              .get(0)
              .getAsJsonObject()
              .getAsJsonArray("packets")
              .get(0)
              .getAsJsonObject();
      PrivateKey key = privateKey(suite, node(root, first.get("hop").getAsString()));
      JsonArray cases = root.getAsJsonArray("negativePackets");
      assertThat(cases).isNotEmpty();
      for (JsonElement negative : cases) {
        JsonObject change = negative.getAsJsonObject();
        String name = change.get("name").getAsString();
        var parsed = OnionPacketV24.parse(SUITES, changed(hex(first, "packet"), change));
        switch (change.get("expect").getAsString()) {
          case "malformed" ->
              assertThat(parsed).as(name).isEqualTo(OnionPacketV24.Rejected.MALFORMED);
          case "unknown_suite" ->
              assertThat(parsed).as(name).isEqualTo(OnionPacketV24.Rejected.UNKNOWN_SUITE);
          case "open_fails" ->
              assertThatThrownBy(
                      () -> ((OnionPacketV24.Readable) parsed).packet().decryptLayer(key))
                  .as(name)
                  .isInstanceOf(AeadAuthenticationException.class);
          case "degenerate_key" ->
              assertThatThrownBy(
                      () -> ((OnionPacketV24.Readable) parsed).packet().decryptLayer(key))
                  .as(name)
                  .isExactlyInstanceOf(InvalidKeyException.class);
          default -> throw new AssertionError("unknown expectation in " + name);
        }
      }
    }
  }

  @Test
  void theUnusableHopKeyIsNotSealedTo() throws Exception {
    for (JsonElement element : file().getAsJsonArray("suites")) {
      JsonObject root = element.getAsJsonObject();
      OnionSuite suite = suite(root.get("suite").getAsString());
      DiffieHellman keyAgreement = suite.keyAgreement();
      var key = keyAgreement.publicKey(hex(root, "unusableHopKey"));
      KademliaId hop = new KademliaId(hex(node(root, "A"), "id"));

      assertThatThrownBy(() -> OnionPacketV24.encryptLayer(suite, key, hop, new byte[] {1}))
          .isInstanceOf(InvalidKeyException.class);
    }
  }

  @Test
  void theReturnPathCasesAreJudgedAsStated() throws Exception {
    for (JsonElement element : file().getAsJsonArray("suites")) {
      for (JsonElement entry : element.getAsJsonObject().getAsJsonArray("returnPaths")) {
        JsonObject path = entry.getAsJsonObject();
        ReturnPathV24 parsed = ReturnPathV24.parseExact(SUITES, hex(path, "block"));
        String result =
            parsed == null ? "unreadable" : parsed.isValidAt(SUITES, NOW) ? "valid" : "not_valid";
        assertThat(result)
            .as(path.get("name").getAsString())
            .isEqualTo(path.get("expect").getAsString());
      }
    }
  }

  private static byte[] opened(OnionSuite suite, JsonObject hop, byte[] packet)
      throws GeneralSecurityException {
    var parsed = (OnionPacketV24.Readable) OnionPacketV24.parse(SUITES, packet);
    return parsed.packet().decryptLayer(privateKey(suite, hop));
  }

  // ---------------------------------------------------------------- generator

  private static String generate() throws GeneralSecurityException {
    JsonObject file = new JsonObject();
    file.addProperty("formatVersion", 1);
    file.addProperty("note", "Test keys only, made for this file. Never use them elsewhere.");
    file.addProperty("derivation", "SHAKE256(ASCII(\"" + PREFIX + "<field>/<index>\"), <length>)");
    file.addProperty("now", NOW);
    JsonArray suites = new JsonArray();
    for (SuiteId id : IDS) {
      suites.add(generate(SUITES.onion(id).orElseThrow()));
    }
    file.add("suites", suites);
    return GSON.toJson(file) + "\n";
  }

  private static JsonObject generate(OnionSuite suite) throws GeneralSecurityException {
    String label = hexId(suite);
    DiffieHellman keyAgreement = suite.keyAgreement();
    JsonObject root = new JsonObject();
    root.addProperty("suite", label);
    root.addProperty("name", suite.name());
    root.addProperty("cellSize", suite.cellSize());

    JsonObject nodes = new JsonObject();
    for (int i = 0; i < NODES.size(); i++) {
      KeyPair pair =
          keyAgreement.keyPairFromPrivate(
              derive(label + "/hopKey", i, keyAgreement.privateKeyLength()));
      JsonObject node = new JsonObject();
      put(node, "id", derive(label + "/nodeId", i, KademliaId.ID_LENGTH_BYTES));
      put(node, "privateKey", pair.privateKey().bytes());
      put(node, "publicKey", pair.publicKey().bytes());
      nodes.add(NODES.get(i), node);
    }
    root.add("nodes", nodes);

    byte[] ohId = derive(label + "/ohId", 0, KademliaId.ID_LENGTH_BYTES);
    byte[] ackOhId = derive(label + "/ackOhId", 0, KademliaId.ID_LENGTH_BYTES);
    byte[] tag = derive(label + "/tag", 0, FlaschenpostV2.SESSION_TAG_LEN);
    byte[] payload = derive(label + "/payload", 0, 64);
    byte[] answer = derive(label + "/answer", 0, 12);
    byte[] key = derive(label + "/recordKey", 0, KademliaId.ID_LENGTH_BYTES);
    long expiresAt = NOW + 3600;
    byte[] back = block(suite, nodes, expiresAt, ackOhId, tag, "B", "A", "S");

    JsonObject message = new JsonObject();
    put(message, "ohId", ohId);
    put(message, "ackOhId", ackOhId);
    put(message, "ackSessionTag", tag);
    message.addProperty("expiresAt", expiresAt);
    put(message, "payload", payload);
    put(message, "answer", answer);
    put(message, "recordKey", key);
    put(message, "returnPath", back);
    byte[] sessionTag = derive(label + "/sessionTag", 0, FlaschenpostV2.SESSION_TAG_LEN);
    put(message, "sessionTag", sessionTag);
    byte[] secret = derive(label + "/channelSecret", 0, 32);
    KadContent record =
        ChannelDht.buildRecordContent(
            secret, derive(label + "/recordContent", 0, ChannelDht.RECORD_SIZE_BYTES), NOW * 1000);
    byte[] store =
        KademliaStore.newBuilder()
            .setTimestamp(record.getTimestamp())
            .setPublicKey(ByteString.copyFrom(record.getPubkey()))
            .setContent(ByteString.copyFrom(record.getContent()))
            .setSignature(ByteString.copyFrom(record.getSignature()))
            .build()
            .toByteArray();
    put(message, "channelSecret", secret);
    put(message, "recordStore", store);
    root.add("message", message);
    put(root, "unusableHopKey", new byte[keyAgreement.publicKeyLength()]);

    byte[] acked =
        concat(
            new byte[] {FlaschenpostV2.CMD_DELIVER_ACKED},
            ohId,
            new byte[] {0},
            back,
            u32(payload.length),
            payload);
    byte[] tagged =
        concat(
            new byte[] {FlaschenpostV2.CMD_DELIVER_TAGGED},
            ackOhId,
            tag,
            u32(answer.length),
            answer);
    byte[] lookup = concat(new byte[] {FlaschenpostV2.CMD_RECORD_LOOKUP}, key, back);

    JsonArray flows = new JsonArray();
    flows.add(flow(suite, nodes, "deliverAcked", acked, "A", "B", "C"));
    flows.add(flow(suite, nodes, "answer", tagged, "B", "A", "S"));
    flows.add(flow(suite, nodes, "recordLookup", lookup, "A", "B", "C"));
    byte[] deliver =
        concat(new byte[] {FlaschenpostV2.CMD_DELIVER}, ohId, u32(payload.length), payload);
    flows.add(flow(suite, nodes, "deliver", deliver, "A", "B", "C"));
    byte[] ackedTagged =
        concat(
            new byte[] {FlaschenpostV2.CMD_DELIVER_ACKED},
            ohId,
            new byte[] {(byte) sessionTag.length},
            sessionTag,
            back,
            u32(payload.length),
            payload);
    flows.add(flow(suite, nodes, "deliverAckedTagged", ackedTagged, "A", "B", "C"));
    byte[] stored = concat(new byte[] {FlaschenpostV2.CMD_RECORD_STORE}, u32(store.length), store);
    flows.add(flow(suite, nodes, "recordStore", stored, "A", "B", "C"));
    root.add("flows", flows);

    root.add("negativePackets", negativePackets(suite, nodes, flows));
    root.add("returnPaths", returnPaths(suite, nodes, ackOhId, tag));
    return root;
  }

  /** The packet as it reaches each of the three hops, built from the innermost layer outwards. */
  private static JsonObject flow(
      OnionSuite suite, JsonObject nodes, String name, byte[] innermost, String... hops)
      throws GeneralSecurityException {
    String field = hexId(suite) + "/" + name + "/";
    DiffieHellman keyAgreement = suite.keyAgreement();
    JsonObject[] steps = new JsonObject[hops.length];
    byte[] plaintext = innermost;
    for (int i = hops.length - 1; i >= 0; i--) {
      JsonObject hop = nodes.getAsJsonObject(hops[i]);
      byte[] hopId = hex(hop, "id");
      KeyPair ephemeral =
          keyAgreement.keyPairFromPrivate(
              derive(field + "ephemeralKey", i, keyAgreement.privateKeyLength()));
      byte[] ephemeralPub = ephemeral.publicKey().bytes();
      byte[] nonce = derive(field + "nonce", i, suite.aead().nonceLength());
      byte[] suiteId = HEX.parseHex(hexId(suite));
      byte[] header = concat(new byte[] {0x03}, suiteId);
      byte[] shared =
          keyAgreement.agree(ephemeral.privateKey(), keyAgreement.publicKey(hex(hop, "publicKey")));
      byte[] ciphertext =
          suite
              .aead()
              .seal(layerKey(suite, ephemeralPub, shared), nonce, plaintext, concat(header, hopId));
      byte[] body = concat(nonce, ephemeralPub, u32(ciphertext.length), ciphertext);
      int packetId = ByteBuffer.wrap(derive(field + "packetId", i, 4)).getInt();
      byte[] used = concat(header, u32(packetId), hopId, body);
      byte[] padding = derive(field + "padding", i, suite.cellSize() - used.length);

      JsonObject step = new JsonObject();
      step.addProperty("hop", hops[i]);
      step.addProperty("packetId", packetId);
      put(step, "ephemeralPrivateKey", ephemeral.privateKey().bytes());
      put(step, "ephemeralPublicKey", ephemeralPub);
      put(step, "nonce", nonce);
      put(step, "plaintext", plaintext);
      put(step, "padding", padding);
      put(step, "packet", concat(used, padding));
      steps[i] = step;
      plaintext = concat(new byte[] {FlaschenpostV2.CMD_FORWARD}, hopId, body);
    }
    JsonObject flow = new JsonObject();
    flow.addProperty("name", name);
    JsonArray packets = new JsonArray();
    for (JsonObject step : steps) {
      packets.add(step);
    }
    flow.add("packets", packets);
    return flow;
  }

  private static byte[] layerKey(OnionSuite suite, byte[] ephemeralPub, byte[] shared) {
    Kdf kdf = suite.kdf();
    return kdf.expand(
        kdf.extract(ephemeralPub, shared),
        concat("rp-onion-v24".getBytes(StandardCharsets.US_ASCII), HEX.parseHex(hexId(suite))),
        suite.aead().keyLength());
  }

  /** Changes of the first packet of the first flow. */
  private static JsonArray negativePackets(OnionSuite suite, JsonObject nodes, JsonArray flows)
      throws GeneralSecurityException {
    JsonObject first =
        flows.get(0).getAsJsonObject().getAsJsonArray("packets").get(0).getAsJsonObject();
    byte[] packet = hex(first, "packet");
    int nonce = 1 + 2 + 4 + KademliaId.ID_LENGTH_BYTES;
    int ephemeral = nonce + suite.aead().nonceLength();
    int length = ephemeral + suite.keyAgreement().publicKeyLength();
    int ciphertext = length + 4;
    int ciphertextLength = ByteBuffer.wrap(packet, length, 4).getInt();
    String other = hexId(suite).equals("0201") ? "0202" : "0201";

    JsonArray cases = new JsonArray();
    cases.add(change("version_of_protocol_23", 0, "02", suite.cellSize(), "malformed"));
    cases.add(change("unknown_suite", 1, "02fe", suite.cellSize(), "unknown_suite"));
    cases.add(change("other_suite", 1, other, suite.cellSize(), "open_fails"));
    cases.add(flip("next_hop", packet, 7, "open_fails"));
    cases.add(flip("nonce", packet, nonce, "open_fails"));
    cases.add(flip("ephemeral_public_key", packet, ephemeral, "open_fails"));
    cases.add(
        change(
            "ciphertext_length_one_less",
            length,
            HEX.formatHex(u32(ciphertextLength - 1)),
            suite.cellSize(),
            "open_fails"));
    cases.add(
        change(
            "ciphertext_length_beyond_the_cell",
            length,
            HEX.formatHex(u32(suite.cellSize() - ciphertext + 1)),
            suite.cellSize(),
            "malformed"));
    cases.add(
        change(
            "ciphertext_length_below_the_minimum",
            length,
            HEX.formatHex(u32(suite.aead().tagLength())),
            suite.cellSize(),
            "malformed"));
    cases.add(change("ciphertext_length_ffffffff", length, "ffffffff", 2048, "malformed"));
    // sealed as the key derivation would have it for a shared secret of zeros
    byte[] zeroKey = new byte[suite.keyAgreement().publicKeyLength()];
    byte[] suiteId = HEX.parseHex(hexId(suite));
    byte[] sealed =
        suite
            .aead()
            .seal(
                layerKey(suite, zeroKey, new byte[suite.keyAgreement().sharedSecretLength()]),
                hex(first, "nonce"),
                hex(first, "plaintext"),
                concat(new byte[] {0x03}, suiteId, hex(nodes.getAsJsonObject("A"), "id")));
    cases.add(
        change(
            "all_zero_ephemeral_key",
            ephemeral,
            HEX.formatHex(concat(zeroKey, u32(sealed.length), sealed)),
            suite.cellSize(),
            "degenerate_key"));
    cases.add(flip("ciphertext", packet, ciphertext, "open_fails"));
    cases.add(flip("tag", packet, ciphertext + ciphertextLength - 1, "open_fails"));
    cases.add(change("truncated", 0, "", suite.cellSize() - 1, "malformed"));
    cases.add(change("one_byte_more", suite.cellSize(), "00", suite.cellSize() + 1, "malformed"));
    cases.add(change("version_only", 0, "", 1, "malformed"));
    return cases;
  }

  private static JsonObject flip(String name, byte[] packet, int offset, String expect) {
    return change(
        name,
        offset,
        HEX.formatHex(new byte[] {(byte) (packet[offset] ^ 1)}),
        packet.length,
        expect);
  }

  private static JsonObject change(
      String name, int offset, String replace, int length, String expect) {
    JsonObject change = new JsonObject();
    change.addProperty("name", name);
    change.addProperty("offset", offset);
    change.addProperty("replace", replace);
    change.addProperty("length", length);
    change.addProperty("expect", expect);
    return change;
  }

  private static byte[] changed(byte[] packet, JsonObject change) {
    byte[] replace = hex(change, "replace");
    int offset = change.get("offset").getAsInt();
    byte[] result = Arrays.copyOf(packet, Math.max(packet.length, offset + replace.length));
    System.arraycopy(replace, 0, result, offset, replace.length);
    return Arrays.copyOf(result, change.get("length").getAsInt());
  }

  private static JsonArray returnPaths(
      OnionSuite suite, JsonObject nodes, byte[] ackOhId, byte[] tag) {
    long latest = NOW + SUITES.maxReturnPathLifetimeSeconds() + 600;
    byte[] good = block(suite, nodes, NOW + 3600, ackOhId, tag, "B", "A", "S");
    JsonArray cases = new JsonArray();
    add(cases, "no_hops", block(suite, nodes, NOW + 3600, ackOhId, tag), "valid");
    add(cases, "one_hop", block(suite, nodes, NOW + 3600, ackOhId, tag, "S"), "valid");
    add(cases, "three_hops", good, "valid");
    add(
        cases,
        "four_hops",
        block(suite, nodes, NOW + 3600, ackOhId, tag, "C", "B", "A", "S"),
        "valid");
    add(cases, "expires_next_second", block(suite, nodes, NOW + 1, ackOhId, tag, "S"), "valid");
    add(cases, "expired", block(suite, nodes, NOW, ackOhId, tag, "S"), "not_valid");
    add(cases, "latest_expiry", block(suite, nodes, latest, ackOhId, tag, "S"), "valid");
    add(cases, "too_far_ahead", block(suite, nodes, latest + 1, ackOhId, tag, "S"), "not_valid");
    add(
        cases,
        "expiry_top_bit",
        block(suite, nodes, Long.MIN_VALUE, ackOhId, tag, "S"),
        "not_valid");
    byte[] version = good.clone();
    version[0] = 0x01;
    add(cases, "wrong_version", version, "unreadable");
    byte[] unknown = good.clone();
    unknown[1] = 0x02;
    unknown[2] = (byte) 0xFE;
    add(cases, "unknown_suite", unknown, "unreadable");
    add(cases, "truncated", Arrays.copyOf(good, good.length - 1), "unreadable");
    add(cases, "one_byte_more", Arrays.copyOf(good, good.length + 1), "unreadable");
    int countAt = 1 + 2 + 8 + KademliaId.ID_LENGTH_BYTES + FlaschenpostV2.SESSION_TAG_LEN;
    // as many complete hops as the count says, so that only the limit refuses them
    for (int count : new int[] {5, 0x80, 0xFF}) {
      String[] hops = Collections.nCopies(count, "S").toArray(String[]::new);
      add(
          cases,
          "hop_count_" + count,
          block(suite, nodes, NOW + 3600, ackOhId, tag, hops),
          "unreadable");
    }
    byte[] none = block(suite, nodes, NOW + 3600, ackOhId, tag);
    none[countAt] = (byte) 0x80;
    add(cases, "hop_count_128_without_hops", none, "unreadable");
    return cases;
  }

  private static void add(JsonArray cases, String name, byte[] block, String expect) {
    JsonObject entry = new JsonObject();
    entry.addProperty("name", name);
    put(entry, "block", block);
    entry.addProperty("expect", expect);
    cases.add(entry);
  }

  private static byte[] block(
      OnionSuite suite,
      JsonObject nodes,
      long expiresAt,
      byte[] ackOhId,
      byte[] tag,
      String... hops) {
    byte[] block =
        concat(
            new byte[] {0x02},
            HEX.parseHex(hexId(suite)),
            ByteBuffer.allocate(8).putLong(expiresAt).array(),
            ackOhId,
            tag,
            new byte[] {(byte) hops.length});
    for (String hop : hops) {
      JsonObject node = nodes.getAsJsonObject(hop);
      block = concat(block, hex(node, "id"), hex(node, "publicKey"));
    }
    return block;
  }

  // ---------------------------------------------------------------- helpers

  private static byte[] derive(String field, int index, int length) {
    SHAKEDigest shake = new SHAKEDigest(256);
    byte[] input = (PREFIX + field + "/" + index).getBytes(StandardCharsets.US_ASCII);
    shake.update(input, 0, input.length);
    byte[] output = new byte[length];
    shake.doFinal(output, 0, length);
    return output;
  }

  private static byte[] concat(byte[]... parts) {
    ByteBuffer buffer =
        ByteBuffer.allocate(Arrays.stream(parts).mapToInt(part -> part.length).sum());
    new ArrayList<>(Arrays.asList(parts)).forEach(buffer::put);
    return buffer.array();
  }

  private static byte[] u32(int value) {
    return ByteBuffer.allocate(4).putInt(value).array();
  }

  private static String hexId(OnionSuite suite) {
    return suite.id().equals(IDS.get(0)) ? "0201" : "0202";
  }

  private static OnionSuite suite(String id) {
    return SUITES.onion(SuiteId.of(Integer.parseInt(id, 16))).orElseThrow();
  }

  private static void put(JsonObject object, String name, byte[] bytes) {
    object.addProperty(name, HEX.formatHex(bytes));
  }

  private static byte[] hex(JsonObject object, String name) {
    return HEX.parseHex(object.get(name).getAsString());
  }

  private static JsonObject node(JsonObject root, String name) {
    return root.getAsJsonObject("nodes").getAsJsonObject(name);
  }

  private static PrivateKey privateKey(OnionSuite suite, JsonObject node)
      throws GeneralSecurityException {
    return suite.keyAgreement().keyPairFromPrivate(hex(node, "privateKey")).privateKey();
  }

  private static byte[] innermost(JsonObject root, String flow) {
    for (JsonElement element : root.getAsJsonArray("flows")) {
      if (element.getAsJsonObject().get("name").getAsString().equals(flow)) {
        return hex(
            element.getAsJsonObject().getAsJsonArray("packets").get(2).getAsJsonObject(),
            "plaintext");
      }
    }
    throw new AssertionError("no flow " + flow);
  }

  private static JsonObject file() throws IOException {
    return JsonParser.parseString(committed()).getAsJsonObject();
  }

  private static String committed() throws IOException {
    try (InputStream in =
        OnionVectorsV24Test.class.getResourceAsStream("/crypto-vectors/" + FILE)) {
      assertThat(in).as("%s is committed", FILE).isNotNull();
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
