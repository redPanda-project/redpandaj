package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.IDENTITY;
import static im.redpanda.transport.v24.FrameTypeV24.NEED_BUNDLE;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.VERIFY;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.Identity;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignatureBlock;
import im.redpanda.crypto.proto.Verify;
import im.redpanda.crypto.provider.bc.DeterministicCrypto;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.bouncycastle.crypto.digests.SHAKEDigest;

/**
 * Generates {@code crypto-vectors/handshake-v24.json} (format: the {@code README.md} there) from
 * the handshake of production, with the draws and nonces fixed and the signatures deterministic.
 */
final class HandshakeVectors {

  static final String FILE = "handshake-v24.json";
  private static final String BUNDLE_FILE = "key-bundle.json";

  /** The clock of every side; the referenced bundles are valid at this time. */
  private static final long NOW = 1_800_000_000L;

  private static final int LISTEN_PORT = 59558;
  private static final byte UNKNOWN_TYPE = (byte) 0x99;

  /** A protobuf field no message has: number 100, one byte. */
  private static final byte[] UNKNOWN_FIELD = HexFormat.of().parseHex("a20601aa");

  private static final String DIALER = "dialer";
  private static final String ACCEPTOR = "acceptor";

  private static final SuiteRegistry REGISTRY = Protocol24Suites.registry();
  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().serializeNulls().create();

  private static final String DIALER_TO_ACCEPTOR = "dialer-to-acceptor";
  private static final String ACCEPTOR_TO_DIALER = "acceptor-to-dialer";

  private HandshakeVectors() {}

  // ================================================================ one side of a case

  /**
   * The dialer or the acceptor of a positive case, built from the fields of the file only. Both
   * sides already hold the bundle of the other one.
   */
  static HandshakeV24 side(JsonObject vector, boolean dialer) {
    JsonObject inputs = vector.getAsJsonObject("inputs");
    JsonObject own = inputs.getAsJsonObject(dialer ? "dialer" : "acceptor");
    JsonObject other = inputs.getAsJsonObject(dialer ? "acceptor" : "dialer");
    BundleVerifier bundles = new BundleVerifier(REGISTRY, () -> NOW, algIds -> true);
    if (!other.get("bundle").isJsonNull()) {
      verified(bundles, other.get("bundle").getAsInt());
    }
    List<SuiteId> suites = new ArrayList<>();
    own.getAsJsonArray("suites")
        .forEach(id -> suites.add(SuiteId.of(Integer.parseInt(id.getAsString(), 16))));
    PolicyView view = Handshakes.view(suites);
    assertThat(view.epoch()).isEqualTo(own.get("policyEpoch").getAsLong());
    byte[] nonce = hex(own, "nonce");
    HandshakeV24.Environment environment =
        new HandshakeV24.Environment(
            REGISTRY, Handshakes.fixed(() -> view), bundles, nonce::clone, new FixedKem(inputs));
    if (own.get("bundle").isJsonNull()) {
      return HandshakeV24.lightClient(environment);
    }
    IdentitySpeaker speaker = speaker(own.get("bundle").getAsInt());
    return dialer
        ? HandshakeV24.dialer(environment, speaker, own.get("listenPort").getAsInt())
        : HandshakeV24.acceptor(environment, speaker);
  }

  private static final class FixedKem implements HandshakeV24.KemOps {
    private final JsonObject inputs;

    private FixedKem(JsonObject inputs) {
      this.inputs = inputs;
    }

    @Override
    public KeyPair generate(Kem kem) {
      return kem.deriveKeyPair(hex(inputs, "kemSeed"), new byte[0]);
    }

    @Override
    public Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
      return DeterministicCrypto.encapsulatingKem(hex(inputs, "encapsM"), hex(inputs, "encapsSkE"))
          .encapsulate(publicKey);
    }
  }

  private static final JsonObject BUNDLES = parse(BUNDLE_FILE);

  private static JsonObject bundleEntry(int index) {
    return BUNDLES.getAsJsonArray("bundles").get(index).getAsJsonObject();
  }

  private static VerifiedBundle verified(BundleVerifier bundles, int index) {
    try {
      return bundles.verify(hex(bundleEntry(index), "signedBundle"));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static IdentitySpeaker speaker(int index) {
    SignatureSet set = DeterministicCrypto.signatureSetSh();
    Map<AlgId, PrivateKey> keys = new LinkedHashMap<>();
    int member = 0;
    for (var element : bundleEntry(index).getAsJsonArray("sigKeys")) {
      byte[] seed = hex(element.getAsJsonObject(), "seed");
      SignatureSet.Member signer = set.members().get(member++);
      keys.put(signer.algId(), signer.signer().deriveKeyPair(seed, new byte[0]).privateKey());
    }
    BundleVerifier bundles = new BundleVerifier(REGISTRY, () -> NOW, algIds -> true);
    return TestSpeakers.speaker(verified(bundles, index), set, keys);
  }

  // ================================================================ the file

  /**
   * Name, suites in the order of both policies, the bundle of each side (-1 is a light client) and
   * the side whose messages carry {@link #UNKNOWN_FIELD}, if one does.
   */
  private record Spec(
      String name,
      List<Integer> suites,
      int dialerBundle,
      int acceptorBundle,
      String unknownFieldsFrom) {}

  private static final List<Spec> SPECS =
      List.of(
          new Spec("l-h1-node-node", List.of(0x0111, 0x0112), 1, 0, null),
          new Spec("l-h2-node-node", List.of(0x0112, 0x0111), 0, 1, null),
          new Spec("l-h1-light-client", List.of(0x0111, 0x0112), -1, 0, null),
          new Spec("l-h2-light-client", List.of(0x0112, 0x0111), -1, 1, null),
          new Spec("l-h1-light-client-unknown-fields", List.of(0x0111, 0x0112), -1, 0, ACCEPTOR),
          new Spec("l-h2-node-node-unknown-fields", List.of(0x0112, 0x0111), 0, 1, DIALER));

  static String generate() throws GeneralSecurityException {
    JsonObject root = new JsonObject();
    root.addProperty("formatVersion", 1);
    root.addProperty("file", FILE);
    root.addProperty(
        "derivation", "SHAKE256(ASCII(\"rp-crypto-vectors-v1/<file>/<field>/<index>\"), <length>)");
    root.addProperty(
        "warning",
        "TEST KEYS ONLY: the private keys and draws are derived from public text; never use them"
            + " outside tests and the lab");
    root.addProperty(
        "signing",
        "Ed25519 RFC 8032; ML-DSA-87 FIPS 204 pure ML-DSA.Sign, empty ctx, with rnd = 0^32 so that"
            + " the file is reproducible. A node signs hedged: verify these signatures, do not"
            + " expect to make them again with another rnd");
    root.addProperty("now", NOW);
    List<Built> built = new ArrayList<>();
    JsonArray cases = new JsonArray();
    for (int i = 0; i < SPECS.size(); i++) {
      Built one = build(SPECS.get(i), i);
      built.add(one);
      cases.add(one.json);
    }
    root.add("cases", cases);
    root.add("mustFail", mustFail(built.get(0), built.get(2)));
    return GSON.toJson(root) + "\n";
  }

  // ================================================================ positive cases

  /** A record key of a case as the generator recomputes it. */
  private record Key(byte[] key, byte[] iv) {}

  /** A generated case and what the must-fail cases are built from. */
  private static final class Built {
    JsonObject json;
    NegotiatedSuite suite;
    KeyScheduleV24 schedule;
    final Map<String, Key> keys = new LinkedHashMap<>();
    final List<byte[]> wire = new ArrayList<>();
    final List<byte[]> bodies = new ArrayList<>();
    final List<byte[]> types = new ArrayList<>();
    int handshakeFrames;

    RecordKeyV24 key(String name, long counter) {
      Key key = keys.get(name);
      return new RecordKeyV24(suite.suite().aead(), key.key, key.iv, suite.tag(), counter);
    }

    /** {@code TH} over the frames 0 to {@code last}, with other plaintext bodies where given. */
    byte[] hash(int last, Map<Integer, byte[]> changed) {
      TranscriptV24 transcript = new TranscriptV24();
      for (int i = 0; i <= last; i++) {
        transcript.append(types.get(i)[0], changed.getOrDefault(i, bodies.get(i)));
      }
      return transcript.hash(suite.suite().kdf());
    }
  }

  /** A frame after the handshake. */
  private record Traffic(boolean fromDialer, byte type, byte[] body) {}

  private static JsonObject inputs(Spec spec, int index) {
    JsonObject inputs = new JsonObject();
    for (boolean dialer : new boolean[] {true, false}) {
      JsonObject side = new JsonObject();
      int bundle = dialer ? spec.dialerBundle : spec.acceptorBundle;
      if (bundle < 0) {
        side.add("bundle", JsonNull.INSTANCE);
      } else {
        side.addProperty("bundle", bundle);
      }
      if (dialer) {
        side.addProperty("listenPort", bundle < 0 ? 0 : LISTEN_PORT);
      }
      JsonArray suites = new JsonArray();
      spec.suites.forEach(id -> suites.add(String.format("%04x", id)));
      side.add("suites", suites);
      side.addProperty("policyEpoch", Handshakes.view(List.of()).epoch());
      side.addProperty(
          "nonce", HEX.formatHex(derive(dialer ? "client-nonce" : "server-nonce", index, 32)));
      inputs.add(dialer ? "dialer" : "acceptor", side);
    }
    inputs.addProperty("kemSeed", HEX.formatHex(derive("kem-seed", index, 32)));
    inputs.addProperty("encapsM", HEX.formatHex(derive("encaps-m", index, 32)));
    inputs.addProperty("encapsSkE", HEX.formatHex(derive("encaps-sk-e", index, 32)));
    return inputs;
  }

  private static Built build(Spec spec, int index) throws GeneralSecurityException {
    Built built = new Built();
    JsonObject json = new JsonObject();
    built.json = json;
    json.addProperty("name", spec.name);
    json.addProperty("suite", String.format("%04x", spec.suites.get(0)));
    if (spec.unknownFieldsFrom != null) {
      json.addProperty("unknownFieldsFrom", spec.unknownFieldsFrom);
      json.addProperty("unknownField", HEX.formatHex(UNKNOWN_FIELD));
    }
    json.add("inputs", inputs(spec, index));

    Run run = spec.unknownFieldsFrom == null ? run(built, index) : byHand(built, spec, index);

    schedule(built, spec);
    frames(built, run.directions, run.kinds);

    JsonObject peers = new JsonObject();
    peers.addProperty(DIALER, run.atDialer);
    peers.addProperty(ACCEPTOR, run.atAcceptor);
    json.add("authenticatedPeer", peers);
    return built;
  }

  /** What the frames of a case do not say by themselves; the peers as fingerprints in hex. */
  private record Run(
      List<String> directions, Map<Integer, String> kinds, String atDialer, String atAcceptor) {}

  /** The frames after the handshake, the same in every case. */
  private static List<Traffic> script(int index) {
    byte[] acceptorUnknown = derive("unknown-body-acceptor", index, 16);
    byte[] dialerUnknown = derive("unknown-body-dialer", index, 16);
    byte[] empty = new byte[0];
    return List.of(
        new Traffic(false, PING, empty),
        new Traffic(true, PONG, empty),
        new Traffic(true, PING, empty),
        new Traffic(false, PONG, empty),
        new Traffic(false, UNKNOWN_TYPE, acceptorUnknown),
        new Traffic(true, UNKNOWN_TYPE, dialerUnknown),
        new Traffic(false, PING, empty),
        new Traffic(true, PONG, empty));
  }

  /** Two handshakes of production talking to each other. */
  private static Run run(Built built, int index) throws GeneralSecurityException {
    HandshakeV24 dialer = side(built.json, true);
    HandshakeV24 acceptor = side(built.json, false);
    List<byte[]> toAcceptor = new ArrayList<>(dialer.start());
    List<String> directions = new ArrayList<>();
    while (!toAcceptor.isEmpty()) {
      List<byte[]> toDialer = new ArrayList<>();
      for (byte[] frame : toAcceptor) {
        built.wire.add(frame);
        directions.add(DIALER_TO_ACCEPTOR);
        toDialer.addAll(acceptor.receive(parsed(frame)));
      }
      toAcceptor = new ArrayList<>();
      for (byte[] frame : toDialer) {
        built.wire.add(frame);
        directions.add(ACCEPTOR_TO_DIALER);
        toAcceptor.addAll(dialer.receive(parsed(frame)));
      }
    }
    built.handshakeFrames = built.wire.size();

    EstablishedV24 atDialer = dialer.established().orElseThrow();
    EstablishedV24 atAcceptor = acceptor.established().orElseThrow();
    Map<Integer, String> kinds = new LinkedHashMap<>();
    for (Traffic traffic : script(index)) {
      byte[] frame = (traffic.fromDialer ? atDialer : atAcceptor).seal(traffic.type, traffic.body);
      EstablishedV24.Received received =
          (traffic.fromDialer ? atAcceptor : atDialer).receive(parsed(frame));
      kinds.put(built.wire.size(), received.kind().name());
      built.wire.add(frame);
      directions.add(traffic.fromDialer ? DIALER_TO_ACCEPTOR : ACCEPTOR_TO_DIALER);
    }
    return new Run(directions, kinds, fingerprint(atDialer), fingerprint(atAcceptor));
  }

  /**
   * The frames of a case in which one side sends messages that production does not build: each of
   * them starts with {@link #UNKNOWN_FIELD}, so that serializing it anew would not give the same
   * bytes. The handshake of production takes these frames in {@code HandshakeVectorsTest}.
   */
  private static Run byHand(Built built, Spec spec, int index) throws GeneralSecurityException {
    JsonObject inputs = built.json.getAsJsonObject("inputs");
    NegotiatedSuite suite = Negotiated.of(REGISTRY, SuiteId.of(spec.suites.get(0)));
    Kem kem = suite.suite().kem();
    Kdf kdf = suite.suite().kdf();
    boolean unknownFromDialer = spec.unknownFieldsFrom.equals(DIALER);
    long epoch = Handshakes.view(List.of()).epoch();
    KeyPair pair = kem.deriveKeyPair(hex(inputs, "kemSeed"), new byte[0]);
    Encapsulation encapsulation =
        DeterministicCrypto.encapsulatingKem(hex(inputs, "encapsM"), hex(inputs, "encapsSkE"))
            .encapsulate(pair.publicKey());
    Hand hand = new Hand(built, kdf);

    hand.plaintext(
        true,
        CLIENT_HELLO,
        withUnknownField(
            unknownFromDialer,
            HandshakeCodecV24.encodeClientHello(
                new HandshakeCodecV24.Offer(
                    spec.dialerBundle < 0,
                    spec.suites,
                    epoch,
                    hex(inputs.getAsJsonObject(DIALER), "nonce"),
                    pair.publicKey().bytes(),
                    spec.dialerBundle < 0 ? 0 : LISTEN_PORT))));
    hand.plaintext(
        false,
        SERVER_HELLO,
        withUnknownField(
            !unknownFromDialer,
            HandshakeCodecV24.encodeServerHello(
                new HandshakeCodecV24.Answer(
                    spec.suites.get(0),
                    spec.suites,
                    epoch,
                    hex(inputs.getAsJsonObject(ACCEPTOR), "nonce"),
                    encapsulation.ciphertext()))));
    KeyScheduleV24 schedule =
        new KeyScheduleV24(suite, encapsulation.sharedSecret().clone(), hand.hash());

    RecordKeyV24 acceptorKey = schedule.serverHandshake();
    IdentitySpeaker acceptor = speaker(spec.acceptorBundle);
    hand.identity(false, acceptorKey, acceptor, "rp24 server", !unknownFromDialer);
    hand.sealed(
        false,
        acceptorKey,
        FINISHED,
        withUnknownField(
            !unknownFromDialer,
            HandshakeCodecV24.encodeFinished(schedule.serverFinished(hand.hash()))));

    RecordKeyV24 dialerKey = schedule.clientHandshake();
    IdentitySpeaker dialer = spec.dialerBundle < 0 ? null : speaker(spec.dialerBundle);
    if (dialer != null) {
      hand.identity(true, dialerKey, dialer, "rp24 client", unknownFromDialer);
    }
    hand.sealed(
        true,
        dialerKey,
        FINISHED,
        withUnknownField(
            unknownFromDialer,
            HandshakeCodecV24.encodeFinished(schedule.clientFinished(hand.hash()))));
    built.handshakeFrames = built.wire.size();

    KeyScheduleV24.Traffic keys = schedule.traffic(hand.hash());
    Map<Integer, String> kinds = new LinkedHashMap<>();
    for (Traffic traffic : script(index)) {
      kinds.put(
          built.wire.size(),
          switch (traffic.type) {
            case PING -> "PING";
            case PONG -> "PONG";
            default -> "SKIPPED";
          });
      RecordKeyV24 key = traffic.fromDialer ? keys.client() : keys.server();
      hand.add(traffic.fromDialer, key.seal(traffic.type, traffic.body.clone()));
    }
    return new Run(
        hand.directions,
        kinds,
        HEX.formatHex(acceptor.fingerprint().bytes()),
        dialer == null ? null : HEX.formatHex(dialer.fingerprint().bytes()));
  }

  private static byte[] withUnknownField(boolean add, byte[] message) {
    if (!add) {
      return message;
    }
    return ByteBuffer.allocate(UNKNOWN_FIELD.length + message.length)
        .put(UNKNOWN_FIELD)
        .put(message)
        .array();
  }

  /** The frames and the transcript of a case made by hand. */
  private static final class Hand {
    private final Built built;
    private final Kdf kdf;
    private final TranscriptV24 transcript = new TranscriptV24();
    final List<String> directions = new ArrayList<>();

    private Hand(Built built, Kdf kdf) {
      this.built = built;
      this.kdf = kdf;
    }

    byte[] hash() {
      return transcript.hash(kdf);
    }

    void add(boolean fromDialer, byte[] wire) {
      built.wire.add(wire);
      directions.add(fromDialer ? DIALER_TO_ACCEPTOR : ACCEPTOR_TO_DIALER);
    }

    void plaintext(boolean fromDialer, byte type, byte[] body) {
      transcript.append(type, body);
      add(fromDialer, HandshakeCodecV24.frame(type, body));
    }

    void sealed(boolean fromDialer, RecordKeyV24 key, byte type, byte[] body)
        throws GeneralSecurityException {
      transcript.append(type, body);
      add(fromDialer, key.seal(type, body.clone()));
    }

    /** {@code Identity} with the ref of the speaker, then {@code Verify}. */
    void identity(
        boolean fromDialer,
        RecordKeyV24 key,
        IdentitySpeaker speaker,
        String context,
        boolean unknown)
        throws GeneralSecurityException {
      byte[] ref =
          HandshakeCodecV24.encodeBundleRef(
              new HandshakeCodecV24.BundleRef(speaker.fingerprint(), speaker.seq()));
      sealed(fromDialer, key, IDENTITY, withUnknownField(unknown, ref));
      byte[] verify =
          HandshakeCodecV24.encodeVerify(
              speaker.sign(context.getBytes(StandardCharsets.US_ASCII), hash()));
      sealed(fromDialer, key, VERIFY, withUnknownField(unknown, verify));
    }
  }

  private static String fingerprint(EstablishedV24 side) {
    return side.peer().map(peer -> HEX.formatHex(peer.bytes())).orElse(null);
  }

  /** The key schedule, step by step, checked against the schedule of production. */
  private static void schedule(Built built, Spec spec) throws GeneralSecurityException {
    built.suite = Negotiated.of(REGISTRY, SuiteId.of(spec.suites.get(0)));
    Kem kem = built.suite.suite().kem();
    Kdf kdf = built.suite.suite().kdf();
    KeyPair pair =
        kem.deriveKeyPair(hex(built.json.getAsJsonObject("inputs"), "kemSeed"), new byte[0]);
    byte[] ciphertext = serverHello(body(built.wire.get(1))).getKemCiphertext().toByteArray();
    byte[] secret = kem.decapsulate(pair.privateKey(), ciphertext);
    built.json.addProperty("kemSharedSecret", HEX.formatHex(secret));

    // the plaintext bodies, needed for the transcript hashes before the schedule is complete
    built.types.add(new byte[] {CLIENT_HELLO});
    built.bodies.add(body(built.wire.get(0)));
    built.types.add(new byte[] {SERVER_HELLO});
    built.bodies.add(body(built.wire.get(1)));
    byte[] helloHash = built.hash(1, Map.of());
    built.schedule = new KeyScheduleV24(built.suite, secret.clone(), helloHash);

    JsonArray steps = new JsonArray();
    byte[] zeros = new byte[kdf.hashLength()];
    byte[] emptyHash = kdf.hash(new byte[0]);
    int length = kdf.hashLength();
    byte[] early = extract(steps, kdf, "early", zeros, zeros);
    byte[] derivedEarly =
        expand(steps, built, "derivedEarly", "early", early, "rp24 derived", emptyHash, length);
    byte[] hs = extract(steps, kdf, "handshakeSecret", derivedEarly, secret);
    byte[] derivedHandshake =
        expand(
            steps,
            built,
            "derivedHandshake",
            "handshakeSecret",
            hs,
            "rp24 derived",
            emptyHash,
            length);
    byte[] master = extract(steps, kdf, "master", derivedHandshake, zeros);
    recordKey(steps, built, "serverHandshake", "handshakeSecret", hs, "rp24 s hs", helloHash);
    recordKey(steps, built, "clientHandshake", "handshakeSecret", hs, "rp24 c hs", helloHash);
    byte[] serverFin =
        expand(
            steps,
            built,
            "serverFinishedKey",
            "handshakeSecret",
            hs,
            "rp24 s fin",
            new byte[0],
            length);
    byte[] clientFin =
        expand(
            steps,
            built,
            "clientFinishedKey",
            "handshakeSecret",
            hs,
            "rp24 c fin",
            new byte[0],
            length);

    // open the encrypted handshake frames, which gives the rest of the transcript
    long[] counters = new long[2];
    for (int i = 2; i < built.handshakeFrames; i++) {
      boolean fromAcceptor = i < 5;
      int side = fromAcceptor ? 0 : 1;
      FrameReaderV24.Frame frame = parsed(built.wire.get(i));
      built.types.add(new byte[] {frame.type()});
      built.bodies.add(
          built
              .key(fromAcceptor ? "serverHandshake" : "clientHandshake", counters[side]++)
              .open(frame));
    }
    byte[] clientFinishedHash = built.hash(built.handshakeFrames - 1, Map.of());
    recordKey(steps, built, "serverTraffic", "master", master, "rp24 s ap", clientFinishedHash);
    recordKey(steps, built, "clientTraffic", "master", master, "rp24 c ap", clientFinishedHash);

    assertThat(early).isEqualTo(built.schedule.early);
    assertThat(derivedEarly).isEqualTo(built.schedule.derivedEarly);
    assertThat(hs).isEqualTo(built.schedule.handshakeSecret);
    assertThat(derivedHandshake).isEqualTo(built.schedule.derivedHandshake);
    assertThat(master).isEqualTo(built.schedule.master);
    assertThat(serverFin).isEqualTo(built.schedule.serverFinishedKey);
    assertThat(clientFin).isEqualTo(built.schedule.clientFinishedKey);
    assertKey(built, "serverHandshake", built.schedule.serverHandshake());
    assertKey(built, "clientHandshake", built.schedule.clientHandshake());
    KeyScheduleV24.Traffic traffic = built.schedule.traffic(clientFinishedHash);
    assertKey(built, "serverTraffic", traffic.server());
    assertKey(built, "clientTraffic", traffic.client());
    built.json.add("keySchedule", steps);
  }

  private static void assertKey(Built built, String name, RecordKeyV24 production) {
    assertThat(built.keys.get(name).key).isEqualTo(production.key());
    assertThat(built.keys.get(name).iv).isEqualTo(production.iv());
  }

  private static byte[] extract(JsonArray steps, Kdf kdf, String name, byte[] salt, byte[] ikm) {
    byte[] out = kdf.extract(salt, ikm);
    JsonObject step = new JsonObject();
    step.addProperty("name", name);
    step.addProperty("op", "extract");
    step.addProperty("salt", HEX.formatHex(salt));
    step.addProperty("ikm", HEX.formatHex(ikm));
    step.addProperty("out", HEX.formatHex(out));
    steps.add(step);
    return out;
  }

  private static byte[] expand(
      JsonArray steps,
      Built built,
      String name,
      String secretName,
      byte[] secret,
      String label,
      byte[] context,
      int length) {
    byte[] info = KeyScheduleV24.info(built.suite.tag(), label, context, length);
    byte[] out = built.suite.suite().kdf().expand(secret, info, length);
    JsonObject step = new JsonObject();
    step.addProperty("name", name);
    step.addProperty("op", "expand");
    step.addProperty("secret", secretName);
    step.addProperty("label", label);
    step.addProperty("context", HEX.formatHex(context));
    step.addProperty("length", length);
    step.addProperty("info", HEX.formatHex(info));
    step.addProperty("out", HEX.formatHex(out));
    steps.add(step);
    return out;
  }

  private static void recordKey(
      JsonArray steps,
      Built built,
      String name,
      String secretName,
      byte[] secret,
      String label,
      byte[] context) {
    var aead = built.suite.suite().aead();
    byte[] key =
        expand(steps, built, name + "Key", secretName, secret, label, context, aead.keyLength());
    byte[] iv =
        expand(
            steps,
            built,
            name + "Iv",
            secretName,
            secret,
            label + " iv",
            context,
            aead.nonceLength());
    built.keys.put(name, new Key(key, iv));
  }

  /** The frames, the transcript hashes, the finished MACs and the signed messages. */
  private static void frames(Built built, List<String> directions, Map<Integer, String> kinds)
      throws GeneralSecurityException {
    Map<String, Long> counters = new LinkedHashMap<>();
    JsonArray frames = new JsonArray();
    JsonArray hashes = new JsonArray();
    JsonArray finished = new JsonArray();
    JsonArray signed = new JsonArray();
    for (int i = 0; i < built.wire.size(); i++) {
      byte[] wire = built.wire.get(i);
      byte type = wire[0];
      boolean fromDialer = directions.get(i).equals(DIALER_TO_ACCEPTOR);
      boolean handshake = i < built.handshakeFrames;
      JsonObject frame = new JsonObject();
      frame.addProperty("direction", directions.get(i));
      frame.addProperty("type", typeName(type));
      frame.addProperty("typeByte", HEX.toHexDigits(type));
      byte[] body = body(wire);
      if (i >= 2) {
        String key = (fromDialer ? "client" : "server") + (handshake ? "Handshake" : "Traffic");
        long counter = counters.merge(key, 1L, Long::sum) - 1;
        RecordKeyV24 record = built.key(key, counter);
        int sealedLength = body.length;
        body = record.open(parsed(wire));
        frame.addProperty("key", key);
        frame.addProperty("counter", counter);
        frame.addProperty("nonce", HEX.formatHex(built.key(key, 0).nonce(counter)));
        ByteBuffer aad = ByteBuffer.allocate(7).put(type).putInt(sealedLength);
        frame.addProperty("aad", HEX.formatHex(aad.put(built.suite.tag()).array()));
      }
      frame.addProperty("body", HEX.formatHex(body));
      frame.addProperty("wire", HEX.formatHex(wire));
      if (kinds.containsKey(i)) {
        frame.addProperty("received", kinds.get(i));
      }
      frames.add(frame);
      if (!handshake) {
        continue;
      }
      JsonObject hash = new JsonObject();
      hash.addProperty("through", i);
      hash.addProperty("th", HEX.formatHex(built.hash(i, Map.of())));
      hashes.add(hash);
      if (type == FINISHED) {
        byte[] th = built.hash(i - 1, Map.of());
        byte[] mac =
            fromDialer ? built.schedule.clientFinished(th) : built.schedule.serverFinished(th);
        boolean unknown =
            built.json.has("unknownFieldsFrom")
                && built
                    .json
                    .get("unknownFieldsFrom")
                    .getAsString()
                    .equals(fromDialer ? DIALER : ACCEPTOR);
        assertThat(body)
            .isEqualTo(withUnknownField(unknown, HandshakeCodecV24.encodeFinished(mac)));
        JsonObject one = new JsonObject();
        one.addProperty("frame", i);
        one.addProperty("finishedKey", fromDialer ? "clientFinishedKey" : "serverFinishedKey");
        one.addProperty("th", HEX.formatHex(th));
        one.addProperty("mac", HEX.formatHex(mac));
        finished.add(one);
      }
      if (type == VERIFY) {
        String context = fromDialer ? "rp24 client" : "rp24 server";
        byte[] th = built.hash(i - 1, Map.of());
        JsonObject one = new JsonObject();
        one.addProperty("frame", i);
        one.addProperty("context", context);
        one.addProperty("message", HEX.formatHex(th));
        one.addProperty("signedBytes", HEX.formatHex(signedBytes(context, th)));
        signed.add(one);
      }
    }
    built.json.add("frames", frames);
    built.json.add("transcriptHashes", hashes);
    built.json.add("finished", finished);
    built.json.add("signatures", signed);
  }

  /** {@code rp-sig-v1} for the set S-H. */
  private static byte[] signedBytes(String context, byte[] message) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.writeBytes("rp-sig-v1".getBytes(StandardCharsets.US_ASCII));
    out.write(context.length());
    out.writeBytes(context.getBytes(StandardCharsets.US_ASCII));
    out.writeBytes(HEX.parseHex("000202010203"));
    out.writeBytes(message);
    return out.toByteArray();
  }

  // ================================================================ must-fail cases

  private static JsonArray mustFail(Built node, Built light) throws GeneralSecurityException {
    MustFail cases = new MustFail();
    // What a dialer receives is built on the light-client case, so that a light client runs it as
    // itself; only the NeedBundle that a dialing node accepts needs the node-node case.
    for (int finishedAt : new int[] {4, 7}) {
      boolean atDialer = finishedAt == 4;
      Built base = atDialer ? light : node;
      int index = atDialer ? 2 : 0;
      int verifyAt = finishedAt - 1;
      String receiver = atDialer ? "dialer" : "acceptor";
      String key = atDialer ? "serverHandshake" : "clientHandshake";

      byte[] mac = base.bodies.get(finishedAt).clone();
      mac[mac.length - 1] ^= 1;
      cases.add(
          "wrong-mac-at-" + receiver,
          "the last byte of the MAC XOR 01; sealed correctly",
          index,
          receiver,
          finishedAt,
          "WAIT_FINISHED",
          "MAC_MISMATCH",
          sealed(base, key, 2, FINISHED, mac));

      Signature ed25519 = verify(base.bodies.get(verifyAt)).getTranscriptSig().getSigs(0);
      Signature mlDsa = verify(base.bodies.get(verifyAt)).getTranscriptSig().getSigs(1);
      for (Signature wrong : List.of(ed25519, mlDsa)) {
        byte[] damaged = wrong.getSig().toByteArray();
        damaged[0] ^= 1;
        Signature changed = wrong.toBuilder().setSig(ByteString.copyFrom(damaged)).build();
        byte[] body =
            verifyBody(wrong == ed25519 ? changed : ed25519, wrong == mlDsa ? changed : mlDsa);
        String algId = String.format("%04x", wrong.getAlgId());
        cases.add(
            "wrong-signature-" + algId + "-at-" + receiver,
            "byte 0 of the "
                + algId
                + " signature XOR 01; Verify sealed correctly and Finished made over the changed"
                + " transcript, so only the signature is wrong",
            index,
            receiver,
            verifyAt,
            "WAIT_FINISHED",
            "SIGNATURE_INVALID",
            edited(base, verifyAt, base.key(key, 1).seal(VERIFY, body)),
            finishedOver(base, finishedAt, Map.of(verifyAt, body)));
      }
      byte[] single = verifyBody(ed25519);
      cases.add(
          "one-signature-missing-at-" + receiver,
          "Verify holds the valid 0201 entry only; Finished made over the changed transcript",
          index,
          receiver,
          verifyAt,
          "WAIT_FINISHED",
          "SIGNATURE_INVALID",
          sealed(base, key, 1, VERIFY, single),
          finishedOver(base, finishedAt, Map.of(verifyAt, single)));

      byte[] tag = base.wire.get(finishedAt).clone();
      tag[tag.length - 1] ^= 1;
      cases.add(
          "bad-tag-finished-at-" + receiver,
          "the last byte of the tag XOR 01",
          index,
          receiver,
          finishedAt,
          "WAIT_FINISHED",
          "RECORD_FAILED",
          edited(base, finishedAt, tag));
    }

    cases.add(
        "server-suites-list-changed",
        "ServerHello.suites shortened on the way; the dialer derives other keys, so the Identity of"
            + " the acceptor does not open",
        2,
        "dialer",
        1,
        "WAIT_IDENTITY",
        "RECORD_FAILED",
        edited(light, 1, serverHello(light, b -> b.clearSuites().addSuites(0x0111))),
        whole(light.wire.get(2)));
    cases.add(
        "client-suites-list-changed",
        "ClientHello.suites shortened on the way; the acceptor derives other keys, so the Identity"
            + " of the dialer does not open",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT",
        "RECORD_FAILED",
        edited(node, 0, clientHello(node, b -> b.clearSuites().addSuites(0x0111))),
        whole(node.wire.get(5)));
    cases.add(
        "selected-suite-not-offered",
        "ServerHello.selected_suite = 0113, which was not offered",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "BAD_SELECTED_SUITE",
        edited(light, 1, serverHello(light, b -> b.setSelectedSuite(0x0113))));
    cases.add(
        "share-suite-not-first",
        "ClientHello.share_suite = 0112, the second offered suite",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_SHARE_SUITE",
        edited(node, 0, clientHello(node, b -> b.setShareSuite(0x0112))));
    cases.add(
        "duplicate-suite-in-client-hello",
        "ClientHello.suites = 0111 0112 0111",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "DUPLICATE_SUITE",
        edited(node, 0, clientHello(node, b -> b.addSuites(0x0111))));
    cases.add(
        "duplicate-suite-in-server-hello",
        "ServerHello.suites = 0111 0112 0111",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "DUPLICATE_SUITE",
        edited(light, 1, serverHello(light, b -> b.addSuites(0x0111))));
    for (int change : new int[] {-1, 1}) {
      String suffix = change < 0 ? "short" : "long";
      cases.add(
          "kem-public-too-" + suffix,
          "ClientHello.kem_public of " + (1600 + change) + " bytes",
          0,
          "acceptor",
          0,
          "WAIT_CLIENT_HELLO",
          "KEM_WRONG_LENGTH",
          edited(
              node, 0, clientHello(node, b -> b.setKemPublic(resized(b.getKemPublic(), change)))));
      cases.add(
          "kem-ciphertext-too-" + suffix,
          "ServerHello.kem_ciphertext of " + (1600 + change) + " bytes",
          2,
          "dialer",
          1,
          "WAIT_SERVER_HELLO",
          "KEM_WRONG_LENGTH",
          edited(
              light,
              1,
              serverHello(light, b -> b.setKemCiphertext(resized(b.getKemCiphertext(), change)))));
    }

    cases.add(
        "light-client-sends-identity",
        "a light client (client_type 1) sends an Identity with a ref, sealed correctly; refused by"
            + " its type",
        2,
        "acceptor",
        5,
        "WAIT_CLIENT",
        "UNEXPECTED_TYPE",
        sealed(light, "clientHandshake", 0, IDENTITY, node.bodies.get(5)));
    cases.add(
        "need-bundle-after-done-at-acceptor",
        "NeedBundle under the dialer's handshake key after the acceptor has finished",
        0,
        "acceptor",
        8,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(node, "clientHandshake", 3, NEED_BUNDLE, new byte[0]));
    cases.add(
        "need-bundle-after-traffic-at-dialer",
        "NeedBundle under the acceptor's handshake key after the dialer has opened a traffic frame",
        0,
        "dialer",
        9,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(node, "serverHandshake", 3, NEED_BUNDLE, new byte[0]));
    cases.add(
        "body-in-ping",
        "PING with the plaintext body 00",
        2,
        "dialer",
        6,
        "DONE",
        "BODY_NOT_EMPTY",
        sealed(light, "serverTraffic", 0, PING, new byte[1]));
    cases.add(
        "body-in-pong",
        "PONG with the plaintext body 00",
        0,
        "acceptor",
        9,
        "DONE",
        "BODY_NOT_EMPTY",
        sealed(node, "clientTraffic", 0, PONG, new byte[1]));
    byte[] ping = light.wire.get(6).clone();
    ping[ping.length - 1] ^= 1;
    cases.add(
        "bad-tag-ping",
        "the last byte of the tag XOR 01",
        2,
        "dialer",
        6,
        "DONE",
        "RECORD_FAILED",
        edited(light, 6, ping));

    cases.oversize(CLIENT_HELLO, "acceptor", 0, "WAIT_CLIENT_HELLO");
    cases.oversize(SERVER_HELLO, "dialer", 1, "WAIT_SERVER_HELLO");
    cases.oversize(IDENTITY, "dialer", 2, "WAIT_IDENTITY");
    cases.oversize(VERIFY, "dialer", 3, "WAIT_VERIFY");
    cases.oversize(FINISHED, "dialer", 4, "WAIT_FINISHED");
    cases.oversize(NEED_BUNDLE, "acceptor", 5, "WAIT_CLIENT");
    cases.oversize(PING, "dialer", 6, "DONE");
    cases.oversize(PONG, "acceptor", 9, "DONE");
    cases.oversize(UNKNOWN_TYPE, "dialer", 6, "DONE");

    cases.add(
        "identity-shorter-than-tag",
        "header of an encrypted frame with length 15, one less than the tag",
        2,
        "dialer",
        2,
        "WAIT_IDENTITY",
        "FRAME_TOO_SHORT",
        whole(header(IDENTITY, 15)));
    cases.add(
        "ping-shorter-than-tag",
        "header of an encrypted frame with length 0",
        2,
        "dialer",
        6,
        "DONE",
        "FRAME_TOO_SHORT",
        whole(header(PING, 0)));

    byte[] ref = light.bodies.get(2);
    byte[] both =
        Identity.newBuilder()
            .setSignedKeyBundle(ByteString.copyFrom(new byte[1]))
            .setKeyBundleRef(identity(ref).getKeyBundleRef())
            .build()
            .toByteArray();
    cases.add(
        "identity-both-fields",
        "Identity with signed_key_bundle = 00 and the valid ref; sealed correctly",
        2,
        "dialer",
        2,
        "WAIT_IDENTITY",
        "BAD_IDENTITY",
        sealed(light, "serverHandshake", 0, IDENTITY, both));
    cases.add(
        "identity-no-field",
        "Identity with an empty body; sealed correctly",
        2,
        "dialer",
        2,
        "WAIT_IDENTITY",
        "BAD_IDENTITY",
        sealed(light, "serverHandshake", 0, IDENTITY, new byte[0]));

    cases.add(
        "need-bundle-at-light-client",
        "NeedBundle under the acceptor's handshake key after a light client has finished; it has no"
            + " bundle to give",
        2,
        "dialer",
        6,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(light, "serverHandshake", 3, NEED_BUNDLE, new byte[0]));
    cases.add(
        "second-need-bundle-at-acceptor",
        "two NeedBundle of the dialer; the first is answered with the bundle, the second refused",
        0,
        "acceptor",
        5,
        "WAIT_CLIENT",
        "UNEXPECTED_TYPE",
        sealed(node, "clientHandshake", 0, NEED_BUNDLE, new byte[0]),
        sealed(node, "clientHandshake", 1, NEED_BUNDLE, new byte[0]));
    cases.add(
        "selected-suite-not-share-suite",
        "ServerHello.selected_suite = 0112, offered and listed but without a key share",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "BAD_SELECTED_SUITE",
        edited(light, 1, serverHello(light, b -> b.setSelectedSuite(0x0112))));
    cases.add(
        "server-nonce-too-short",
        "ServerHello.nonce of 31 bytes",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "BAD_NONCE",
        edited(light, 1, serverHello(light, b -> b.setNonce(resized(b.getNonce(), -1)))));
    cases.add(
        "unknown-type-before-finished",
        "a frame of the unknown type 99, sealed correctly, in place of the Finished; unknown types"
            + " are skipped only after the handshake",
        2,
        "dialer",
        4,
        "WAIT_FINISHED",
        "UNEXPECTED_TYPE",
        sealed(light, "serverHandshake", 2, UNKNOWN_TYPE, new byte[16]));
    cases.add(
        "client-hello-after-done",
        "the ClientHello again after the acceptor has finished",
        0,
        "acceptor",
        8,
        "DONE",
        "UNEXPECTED_TYPE",
        edited(node, 0, node.wire.get(0)));
    cases.add(
        "alert-after-done",
        "ALERT under the traffic key: a handshake type, so it is not skipped",
        2,
        "dialer",
        6,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(light, "serverTraffic", 0, ALERT, new byte[0]));

    Signature first = verify(light.bodies.get(3)).getTranscriptSig().getSigs(0);
    Signature second = verify(light.bodies.get(3)).getTranscriptSig().getSigs(1);
    cases.add(
        "signature-entry-twice",
        "Verify holds the 0201 entry twice; refused on arrival",
        2,
        "dialer",
        3,
        "WAIT_VERIFY",
        "BAD_SIGNATURE_BLOCK",
        sealed(light, "serverHandshake", 1, VERIFY, verifyBody(first, first)));
    byte[] damaged = first.getSig().toByteArray();
    damaged[0] ^= 1;
    byte[] wrongSignature =
        verifyBody(first.toBuilder().setSig(ByteString.copyFrom(damaged)).build(), second);
    byte[] wrongMac =
        HandshakeCodecV24.encodeFinished(
            light.schedule.serverFinished(light.hash(3, Map.of(3, wrongSignature))));
    wrongMac[wrongMac.length - 1] ^= 1;
    cases.add(
        "wrong-mac-and-signature-at-dialer",
        "byte 0 of the 0201 signature and the last byte of the MAC over the changed transcript XOR"
            + " 01; the MAC is judged first",
        2,
        "dialer",
        3,
        "WAIT_FINISHED",
        "MAC_MISMATCH",
        edited(light, 3, light.key("serverHandshake", 1).seal(VERIFY, wrongSignature)),
        sealed(light, "serverHandshake", 2, FINISHED, wrongMac));
    ruleCases(cases, node, light, first, second);
    return cases.json;
  }

  /** One case for each further rule a receiver judges a message by. */
  private static void ruleCases(
      MustFail cases, Built node, Built light, Signature first, Signature second)
      throws GeneralSecurityException {
    cases.add(
        "selected-suite-not-listed",
        "ServerHello.suites = 0112, without the selected suite 0111",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "BAD_SELECTED_SUITE",
        edited(light, 1, serverHello(light, b -> b.clearSuites().addSuites(0x0112))));
    cases.add(
        "policy-epoch-zero",
        "ServerHello.policy_epoch = 0, so the field is not serialized",
        2,
        "dialer",
        1,
        "WAIT_SERVER_HELLO",
        "BAD_POLICY_EPOCH",
        edited(light, 1, serverHello(light, b -> b.setPolicyEpoch(0))));
    cases.add(
        "policy-epoch-too-large",
        "ClientHello.policy_epoch = 2^63",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_POLICY_EPOCH",
        edited(node, 0, clientHello(node, b -> b.setPolicyEpoch(Long.MIN_VALUE))));
    cases.add(
        "too-many-suites",
        "ClientHello.suites with 17 different entries: 0111 0112 and 0200 to 020e",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_SUITE_LIST",
        edited(
            node,
            0,
            clientHello(
                node,
                b -> {
                  for (int id = 0x0200; b.getSuitesCount() <= HandshakeCodecV24.MAX_SUITES; id++) {
                    b.addSuites(id);
                  }
                  return b;
                })));
    cases.add(
        "suite-id-too-large",
        "ClientHello.suites = 0111 0112 10000",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_SUITE_ID",
        edited(node, 0, clientHello(node, b -> b.addSuites(0x10000))));
    cases.add(
        "client-type-unknown",
        "ClientHello.client_type = 2",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_CLIENT_TYPE",
        edited(node, 0, clientHello(node, b -> b.setClientType(2))));
    cases.add(
        "listen-port-too-large",
        "ClientHello.listen_port = 65536",
        0,
        "acceptor",
        0,
        "WAIT_CLIENT_HELLO",
        "BAD_LISTEN_PORT",
        edited(node, 0, clientHello(node, b -> b.setListenPort(0x10000))));

    ByteString ref = identity(light.bodies.get(2)).getKeyBundleRef();
    cases.add(
        "identity-ref-too-short",
        "Identity.key_bundle_ref of 39 bytes; sealed correctly",
        2,
        "dialer",
        2,
        "WAIT_IDENTITY",
        "BAD_IDENTITY",
        sealed(light, "serverHandshake", 0, IDENTITY, refBody(resized(ref, -1))));
    byte[] seqZero = ref.toByteArray();
    Arrays.fill(seqZero, seqZero.length - Long.BYTES, seqZero.length, (byte) 0);
    cases.add(
        "identity-ref-seq-zero",
        "Identity.key_bundle_ref with seq 0; sealed correctly",
        2,
        "dialer",
        2,
        "WAIT_IDENTITY",
        "BAD_IDENTITY",
        sealed(light, "serverHandshake", 0, IDENTITY, refBody(ByteString.copyFrom(seqZero))));

    // appended, so that the edits of the sealed frame stay small
    byte[] extra =
        verifyBody(
            first,
            second,
            Signature.newBuilder()
                .setAlgId(0x0204)
                .setSig(ByteString.copyFrom(new byte[1]))
                .build());
    cases.add(
        "extra-signature-entry",
        "Verify holds both valid entries and a third one, 0204; Finished made over the changed"
            + " transcript",
        2,
        "dialer",
        3,
        "WAIT_FINISHED",
        "SIGNATURE_INVALID",
        edited(light, 3, light.key("serverHandshake", 1).seal(VERIFY, extra)),
        finishedOver(light, 4, Map.of(3, extra)));
    ByteString one = ByteString.copyFrom(new byte[1]);
    cases.add(
        "signature-block-unsorted",
        "Verify holds the entries 0203 0201, each with a signature of one byte; refused on arrival",
        2,
        "dialer",
        3,
        "WAIT_VERIFY",
        "BAD_SIGNATURE_BLOCK",
        sealed(
            light,
            "serverHandshake",
            1,
            VERIFY,
            verifyBody(
                second.toBuilder().setSig(one).build(), first.toBuilder().setSig(one).build())));

    cases.add(
        "policy-offer-after-done",
        "POLICY_OFFER under the traffic key: a handshake type, so it is not skipped",
        2,
        "dialer",
        6,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(light, "serverTraffic", 0, POLICY_OFFER, new byte[0]));
    cases.add(
        "second-need-bundle-at-dialer",
        "two NeedBundle of the acceptor after the dialer has finished; the first is answered with"
            + " the bundle, the second refused",
        0,
        "dialer",
        8,
        "DONE",
        "UNEXPECTED_TYPE",
        sealed(node, "serverHandshake", 3, NEED_BUNDLE, new byte[0]),
        sealed(node, "serverHandshake", 4, NEED_BUNDLE, new byte[0]));
  }

  private static byte[] refBody(ByteString ref) {
    return Identity.newBuilder().setKeyBundleRef(ref).build().toByteArray();
  }

  private static final class MustFail {
    final JsonArray json = new JsonArray();

    void add(
        String name,
        String description,
        int base,
        String receiver,
        int at,
        String state,
        String expect,
        JsonObject... frames) {
      JsonObject c = new JsonObject();
      c.addProperty("name", name);
      c.addProperty("description", description);
      c.addProperty("case", base);
      c.addProperty("receiver", receiver);
      c.addProperty("at", at);
      c.addProperty("state", state);
      JsonObject last = frames[frames.length - 1];
      c.addProperty("message", last.remove("message").getAsString());
      for (JsonObject frame : frames) {
        frame.remove("message");
      }
      JsonArray list = new JsonArray();
      Arrays.stream(frames).forEach(list::add);
      c.add("frames", list);
      c.addProperty("expect", expect);
      json.add(c);
    }

    void oversize(byte type, String receiver, int at, String state) {
      int length = FrameTypeV24.maxLength(type) + 1;
      String kind = type == UNKNOWN_TYPE ? "unknown" : typeName(type).toLowerCase();
      add(
          "oversize-" + kind.replace('_', '-'),
          "header with length " + length + ", one above the limit of the type; no body is needed",
          receiver.equals(DIALER) ? 2 : 0,
          receiver,
          at,
          state,
          "FRAME_TOO_LONG",
          whole(header(type, length)));
    }
  }

  /** A replacement frame given in full; {@code message} is moved to the case by {@code add}. */
  private static JsonObject whole(byte[] wire) {
    JsonObject frame = new JsonObject();
    frame.addProperty("message", typeName(wire[0]));
    frame.addProperty("wire", HEX.formatHex(wire));
    return frame;
  }

  private static JsonObject sealed(Built built, String key, long counter, byte type, byte[] body)
      throws GeneralSecurityException {
    JsonObject frame = new JsonObject();
    frame.addProperty("message", typeName(type));
    frame.addProperty("key", key);
    frame.addProperty("counter", counter);
    frame.addProperty("body", HEX.formatHex(body));
    frame.addProperty("wire", HEX.formatHex(built.key(key, counter).seal(type, body)));
    return frame;
  }

  private static JsonObject finishedOver(Built built, int at, Map<Integer, byte[]> changed)
      throws GeneralSecurityException {
    byte[] th = built.hash(at - 1, changed);
    boolean server = at < 5;
    byte[] mac = server ? built.schedule.serverFinished(th) : built.schedule.clientFinished(th);
    return sealed(
        built,
        server ? "serverHandshake" : "clientHandshake",
        2,
        FINISHED,
        HandshakeCodecV24.encodeFinished(mac));
  }

  /** A replacement frame as the edits that make it from frame {@code base} of the case. */
  private static JsonObject edited(Built built, int base, byte[] wire) {
    JsonObject frame = new JsonObject();
    frame.addProperty("message", typeName(wire[0]));
    frame.addProperty("base", base);
    frame.add("edits", edits(built.wire.get(base), wire));
    return frame;
  }

  /** Ascending, non-overlapping edits; offsets refer to {@code from}. */
  private static JsonArray edits(byte[] from, byte[] to) {
    JsonArray edits = new JsonArray();
    int i = 0;
    int j = 0;
    while (i < from.length || j < to.length) {
      if (i < from.length && j < to.length && from[i] == to[j]) {
        i++;
        j++;
        continue;
      }
      int[] skip = resync(from, i, to, j);
      JsonObject edit = new JsonObject();
      edit.addProperty("offset", i);
      edit.addProperty("delete", skip[0]);
      edit.addProperty("insert", HEX.formatHex(to, j, j + skip[1]));
      edits.add(edit);
      i += skip[0];
      j += skip[1];
    }
    return edits;
  }

  /**
   * The smallest skip in both after which they agree again for a while or to their ends; a shorter
   * while only if there is no longer one.
   */
  private static int[] resync(byte[] from, int i, byte[] to, int j) {
    for (int wanted : new int[] {8, 4}) {
      for (int sum = 1; sum <= 64; sum++) {
        for (int a = Math.max(0, sum - 32); a <= Math.min(sum, 32); a++) {
          int b = sum - a;
          if (i + a > from.length || j + b > to.length) {
            continue;
          }
          int rest = Math.min(from.length - i - a, to.length - j - b);
          boolean ends = from.length - i - a == to.length - j - b;
          int window = Math.min(rest, wanted);
          if ((window == wanted || ends)
              && Arrays.equals(from, i + a, i + a + window, to, j + b, j + b + window)) {
            return new int[] {a, b};
          }
        }
      }
    }
    return new int[] {from.length - i, to.length - j};
  }

  /** The bytes of a replacement frame of a must-fail case. */
  static byte[] replacement(JsonObject vector, JsonObject frame) {
    if (frame.has("wire")) {
      return hex(frame, "wire");
    }
    byte[] base =
        hex(
            vector.getAsJsonArray("frames").get(frame.get("base").getAsInt()).getAsJsonObject(),
            "wire");
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int at = 0;
    for (var element : frame.getAsJsonArray("edits")) {
      JsonObject edit = element.getAsJsonObject();
      int offset = edit.get("offset").getAsInt();
      out.write(base, at, offset - at);
      out.writeBytes(hex(edit, "insert"));
      at = offset + edit.get("delete").getAsInt();
    }
    out.write(base, at, base.length - at);
    return out.toByteArray();
  }

  private static ByteString resized(ByteString bytes, int change) {
    return ByteString.copyFrom(Arrays.copyOf(bytes.toByteArray(), bytes.size() + change));
  }

  private static byte[] clientHello(Built built, UnaryOperator<ClientHello.Builder> change) {
    try {
      ClientHello hello = ClientHello.parseFrom(built.bodies.get(0));
      return HandshakeCodecV24.frame(
          CLIENT_HELLO, change.apply(hello.toBuilder()).build().toByteArray());
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] serverHello(Built built, UnaryOperator<ServerHello.Builder> change) {
    ServerHello hello = serverHello(built.bodies.get(1));
    return HandshakeCodecV24.frame(
        SERVER_HELLO, change.apply(hello.toBuilder()).build().toByteArray());
  }

  private static ServerHello serverHello(byte[] body) {
    try {
      return ServerHello.parseFrom(body);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Identity identity(byte[] body) {
    try {
      return Identity.parseFrom(body);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Verify verify(byte[] body) {
    try {
      return Verify.parseFrom(body);
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] verifyBody(Signature... entries) {
    return Verify.newBuilder()
        .setTranscriptSig(SignatureBlock.newBuilder().addAllSigs(List.of(entries)))
        .build()
        .toByteArray();
  }

  // ================================================================ helpers

  private static byte[] header(byte type, int length) {
    return ByteBuffer.allocate(FrameReaderV24.HEADER_LENGTH).put(type).putInt(length).array();
  }

  private static byte[] body(byte[] wire) {
    return Arrays.copyOfRange(wire, FrameReaderV24.HEADER_LENGTH, wire.length);
  }

  static FrameReaderV24.Frame parsed(byte[] wire) {
    return new FrameReaderV24.Frame(wire[0], body(wire));
  }

  static String typeName(byte type) {
    return switch (type) {
      case CLIENT_HELLO -> "CLIENT_HELLO";
      case SERVER_HELLO -> "SERVER_HELLO";
      case POLICY_OFFER -> "POLICY_OFFER";
      case IDENTITY -> "IDENTITY";
      case NEED_BUNDLE -> "NEED_BUNDLE";
      case VERIFY -> "VERIFY";
      case FINISHED -> "FINISHED";
      case PING -> "PING";
      case PONG -> "PONG";
      case ALERT -> "ALERT";
      default -> "UNKNOWN";
    };
  }

  private static byte[] derive(String field, int index, int length) {
    byte[] input =
        ("rp-crypto-vectors-v1/" + FILE + "/" + field + "/" + index)
            .getBytes(StandardCharsets.US_ASCII);
    SHAKEDigest shake = new SHAKEDigest(256);
    shake.update(input, 0, input.length);
    byte[] out = new byte[length];
    shake.doFinal(out, 0, length);
    return out;
  }

  static byte[] hex(JsonObject object, String field) {
    return HEX.parseHex(object.get(field).getAsString());
  }

  static JsonObject parse(String file) {
    return JsonParser.parseString(resource(file)).getAsJsonObject();
  }

  static String resource(String file) {
    String path = "/crypto-vectors/" + file;
    try (InputStream in = HandshakeVectors.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new AssertionError(path + " is missing");
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
