package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.ALERT;
import static im.redpanda.transport.v24.FrameTypeV24.CLIENT_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.FINISHED;
import static im.redpanda.transport.v24.FrameTypeV24.IDENTITY;
import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.POLICY_OFFER;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static im.redpanda.transport.v24.FrameTypeV24.VERIFY;
import static im.redpanda.transport.v24.HandshakeVectors.hex;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.CryptoPolicy;
import im.redpanda.crypto.proto.ServerHello;
import im.redpanda.crypto.proto.SigSet;
import im.redpanda.crypto.proto.SuiteRule;
import im.redpanda.crypto.provider.bc.DeterministicCrypto;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.bouncycastle.crypto.digests.SHAKEDigest;

/**
 * Generates {@code crypto-vectors/handshake-v24-flows.json} (format: the {@code README.md} there):
 * two handshakes of production, with real policy services, talk to each other with the draws and
 * nonces fixed, and the must-fail cases are changed copies of those frames.
 */
final class HandshakeFlowVectors {

  static final String FILE = "handshake-v24-flows.json";

  private static final String POLICY_FILE = "policy.json";
  private static final String BUNDLE_FILE = "key-bundle.json";

  private static final long NOW = 1_800_000_000L;
  private static final int LISTEN_PORT = 59558;
  private static final byte UNKNOWN_TYPE = (byte) 0x99;

  /** A suite number no build ships. */
  private static final int FOREIGN_SUITE = 0x7f01;

  /** Bodies longer than this that end in a bundle or a policy are stored as a reference. */
  private static final int LARGE = 2048;

  private static final String DIALER = "dialer";
  private static final String ACCEPTOR = "acceptor";

  private static final SuiteRegistry REGISTRY = Protocol24Suites.registry();
  private static final HexFormat HEX = HexFormat.of();
  private static final Gson GSON =
      new GsonBuilder().setPrettyPrinting().disableHtmlEscaping().serializeNulls().create();

  private static final JsonObject POLICIES = HandshakeVectors.parse(POLICY_FILE);
  private static final JsonObject BUNDLES = HandshakeVectors.parse(BUNDLE_FILE);

  private HandshakeFlowVectors() {}

  // ================================================================ one side of a case

  /** A side of a case, built from its inputs and the two referenced files only. */
  static final class Side {
    final HandshakeV24 handshake;
    final PolicyService policy;

    /** The KEM secret of this side, once it has encapsulated or decapsulated. */
    byte[] secret;

    private Side(JsonObject vector, boolean dialer) {
      JsonObject inputs = vector.getAsJsonObject("inputs");
      JsonObject own = inputs.getAsJsonObject(dialer ? DIALER : ACCEPTOR);
      JsonObject other = inputs.getAsJsonObject(dialer ? ACCEPTOR : DIALER);
      policy = service(own.get("policy").getAsString());
      List<SuiteId> ships = new ArrayList<>();
      own.getAsJsonArray("ships")
          .forEach(id -> ships.add(SuiteId.of(Integer.parseInt(id.getAsString(), 16))));
      BundleVerifier bundles =
          new BundleVerifier(REGISTRY, () -> NOW, algIds -> policy.current().acceptsSigSet(algIds));
      if (own.get("knowsPeer").getAsBoolean()) {
        HandshakeVectors.verified(bundles, other.get("bundle").getAsInt());
      }
      Deque<byte[]> nonces = new ArrayDeque<>();
      // the acceptor draws the nonce of its retry first
      if (own.has("retryNonce")) {
        nonces.add(hex(own, "retryNonce"));
      }
      nonces.add(hex(own, "nonce"));
      HandshakeV24.Environment environment =
          new HandshakeV24.Environment(
              REGISTRY, policies(policy, ships), bundles, nonces::remove, kem(inputs));
      if (own.get("bundle").isJsonNull()) {
        handshake = HandshakeV24.lightClient(environment);
        return;
      }
      IdentitySpeaker speaker = HandshakeVectors.speaker(own.get("bundle").getAsInt());
      handshake =
          dialer
              ? HandshakeV24.dialer(environment, speaker, own.get("listenPort").getAsInt())
              : HandshakeV24.acceptor(environment, speaker);
    }

    private HandshakeV24.KemOps kem(JsonObject inputs) {
      Deque<byte[]> seeds = new ArrayDeque<>();
      seeds.add(hex(inputs, "kemSeed"));
      if (inputs.has("retryKemSeed")) {
        seeds.add(hex(inputs, "retryKemSeed"));
      }
      return new HandshakeV24.KemOps() {
        @Override
        public KeyPair generate(Kem kem) {
          return kem.deriveKeyPair(seeds.remove(), new byte[0]);
        }

        @Override
        public Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
          Encapsulation encapsulation =
              DeterministicCrypto.encapsulatingKem(hex(inputs, "encapsM"), hex(inputs, "encapsSkE"))
                  .encapsulate(publicKey);
          secret = encapsulation.sharedSecret().clone();
          return encapsulation;
        }

        @Override
        public byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
            throws GeneralSecurityException {
          byte[] decapsulated = kem.decapsulate(privateKey, ciphertext);
          secret = decapsulated.clone();
          return decapsulated;
        }
      };
    }
  }

  static Side side(JsonObject vector, boolean dialer) {
    return new Side(vector, dialer);
  }

  private static JsonObject policyEntry(String name) {
    for (var element : POLICIES.getAsJsonArray("policies")) {
      if (element.getAsJsonObject().get("name").getAsString().equals(name)) {
        return element.getAsJsonObject();
      }
    }
    throw new IllegalArgumentException("no policy " + name);
  }

  /** A policy service whose baseline is the named policy, under the test testnet root. */
  private static PolicyService service(String name) {
    JsonObject root = POLICIES.getAsJsonArray("roots").get(0).getAsJsonObject();
    List<byte[]> keys = new ArrayList<>();
    root.getAsJsonArray("members")
        .forEach(member -> keys.add(hex(member.getAsJsonObject(), "publicKey")));
    try {
      RootProfile profile = RootProfile.of(REGISTRY, root.get("profileId").getAsInt(), keys);
      return new PolicyService(
          REGISTRY,
          new TrustedRoot(profile, 1, hex(policyEntry(name), "signedPolicy")),
          new MemoryPolicyStore());
    } catch (InvalidKeyException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The policy of a service as a build sees it that ships only these LINK suites. */
  private static HandshakeV24.Policies policies(PolicyService service, List<SuiteId> ships) {
    return new HandshakeV24.Policies() {
      @Override
      public HandshakeV24.Held current() {
        AppliedPolicy current = service.current();
        return new HandshakeV24.Held(shipping(current, ships), current::signedPolicy);
      }

      @Override
      public PolicyResult accept(byte[] signedPolicy) {
        return service.accept(signedPolicy);
      }
    };
  }

  private static PolicyView shipping(PolicyView policy, List<SuiteId> ships) {
    return new PolicyView() {
      @Override
      public SuiteState stateOf(SuiteId suite) {
        return policy.stateOf(suite);
      }

      @Override
      public List<SuiteId> preferenceOrder(Layer layer) {
        return policy.preferenceOrder(layer).stream().filter(ships::contains).toList();
      }

      @Override
      public List<SuiteId> acceptanceOrder(Layer layer) {
        return policy.acceptanceOrder(layer).stream().filter(ships::contains).toList();
      }

      @Override
      public boolean accepts(SuiteId suite) {
        return ships.contains(suite) && policy.accepts(suite);
      }

      @Override
      public boolean acceptsSigSet(List<AlgId> algIds) {
        return policy.acceptsSigSet(algIds);
      }

      @Override
      public List<Layer> unusableLayers() {
        return policy.unusableLayers();
      }

      @Override
      public long epoch() {
        return policy.epoch();
      }

      @Override
      public boolean testnetRoot() {
        return policy.testnetRoot();
      }
    };
  }

  // ================================================================ the positive cases

  private record Peer(int bundle, String policy, List<Integer> ships, boolean knowsPeer) {}

  /** A light client has bundle -1. */
  private record Spec(
      String name, String description, Peer dialer, Peer acceptor, boolean earlyFrames) {}

  private static final List<Integer> BOTH = List.of(0x0111, 0x0112);
  private static final List<Integer> H1 = List.of(0x0111);
  private static final List<Integer> H2 = List.of(0x0112);
  private static final int LIGHT = -1;

  private static final List<Spec> SPECS =
      List.of(
          new Spec(
              "retry-l-h1-to-l-h2-node-node",
              "The node ships only L-H2: it asks for another key share",
              new Peer(1, "baseline", BOTH, true),
              new Peer(0, "baseline", H2, true),
              false),
          new Spec(
              "retry-l-h2-to-l-h1-node-node",
              "The dialer prefers L-H2, the node ships only L-H1",
              new Peer(0, "switch", BOTH, true),
              new Peer(1, "switch", H1, true),
              false),
          new Spec(
              "retry-l-h1-to-l-h2-light-client",
              "As the first case, from a light client",
              new Peer(LIGHT, "baseline", BOTH, true),
              new Peer(0, "baseline", H2, true),
              false),
          new Spec(
              "retry-l-h2-to-l-h1-light-client",
              "As the second case, from a light client",
              new Peer(LIGHT, "switch", BOTH, true),
              new Peer(1, "switch", H1, true),
              false),
          new Spec(
              "need-bundle-at-dialer",
              "The light client does not have the bundle of the node",
              new Peer(LIGHT, "baseline", BOTH, false),
              new Peer(0, "baseline", BOTH, true),
              false),
          new Spec(
              "need-bundle-at-acceptor-early-frames",
              "The node does not have the bundle of the dialing node and holds its early frames",
              new Peer(1, "switch", BOTH, true),
              new Peer(0, "switch", BOTH, false),
              true),
          new Spec(
              "need-bundle-both-directions",
              "Neither node has the bundle of the other one",
              new Peer(0, "baseline", BOTH, false),
              new Peer(1, "baseline", BOTH, false),
              true),
          new Spec(
              "policy-offer-from-node",
              "The node holds a newer policy than the light client",
              new Peer(LIGHT, "baseline", BOTH, true),
              new Peer(0, "encoding", BOTH, true),
              false),
          new Spec(
              "policy-offer-from-node-after-retry",
              "The newer policy of the node prefers the other suite",
              new Peer(1, "baseline", BOTH, true),
              new Peer(0, "switch", BOTH, true),
              false),
          new Spec(
              "policy-offer-from-dialer",
              "The dialing node holds a newer policy than the node",
              new Peer(0, "encoding", BOTH, true),
              new Peer(1, "baseline", BOTH, true),
              false),
          new Spec(
              "policy-offer-from-dialer-after-retry",
              "The newer policy of the light client prefers a suite the node does not select",
              new Peer(LIGHT, "switch", BOTH, true),
              new Peer(0, "baseline", BOTH, true),
              false),
          new Spec(
              "alert",
              "No common suite, and the node is ahead: the client takes its policy and closes",
              new Peer(LIGHT, "baseline", H1, true),
              new Peer(0, "switch", H2, true),
              false),
          new Spec(
              "alert-answered-by-policy-offer",
              "No common suite, and the node is behind: the client sends its policy",
              new Peer(LIGHT, "switch", H2, true),
              new Peer(0, "baseline", H1, true),
              false),
          new Spec(
              "policy-offer-from-node-to-a-dialer-at-epoch-2",
              "The dialing node holds epoch 2, the node epoch 7",
              new Peer(0, "switch", BOTH, true),
              new Peer(1, "encoding", H2, true),
              false),
          new Spec(
              "alert-at-the-same-epoch",
              "No common suite and both hold the same policy: the client closes",
              new Peer(LIGHT, "baseline", H1, true),
              new Peer(0, "baseline", H2, true),
              false));

  // ================================================================ running a case

  /** One frame on the wire, in the order in which the frames were sent. */
  private static final class Sent {
    final boolean fromDialer;
    final byte[] wire;
    boolean held;
    byte[] plaintext;
    String keyName;
    long counter;

    Sent(boolean fromDialer, byte[] wire) {
      this.fromDialer = fromDialer;
      this.wire = wire;
    }

    byte type() {
      return wire[0];
    }

    byte[] body() {
      return Arrays.copyOfRange(wire, FrameReaderV24.HEADER_LENGTH, wire.length);
    }
  }

  /** A generated case and what the must-fail cases are built from. */
  private static final class Built {
    int index;
    JsonObject json;
    final List<Sent> frames = new ArrayList<>();
    NegotiatedKeys keys;

    Sent frame(int i) {
      return frames.get(i);
    }

    /** The index of the {@code n}-th frame of this type from this side. */
    int find(boolean fromDialer, byte type, int n) {
      int seen = 0;
      for (int i = 0; i < frames.size(); i++) {
        if (frame(i).fromDialer == fromDialer && frame(i).type() == type && seen++ == n) {
          return i;
        }
      }
      throw new IllegalStateException("no such frame");
    }
  }

  private static final class Run {
    final Built built;
    final Deque<Sent> queue = new ArrayDeque<>();

    Run(Built built) {
      this.built = built;
    }

    void collect(Handshakes.End end, boolean fromDialer) {
      for (byte[] wire : end.outbox) {
        Sent sent = new Sent(fromDialer, wire);
        built.frames.add(sent);
        queue.add(sent);
      }
      end.outbox.clear();
    }

    /** Both directions, first sent first delivered, until both are quiet. */
    void pump(Handshakes.End dialer, Handshakes.End acceptor, boolean early) {
      while (!queue.isEmpty()) {
        Sent sent = queue.remove();
        Handshakes.End to = sent.fromDialer ? acceptor : dialer;
        boolean dialerWasLinked = dialer.link != null;
        boolean acceptorWasLinked = acceptor.link != null;
        to.feed(sent.wire);
        collect(to, !sent.fromDialer);
        sent.held = sent.fromDialer && sent.type() == PING && acceptor.link == null;
        sent.held |= sent.fromDialer && sent.type() == UNKNOWN_TYPE && acceptor.link == null;
        if (!dialerWasLinked && dialer.link != null) {
          // a dialer sends traffic right behind its Finished
          dialer.send(PING);
          if (early) {
            seal(dialer, UNKNOWN_TYPE, derive("unknown-body", built.index, 16));
            dialer.send(PING);
          }
          collect(dialer, true);
        }
        if (!acceptorWasLinked && acceptor.link != null) {
          // one PONG for all the PINGs held back
          if (acceptor.traffic.contains(EstablishedV24.Kind.PING)) {
            acceptor.send(PONG);
            collect(acceptor, false);
          }
        } else if (sent.type() == PING && !sent.held && to.link != null) {
          to.send(PONG);
          collect(to, !sent.fromDialer);
        }
      }
    }

    private static void seal(Handshakes.End end, byte type, byte[] body) {
      try {
        end.outbox.add(end.link.seal(type, body));
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  private static Built build(Spec spec, int index) throws GeneralSecurityException {
    Built built = new Built();
    built.index = index;
    JsonObject json = new JsonObject();
    built.json = json;
    json.addProperty("name", spec.name);
    json.addProperty("description", spec.description);
    boolean alert = spec.name.startsWith("alert");
    boolean retry = spec.name.contains("retry");
    json.add("inputs", inputs(spec, index, retry));

    Side dialerSide = side(json, true);
    Side acceptorSide = side(json, false);
    Handshakes.End dialer = new Handshakes.End(DIALER, dialerSide.handshake);
    Handshakes.End acceptor = new Handshakes.End(ACCEPTOR, acceptorSide.handshake);
    Run run = new Run(built);
    dialer.start();
    run.collect(dialer, true);
    run.pump(dialer, acceptor, spec.earlyFrames);
    if (!alert) {
      acceptor.send(PING);
      run.collect(acceptor, false);
      run.pump(dialer, acceptor, spec.earlyFrames);
    }

    JsonObject end = new JsonObject();
    end.addProperty(DIALER, state(dialer));
    end.addProperty(ACCEPTOR, state(acceptor));
    JsonObject epochs = new JsonObject();
    epochs.addProperty(DIALER, dialerSide.policy.current().epoch());
    epochs.addProperty(ACCEPTOR, acceptorSide.policy.current().epoch());

    if (alert) {
      for (Sent sent : built.frames) {
        sent.plaintext = sent.body();
      }
    } else {
      keys(built, acceptorSide.secret);
    }
    JsonArray frames = new JsonArray();
    for (Sent sent : built.frames) {
      JsonObject frame = describe(sent, sent.wire, sent.plaintext);
      if (sent.held) {
        frame.addProperty("held", true);
      }
      frames.add(frame);
    }
    json.add("frames", frames);
    json.add("end", end);
    json.add("policyEpochAfter", epochs);
    if (!alert) {
      JsonObject peers = new JsonObject();
      peers.addProperty(DIALER, peer(dialer));
      peers.addProperty(ACCEPTOR, peer(acceptor));
      json.add("authenticatedPeer", peers);
    }
    return built;
  }

  /** How a side stands: {@code DONE}, its state, or the failure that ended it. */
  static String state(Handshakes.End end) {
    if (end.failure != null) {
      return end.failure.name();
    }
    try {
      var field = HandshakeV24.class.getDeclaredField("state");
      field.setAccessible(true);
      return String.valueOf(field.get(end.handshake));
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String peer(Handshakes.End end) {
    return end.link.peer().map(f -> HEX.formatHex(f.bytes())).orElse(null);
  }

  private static JsonObject inputs(Spec spec, int index, boolean retry) {
    JsonObject inputs = new JsonObject();
    for (boolean dialer : new boolean[] {true, false}) {
      Peer peer = dialer ? spec.dialer : spec.acceptor;
      JsonObject side = new JsonObject();
      if (peer.bundle == LIGHT) {
        side.add("bundle", JsonNull.INSTANCE);
      } else {
        side.addProperty("bundle", peer.bundle);
      }
      if (dialer) {
        side.addProperty("listenPort", peer.bundle == LIGHT ? 0 : LISTEN_PORT);
      }
      side.addProperty("policy", peer.policy);
      JsonArray ships = new JsonArray();
      peer.ships.forEach(id -> ships.add(String.format("%04x", id)));
      side.add("ships", ships);
      side.addProperty("knowsPeer", peer.knowsPeer && (dialer || spec.dialer.bundle != LIGHT));
      side.addProperty(
          "nonce", HEX.formatHex(derive(dialer ? "client-nonce" : "server-nonce", index, 32)));
      if (retry && !dialer) {
        side.addProperty("retryNonce", HEX.formatHex(derive("retry-server-nonce", index, 32)));
      }
      inputs.add(dialer ? DIALER : ACCEPTOR, side);
    }
    inputs.addProperty("earlyFrames", spec.earlyFrames);
    inputs.addProperty("kemSeed", HEX.formatHex(derive("kem-seed", index, 32)));
    if (retry) {
      inputs.addProperty("retryKemSeed", HEX.formatHex(derive("retry-kem-seed", index, 32)));
    }
    // after an Alert nobody encapsulates
    if (!spec.name.startsWith("alert")) {
      inputs.addProperty("encapsM", HEX.formatHex(derive("encaps-m", index, 32)));
      inputs.addProperty("encapsSkE", HEX.formatHex(derive("encaps-sk-e", index, 32)));
    }
    return inputs;
  }

  // ================================================================ keys and transcript

  /** The record keys of a case and its transcript, recomputed from the frames. */
  private static final class NegotiatedKeys {
    NegotiatedSuite suite;
    KeyScheduleV24 schedule;
    KeyScheduleV24.Traffic traffic;
    final Map<String, RecordKeyV24> keys = new LinkedHashMap<>();

    /** The transcript input after each of its frames, by frame index. */
    final NavigableMap<Integer, byte[]> transcript = new TreeMap<>();

    /** A copy of a key that stands at {@code counter}. */
    RecordKeyV24 key(String name, long counter) {
      RecordKeyV24 key = keys.get(name);
      return new RecordKeyV24(suite.suite().aead(), key.key(), key.iv(), suite.tag(), counter);
    }

    byte[] hash(byte[] input) {
      return suite.suite().kdf().hash(input);
    }

    byte[] hashThrough(int frame) {
      return hash(transcript.get(frame));
    }
  }

  private static boolean plaintext(byte type) {
    return type == CLIENT_HELLO || type == SERVER_HELLO || type == POLICY_OFFER || type == ALERT;
  }

  /**
   * Walks the frames of a case: the transcript as SPEC-crypto-agility §4.2 has it, and every
   * encrypted frame opened with the key and counter that are written into the file. A side that had
   * used another key or counter would have made a frame that does not open here.
   */
  private static void keys(Built built, byte[] secret) throws GeneralSecurityException {
    NegotiatedKeys keys = new NegotiatedKeys();
    built.keys = keys;
    TranscriptV24 transcript = new TranscriptV24();
    Map<String, Long> counters = new LinkedHashMap<>();
    int selected = 0;
    for (int i = 0; i < built.frames.size(); i++) {
      if (built.frame(i).type() == SERVER_HELLO) {
        selected = serverHello(built.frame(i).body()).getSelectedSuite();
      }
    }
    keys.suite = Negotiated.of(REGISTRY, SuiteId.of(selected));
    built.json.addProperty("suite", String.format("%04x", selected));
    built.json.addProperty("kemSharedSecret", HEX.formatHex(secret));
    JsonArray hashes = new JsonArray();
    for (int i = 0; i < built.frames.size(); i++) {
      Sent sent = built.frame(i);
      byte type = sent.type();
      boolean inTranscript = false;
      if (plaintext(type)) {
        sent.plaintext = sent.body();
        if (type != POLICY_OFFER) {
          inTranscript = true;
          if (type == SERVER_HELLO && serverHello(sent.plaintext).getRetry()) {
            transcript.retry(keys.suite.suite().kdf());
          }
          transcript.append(type, sent.plaintext);
          if (type == SERVER_HELLO && !serverHello(sent.plaintext).getRetry()) {
            keys.schedule =
                new KeyScheduleV24(
                    keys.suite, secret.clone(), transcript.hash(keys.suite.suite().kdf()));
            keys.keys.put("clientHandshake", keys.schedule.clientHandshake());
            keys.keys.put("serverHandshake", keys.schedule.serverHandshake());
          }
        }
      } else {
        boolean handshake = FrameTypeV24.isHandshake(type);
        if (!handshake && keys.traffic == null) {
          keys.traffic = keys.schedule.traffic(transcript.hash(keys.suite.suite().kdf()));
          keys.keys.put("clientTraffic", keys.traffic.client());
          keys.keys.put("serverTraffic", keys.traffic.server());
        }
        sent.keyName =
            (sent.fromDialer ? "client" : "server") + (handshake ? "Handshake" : "Traffic");
        sent.counter = counters.merge(sent.keyName, 1L, Long::sum) - 1;
        sent.plaintext =
            keys.key(sent.keyName, sent.counter).open(new FrameReaderV24.Frame(type, sent.body()));
        inTranscript =
            type == VERIFY
                || type == FINISHED
                || (type == IDENTITY && sent.plaintext.length < LARGE);
        if (inTranscript) {
          transcript.append(type, sent.plaintext);
        }
      }
      if (inTranscript) {
        keys.transcript.put(i, transcript.bytes());
        JsonObject hash = new JsonObject();
        hash.addProperty("through", i);
        hash.addProperty("th", HEX.formatHex(transcript.hash(keys.suite.suite().kdf())));
        hashes.add(hash);
      }
    }
    built.json.add("transcriptHashes", hashes);
    JsonObject secrets = new JsonObject();
    keys.keys.forEach(
        (name, key) -> {
          JsonObject entry = new JsonObject();
          entry.addProperty("key", HEX.formatHex(key.key()));
          entry.addProperty("iv", HEX.formatHex(key.iv()));
          secrets.add(name, entry);
        });
    for (String side : List.of("server", "client")) {
      // the Finished keys are not handed out: recompute them as the schedule does
      secrets.addProperty(side + "FinishedKey", HEX.formatHex(finishedKey(built, side)));
    }
    built.json.add("keys", secrets);
  }

  /** {@code Expand(handshake secret, "rp24 s fin" resp. "rp24 c fin")}. */
  private static byte[] finishedKey(Built built, String side) {
    var kdf = built.keys.suite.suite().kdf();
    byte[] zero = new byte[kdf.hashLength()];
    byte[] empty = kdf.hash(new byte[0]);
    int id = Integer.parseInt(built.json.get("suite").getAsString(), 16);
    byte[] early = kdf.extract(zero, zero);
    byte[] derived = kdf.expand(early, info(id, "rp24 derived", empty, zero.length), zero.length);
    byte[] handshake = kdf.extract(derived, hex(built.json, "kemSharedSecret"));
    byte[] key =
        kdf.expand(
            handshake,
            info(id, "rp24 " + side.charAt(0) + " fin", new byte[0], zero.length),
            zero.length);
    byte[] mac =
        side.equals("server")
            ? built.keys.schedule.serverFinished(empty)
            : built.keys.schedule.clientFinished(empty);
    assertThat(hmacSha512(key, empty)).isEqualTo(mac);
    return key;
  }

  private static byte[] hmacSha512(byte[] key, byte[] message) {
    try {
      Mac mac = Mac.getInstance("HmacSHA512");
      mac.init(new SecretKeySpec(key, "HmacSHA512"));
      return mac.doFinal(message);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] info(int suite, String label, byte[] context, int length) {
    byte[] ascii = label.getBytes(StandardCharsets.US_ASCII);
    return ByteBuffer.allocate(6 + ascii.length + context.length)
        .putShort((short) length)
        .putShort((short) suite)
        .put((byte) ascii.length)
        .put(ascii)
        .put((byte) context.length)
        .put(context)
        .array();
  }

  // ================================================================ frames in the file

  /**
   * One frame as the file has it. {@code plaintext} is the body before encryption; a body that ends
   * in a bundle or a policy of the referenced files is stored as its first bytes and the reference.
   */
  private static JsonObject describe(Sent sent, byte[] wire, byte[] plaintext) {
    JsonObject frame = new JsonObject();
    frame.addProperty("direction", sent.fromDialer ? "dialer-to-acceptor" : "acceptor-to-dialer");
    frame.addProperty("type", HandshakeVectors.typeName(wire[0]));
    if (sent.keyName != null) {
      frame.addProperty("key", sent.keyName);
      frame.addProperty("counter", sent.counter);
    }
    body(frame, wire, plaintext, sent.keyName != null);
    if (!FrameTypeV24.isHandshake(wire[0])) {
      frame.addProperty(
          "received", wire[0] == PING ? "PING" : wire[0] == PONG ? "PONG" : "SKIPPED");
    }
    return frame;
  }

  private static void body(JsonObject frame, byte[] wire, byte[] plaintext, boolean sealed) {
    // a Verify is large too, but it is nowhere else
    Reference reference =
        plaintext.length < LARGE || wire[0] == VERIFY ? null : reference(plaintext);
    if (reference == null) {
      if (sealed) {
        frame.addProperty("body", HEX.formatHex(plaintext));
      }
      frame.addProperty("wire", HEX.formatHex(wire));
      return;
    }
    frame.addProperty("bodyPrefix", HEX.formatHex(plaintext, 0, reference.prefix));
    frame.add("bodyRef", reference.json);
    frame.addProperty("wireLength", wire.length);
    frame.addProperty("wireSha256", sha256(wire));
  }

  private record Reference(JsonObject json, int prefix) {}

  private static Reference reference(byte[] body) {
    for (var element : POLICIES.getAsJsonArray("policies")) {
      JsonObject policy = element.getAsJsonObject();
      byte[] bytes = hex(policy, "signedPolicy");
      if (endsWith(body, bytes)) {
        JsonObject json = new JsonObject();
        json.addProperty("file", POLICY_FILE);
        json.addProperty("policy", policy.get("name").getAsString());
        return new Reference(json, body.length - bytes.length);
      }
    }
    JsonArray bundles = BUNDLES.getAsJsonArray("bundles");
    for (int i = 0; i < bundles.size(); i++) {
      byte[] bytes = hex(bundles.get(i).getAsJsonObject(), "signedBundle");
      if (endsWith(body, bytes)) {
        JsonObject json = new JsonObject();
        json.addProperty("file", BUNDLE_FILE);
        json.addProperty("bundle", i);
        return new Reference(json, body.length - bytes.length);
      }
    }
    throw new IllegalStateException("a large body that names nothing");
  }

  private static boolean endsWith(byte[] body, byte[] end) {
    return body.length >= end.length
        && Arrays.equals(body, body.length - end.length, body.length, end, 0, end.length);
  }

  private static byte[] referenced(JsonObject reference) {
    if (reference.has("policy")) {
      return hex(policyEntry(reference.get("policy").getAsString()), "signedPolicy");
    }
    return hex(
        BUNDLES.getAsJsonArray("bundles").get(reference.get("bundle").getAsInt()).getAsJsonObject(),
        "signedBundle");
  }

  private static String sha256(byte[] bytes) {
    try {
      return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The plaintext body of a frame that has one in the file. */
  static byte[] plaintextOf(JsonObject frame) {
    if (frame.has("bodyRef")) {
      byte[] prefix = hex(frame, "bodyPrefix");
      byte[] rest = referenced(frame.getAsJsonObject("bodyRef"));
      byte[] body = Arrays.copyOf(prefix, prefix.length + rest.length);
      System.arraycopy(rest, 0, body, prefix.length, rest.length);
      return body;
    }
    if (frame.has("body")) {
      return hex(frame, "body");
    }
    byte[] wire = hex(frame, "wire");
    return Arrays.copyOfRange(wire, FrameReaderV24.HEADER_LENGTH, wire.length);
  }

  /**
   * The bytes of a frame of the file, of a case or of a must-fail case: as stored, built from the
   * referenced bytes (and sealed with the key of the case), or edited from a frame of the case.
   */
  static byte[] wireOf(JsonObject vector, JsonObject frame) {
    if (frame.has("base")) {
      byte[] base =
          wireOf(
              vector,
              vector.getAsJsonArray("frames").get(frame.get("base").getAsInt()).getAsJsonObject());
      return edit(base, frame.getAsJsonArray("edits"));
    }
    if (frame.has("wire")) {
      return hex(frame, "wire");
    }
    byte[] body = plaintextOf(frame);
    byte type = typeOf(frame.get("type").getAsString());
    byte[] wire;
    if (frame.has("key")) {
      JsonObject key =
          vector.getAsJsonObject("keys").getAsJsonObject(frame.get("key").getAsString());
      var suite =
          Negotiated.of(
              REGISTRY, SuiteId.of(Integer.parseInt(vector.get("suite").getAsString(), 16)));
      try {
        wire =
            new RecordKeyV24(
                    suite.suite().aead(),
                    hex(key, "key"),
                    hex(key, "iv"),
                    suite.tag(),
                    frame.get("counter").getAsLong())
                .seal(type, body);
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
    } else {
      wire = HandshakeCodecV24.frame(type, body);
    }
    assertThat(wire).hasSize(frame.get("wireLength").getAsInt());
    assertThat(sha256(wire)).isEqualTo(frame.get("wireSha256").getAsString());
    return wire;
  }

  private static byte[] edit(byte[] base, JsonArray edits) {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    int at = 0;
    for (var element : edits) {
      JsonObject edit = element.getAsJsonObject();
      int offset = edit.get("offset").getAsInt();
      out.write(base, at, offset - at);
      out.writeBytes(hex(edit, "insert"));
      at = offset + edit.get("delete").getAsInt();
    }
    out.write(base, at, base.length - at);
    return out.toByteArray();
  }

  private static byte typeOf(String name) {
    for (int type = 0; type < 256; type++) {
      if (HandshakeVectors.typeName((byte) type).equals(name)) {
        return (byte) type;
      }
    }
    throw new IllegalArgumentException(name);
  }

  // ================================================================ must-fail cases

  private static final class MustFail {
    final JsonArray all = new JsonArray();
    final List<Built> built;

    MustFail(List<Built> built) {
      this.built = built;
    }

    Built of(String name) {
      return built.stream()
          .filter(b -> b.json.get("name").getAsString().equals(name))
          .findFirst()
          .orElseThrow();
    }

    void add(
        String name,
        String description,
        Built base,
        boolean atDialer,
        int at,
        String state,
        HandshakeFailureV24 expect,
        JsonObject... frames) {
      JsonObject entry = new JsonObject();
      entry.addProperty("name", name);
      entry.addProperty("description", description);
      entry.addProperty("case", base.index);
      entry.addProperty("receiver", atDialer ? DIALER : ACCEPTOR);
      entry.addProperty("at", at);
      JsonArray list = new JsonArray();
      for (JsonObject frame : frames) {
        list.add(frame);
      }
      entry.add("frames", list);
      entry.addProperty("state", state);
      entry.addProperty("expect", expect.name());
      entry.addProperty("policyEpochAfter", epochAfter(base, atDialer, at, frames));
      all.add(entry);
    }

    /** The epoch the policy service of the receiver holds once it has taken the frames. */
    private static long epochAfter(Built built, boolean atDialer, int at, JsonObject... frames) {
      Side side = side(built.json, atDialer);
      Handshakes.End end = new Handshakes.End(atDialer ? DIALER : ACCEPTOR, side.handshake);
      end.start();
      for (int i = 0; i < at; i++) {
        if (built.frame(i).fromDialer != atDialer) {
          end.feed(built.frame(i).wire);
        }
      }
      for (JsonObject frame : frames) {
        end.feed(wireOf(built.json, frame));
      }
      return side.policy.current().epoch();
    }

    /** Frames that are all taken: how the receiver stands afterwards. */
    void goesOn(
        String name,
        String description,
        Built base,
        boolean atDialer,
        int at,
        String state,
        long policyEpoch,
        JsonObject... frames) {
      JsonObject entry = new JsonObject();
      entry.addProperty("name", name);
      entry.addProperty("description", description);
      entry.addProperty("case", base.index);
      entry.addProperty("receiver", atDialer ? DIALER : ACCEPTOR);
      entry.addProperty("at", at);
      JsonArray list = new JsonArray();
      for (JsonObject frame : frames) {
        list.add(frame);
      }
      entry.add("frames", list);
      entry.addProperty("state", state);
      entry.addProperty("policyEpoch", policyEpoch);
      all.add(entry);
    }
  }

  /** Frame {@code index} of the case again, with edits that make {@code wire} of it. */
  private static JsonObject edited(Built built, int index, byte[] wire) {
    JsonObject frame = new JsonObject();
    frame.addProperty("base", index);
    frame.add("edits", HandshakeVectors.edits(built.frame(index).wire, wire));
    return frame;
  }

  private static JsonObject unchanged(Built built, int index) {
    return edited(built, index, built.frame(index).wire);
  }

  private static JsonObject whole(byte[] wire) {
    JsonObject frame = new JsonObject();
    frame.addProperty("wire", HEX.formatHex(wire));
    return frame;
  }

  /** A frame sealed with a key of the case. */
  private static JsonObject sealed(Built built, String key, long counter, byte type, byte[] body)
      throws GeneralSecurityException {
    byte[] wire = built.keys.key(key, counter).seal(type, body.clone());
    JsonObject frame = new JsonObject();
    frame.addProperty("type", HandshakeVectors.typeName(type));
    frame.addProperty("key", key);
    frame.addProperty("counter", counter);
    body(frame, wire, body, true);
    return frame;
  }

  private static byte[] clientHello(
      Built built, int index, UnaryOperator<ClientHello.Builder> change) {
    try {
      ClientHello hello = ClientHello.parseFrom(built.frame(index).body());
      return HandshakeCodecV24.frame(
          CLIENT_HELLO, change.apply(hello.toBuilder()).build().toByteArray());
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] serverHello(
      Built built, int index, UnaryOperator<ServerHello.Builder> change) {
    ServerHello hello = serverHello(built.frame(index).body());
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

  private static byte[] header(byte type, int length) {
    return ByteBuffer.allocate(FrameReaderV24.HEADER_LENGTH).put(type).putInt(length).array();
  }

  private static JsonArray mustFail(List<Built> built) throws GeneralSecurityException {
    MustFail cases = new MustFail(built);
    retryAtDialer(cases);
    retryAtAcceptor(cases);
    alerts(cases);
    offers(cases);
    bundles(cases);
    offeredPolicies(cases);
    rejectedAlert(cases);
    higherSeq(cases);
    return cases.all;
  }

  private static void retryAtDialer(MustFail cases) throws GeneralSecurityException {
    // frames: ClientHello, retry, ClientHello, ServerHello, Identity, Verify, Finished
    Built light = cases.of("retry-l-h1-to-l-h2-light-client");
    String afterRetry = "WAIT_SERVER_HELLO";
    cases.add(
        "second-retry",
        "After the second ClientHello, a retry again, now back to the first suite",
        light,
        true,
        3,
        afterRetry,
        HandshakeFailureV24.BAD_RETRY,
        whole(serverHello(light, 1, h -> h.setSelectedSuite(0x0111).addSuites(0x0111))));
    cases.add(
        "retry-to-used-share",
        "A retry to the suite the dialer has sent its key share for",
        light,
        true,
        1,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.BAD_SELECTED_SUITE,
        whole(serverHello(light, 1, h -> h.setSelectedSuite(0x0111).addSuites(0x0111))));
    cases.add(
        "retry-to-suite-not-offered",
        "A retry to a suite the node lists and the dialer has not offered",
        light,
        true,
        1,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.BAD_SELECTED_SUITE,
        whole(
            serverHello(
                light, 1, h -> h.setSelectedSuite(FOREIGN_SUITE).addSuites(FOREIGN_SUITE))));
    cases.add(
        "retry-with-ciphertext",
        "A retry carries no kem_ciphertext",
        light,
        true,
        1,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.KEM_WRONG_LENGTH,
        whole(serverHello(light, 1, h -> h.setKemCiphertext(ByteString.copyFrom(new byte[32])))));
    cases.add(
        "final-hello-suites-differ",
        "The final ServerHello lists other suites than the retry",
        light,
        true,
        3,
        afterRetry,
        HandshakeFailureV24.BAD_RETRY,
        edited(light, 3, serverHello(light, 3, h -> h.addSuites(FOREIGN_SUITE))));
    cases.add(
        "final-hello-epoch-differs",
        "The final ServerHello names another policy_epoch than the retry",
        light,
        true,
        3,
        afterRetry,
        HandshakeFailureV24.BAD_RETRY,
        edited(light, 3, serverHello(light, 3, h -> h.setPolicyEpoch(h.getPolicyEpoch() + 1))));
    cases.add(
        "final-hello-selects-first-suite",
        "The final ServerHello selects the suite of the first key share",
        light,
        true,
        3,
        afterRetry,
        HandshakeFailureV24.BAD_SELECTED_SUITE,
        edited(light, 3, serverHello(light, 3, h -> h.setSelectedSuite(0x0111))));

    // the node has not seen the first ClientHello, nor made the retry
    byte[] forged = clientHello(light, 2, h -> h.clearSuites().addSuites(0x0112));
    JsonObject accepting = light.json.deepCopy();
    JsonObject acceptor = accepting.getAsJsonObject("inputs").getAsJsonObject(ACCEPTOR);
    acceptor.remove("retryNonce");
    Handshakes.End node = new Handshakes.End(ACCEPTOR, side(accepting, false).handshake);
    node.start();
    node.feed(forged);
    assertThat(node.failure).isNull();
    cases.add(
        "injected-retry",
        "The retry was put in by a third party, which passed the second ClientHello on as a first"
            + " one: the node's keys come from another transcript",
        light,
        true,
        1,
        "WAIT_IDENTITY",
        HandshakeFailureV24.RECORD_FAILED,
        unchanged(light, 1),
        whole(node.outbox.get(0)),
        whole(node.outbox.get(1)));

    int finished = light.find(false, FINISHED, 0);
    byte[] transcript = light.keys.transcript.get(light.find(false, VERIFY, 0));
    byte[] withoutFirst =
        Arrays.copyOfRange(
            transcript, light.keys.suite.suite().kdf().hashLength(), transcript.length);
    cases.add(
        "finished-over-transcript-without-retry-hash",
        "The node's Finished is computed over a transcript without H(first ClientHello)",
        light,
        true,
        finished,
        "WAIT_FINISHED",
        HandshakeFailureV24.MAC_MISMATCH,
        sealed(
            light,
            "serverHandshake",
            light.frame(finished).counter,
            FINISHED,
            HandshakeCodecV24.encodeFinished(
                light.keys.schedule.serverFinished(light.keys.hash(withoutFirst)))));
  }

  private static void retryAtAcceptor(MustFail cases) {
    Built node = cases.of("retry-l-h1-to-l-h2-node-node");
    record Change(
        String name,
        String description,
        UnaryOperator<ClientHello.Builder> change,
        HandshakeFailureV24 expect) {}
    List<Change> changes =
        List.of(
            new Change(
                "second-hello-client-type",
                "client_type differs",
                h -> h.setClientType(1),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-suites-reordered",
                "The offer is reordered to start with the selected suite",
                h -> h.clearSuites().addSuites(0x0112).addSuites(0x0111),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-suites-shortened",
                "The offer is shortened to the selected suite",
                h -> h.clearSuites().addSuites(0x0112),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-epoch",
                "policy_epoch differs",
                h -> h.setPolicyEpoch(h.getPolicyEpoch() + 1),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-nonce",
                "nonce differs",
                h -> h.setNonce(ByteString.copyFrom(new byte[32])),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-listen-port",
                "listen_port differs",
                h -> h.setListenPort(h.getListenPort() + 1),
                HandshakeFailureV24.BAD_RETRY),
            new Change(
                "second-hello-share-suite",
                "share_suite is not the selected_suite of the retry",
                h -> h.setShareSuite(0x0111),
                HandshakeFailureV24.BAD_SHARE_SUITE),
            new Change(
                "second-hello-kem-public-length",
                "kem_public is one byte short",
                h -> h.setKemPublic(h.getKemPublic().substring(1)),
                HandshakeFailureV24.KEM_WRONG_LENGTH));
    for (Change change : changes) {
      cases.add(
          change.name,
          change.description,
          node,
          false,
          2,
          "WAIT_SECOND_HELLO",
          change.expect,
          edited(node, 2, clientHello(node, 2, change.change)));
    }
    cases.add(
        "third-client-hello",
        "Another ClientHello after the node has answered the second one",
        node,
        false,
        3,
        "WAIT_CLIENT",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        unchanged(node, 2));
  }

  private static void alerts(MustFail cases) {
    Built alert = cases.of("alert");
    byte[] unknownCode = alert.frame(1).wire.clone();
    // u8 type, u32 length, then field 1 (code) as 08 01
    unknownCode[FrameReaderV24.HEADER_LENGTH + 1] = 2;
    cases.add(
        "unknown-alert-code",
        "An Alert with a code other than 1: close and ignore its policy",
        alert,
        true,
        1,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.BAD_ALERT,
        edited(alert, 1, unknownCode));
    cases.add(
        "client-hello-after-alert",
        "After its Alert the node takes at most a PolicyOffer",
        alert,
        false,
        1,
        "ALERTED",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        unchanged(alert, 0));
    cases.add(
        "offer-after-alert-not-due",
        "A PolicyOffer to a node that is ahead of the ClientHello",
        alert,
        false,
        1,
        "ALERTED",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(HandshakeCodecV24.frame(POLICY_OFFER, new byte[] {0x0a, 0x01, 0x00})));
    Built retry = cases.of("retry-l-h1-to-l-h2-light-client");
    byte[] shortAlert = HandshakeCodecV24.frame(ALERT, new byte[] {0x08, 0x01});
    cases.add(
        "alert-after-retry",
        "An Alert after a retry",
        retry,
        true,
        3,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(shortAlert));
    cases.add(
        "alert-after-server-hello",
        "An Alert after the final ServerHello",
        retry,
        true,
        4,
        "WAIT_IDENTITY",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(shortAlert));
  }

  private static void offers(MustFail cases) {
    byte[] shortOffer = HandshakeCodecV24.frame(POLICY_OFFER, new byte[] {0x0a, 0x01, 0x00});
    Built fromNode = cases.of("policy-offer-from-node");
    int atDialer = fromNode.find(false, POLICY_OFFER, 0);
    cases.add(
        "second-offer-at-dialer",
        "The node sends its PolicyOffer twice",
        fromNode,
        true,
        atDialer + 1,
        "WAIT_IDENTITY",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        unchanged(fromNode, atDialer));
    byte[] damaged = fromNode.frame(atDialer).wire.clone();
    damaged[damaged.length - 1] ^= 1;
    cases.add(
        "offer-with-wrong-signature",
        "The last byte of the policy, inside its SLH-DSA signature, is flipped",
        fromNode,
        true,
        atDialer,
        "WAIT_IDENTITY",
        HandshakeFailureV24.POLICY_REJECTED,
        edited(fromNode, atDialer, damaged));
    Built fromDialer = cases.of("policy-offer-from-dialer");
    int atNode = fromDialer.find(true, POLICY_OFFER, 0);
    cases.add(
        "second-offer-at-acceptor",
        "The dialer sends its PolicyOffer twice",
        fromDialer,
        false,
        atNode + 1,
        "WAIT_CLIENT",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        unchanged(fromDialer, atNode));
    cases.add(
        "offer-not-due-at-dialer",
        "A PolicyOffer from a node whose ServerHello names no higher epoch",
        cases.of("need-bundle-at-dialer"),
        true,
        2,
        "WAIT_IDENTITY",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(shortOffer));
    cases.add(
        "offer-not-due-at-acceptor",
        "A PolicyOffer from a dialer whose ClientHello names no higher epoch",
        cases.of("need-bundle-both-directions"),
        false,
        1,
        "WAIT_CLIENT",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(shortOffer));
    cases.add(
        "offer-before-final-hello",
        "A PolicyOffer between the retry and the final ServerHello",
        cases.of("policy-offer-from-node-after-retry"),
        true,
        2,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        whole(shortOffer));
  }

  private static void bundles(MustFail cases) throws GeneralSecurityException {
    // the node of the second case and the dialer of the first one have bundle 1
    for (boolean atDialer : new boolean[] {true, false}) {
      Built base =
          cases.of(atDialer ? "retry-l-h2-to-l-h1-node-node" : "retry-l-h1-to-l-h2-node-node");
      int identity = base.find(!atDialer, IDENTITY, 0);
      HandshakeCodecV24.BundleRef ref = decodeRef(base.frame(identity).plaintext);
      cases.add(
          "lower-seq-at-" + (atDialer ? DIALER : ACCEPTOR),
          "The ref names a lower seq than that of the bundle the receiver holds",
          base,
          atDialer,
          identity,
          atDialer ? "WAIT_IDENTITY" : "WAIT_CLIENT",
          HandshakeFailureV24.REF_OUTDATED,
          sealed(
              base,
              base.frame(identity).keyName,
              base.frame(identity).counter,
              IDENTITY,
              HandshakeCodecV24.encodeBundleRef(
                  new HandshakeCodecV24.BundleRef(ref.fingerprint(), ref.seq() - 1))));
    }

    Built asked = cases.of("need-bundle-at-dialer");
    int delivered = asked.find(false, IDENTITY, 1);
    cases.add(
        "delivered-bundle-of-another-identity",
        "The bundle that answers the NeedBundle is not the one of the ref",
        asked,
        true,
        delivered,
        "WAIT_BUNDLE",
        HandshakeFailureV24.BUNDLE_MISMATCH,
        sealed(
            asked,
            "serverHandshake",
            asked.frame(delivered).counter,
            IDENTITY,
            // the node is bundle 0
            HandshakeCodecV24.encodeBundle(referenced(bundle(1)))));
    cases.add(
        "ref-instead-of-bundle",
        "A NeedBundle is answered with a key_bundle_ref",
        asked,
        true,
        delivered,
        "WAIT_BUNDLE",
        HandshakeFailureV24.BAD_IDENTITY,
        sealed(
            asked,
            "serverHandshake",
            asked.frame(delivered).counter,
            IDENTITY,
            asked.frame(asked.find(false, IDENTITY, 0)).plaintext));

    Built early = cases.of("need-bundle-at-acceptor-early-frames");
    int answer = early.find(true, IDENTITY, 1);
    cases.add(
        "early-frames-over-the-limit",
        "The header of one more early frame that would take the held frames one byte past the limit",
        early,
        false,
        answer,
        "WAIT_BUNDLE",
        HandshakeFailureV24.EARLY_FRAMES_TOO_LONG,
        whole(header(UNKNOWN_TYPE, roomLeft(early, answer) + 1)));
    int finished = early.find(true, FINISHED, 0);
    int ping = early.find(true, PING, 0);
    cases.add(
        "early-ping-before-finished",
        "Traffic before the dialer's Finished is not held",
        early,
        false,
        finished,
        "WAIT_FINISHED",
        HandshakeFailureV24.UNEXPECTED_TYPE,
        unchanged(early, ping));
  }

  /** A {@code PolicyOffer} with a policy of {@code policy.json}, as a frame of the file. */
  private static JsonObject offering(String policy) {
    byte[] body = HandshakeCodecV24.encodePolicyOffer(hex(policyEntry(policy), "signedPolicy"));
    JsonObject frame = new JsonObject();
    frame.addProperty("type", HandshakeVectors.typeName(POLICY_OFFER));
    body(frame, HandshakeCodecV24.frame(POLICY_OFFER, body), body, false);
    return frame;
  }

  /** The frames of the case that the receiver gets after frame {@code index}, unchanged. */
  private static List<JsonObject> rest(Built built, boolean atDialer, int index, byte last) {
    List<JsonObject> rest = new ArrayList<>();
    for (int i = index + 1; i <= built.find(!atDialer, last, 0); i++) {
      if (built.frame(i).fromDialer != atDialer) {
        rest.add(unchanged(built, i));
      }
    }
    return rest;
  }

  private static JsonObject[] then(JsonObject first, List<JsonObject> rest) {
    List<JsonObject> all = new ArrayList<>(List.of(first));
    all.addAll(rest);
    return all.toArray(JsonObject[]::new);
  }

  private static void offeredPolicies(MustFail cases) throws GeneralSecurityException {
    // the node holds epoch 7, the dialer epoch 1
    Built fromNode = cases.of("policy-offer-from-node");
    int offer = fromNode.find(false, POLICY_OFFER, 0);
    cases.add(
        "offer-of-the-own-epoch-with-wrong-signature",
        "Another policy of the epoch the receiver holds, below the announced one: the epoch byte of"
            + " the offered policy is changed, so that its signatures do not verify",
        fromNode,
        true,
        offer,
        "WAIT_IDENTITY",
        HandshakeFailureV24.POLICY_REJECTED,
        edited(fromNode, offer, withEpoch(fromNode.frame(offer).wire, 7, 1, "baseline")));
    Built newer = cases.of("policy-offer-from-node-to-a-dialer-at-epoch-2");
    int newerOffer = newer.find(false, POLICY_OFFER, 0);
    cases.add(
        "offer-of-a-lower-epoch-than-held-and-announced",
        "The node announced epoch 7 and offers epoch 1 to a dialer at epoch 2",
        newer,
        true,
        newerOffer,
        "WAIT_IDENTITY",
        HandshakeFailureV24.POLICY_REJECTED,
        offering("baseline"));
    cases.add(
        "offer-under-which-the-suite-is-forbidden",
        "A newer, correctly signed policy of the test testnet root that forbids L-H1, the selected"
            + " suite: it is applied, and the end fails",
        fromNode,
        true,
        offer,
        "WAIT_FINISHED",
        HandshakeFailureV24.SUITE_NOT_ACCEPTED,
        then(
            whole(
                HandshakeCodecV24.frame(
                    POLICY_OFFER, HandshakeCodecV24.encodePolicyOffer(withoutFirstSuite()))),
            rest(fromNode, true, offer, FINISHED)));
  }

  /**
   * The frame with another value in the one byte that holds the epoch of its policy; checked
   * against a receiver that holds {@code held}.
   */
  private static byte[] withEpoch(byte[] offer, int from, int to, String held) {
    byte[] changed = offer.clone();
    int at = -1;
    // field 2 (epoch), then field 3 (issued_at)
    for (int i = 0; i + 2 < changed.length && at < 0; i++) {
      if (changed[i] == 0x10 && changed[i + 1] == from && changed[i + 2] == 0x18) {
        at = i + 1;
      }
    }
    changed[at] = (byte) to;
    try {
      PolicyResult result =
          service(held)
              .accept(
                  HandshakeCodecV24.decodePolicyOffer(
                      Arrays.copyOfRange(changed, FrameReaderV24.HEADER_LENGTH, changed.length)));
      assertThat(result.decision()).isEqualTo(PolicyDecision.BAD_SIGNATURE);
      assertThat(result.epoch()).isEqualTo(to);
    } catch (HandshakeRejectedV24 e) {
      throw new IllegalStateException(e);
    }
    return changed;
  }

  /** A policy of epoch 8 under root 0 in which L-H1 is FORBIDDEN and L-H2 PREFERRED. */
  private static byte[] withoutFirstSuite() throws GeneralSecurityException {
    JsonObject root = POLICIES.getAsJsonArray("roots").get(0).getAsJsonObject();
    JsonArray members = root.getAsJsonArray("members");
    byte[] policy =
        CryptoPolicy.newBuilder()
            .setRootProfile(root.get("profileId").getAsInt())
            .setEpoch(8)
            .addRules(rule(0x0111, im.redpanda.crypto.proto.SuiteState.FORBIDDEN))
            .addRules(rule(0x0112, im.redpanda.crypto.proto.SuiteState.PREFERRED))
            .addNodeSigSets(SigSet.newBuilder().addAlgIds(0x0201).addAlgIds(0x0203))
            .build()
            .toByteArray();
    return DeterministicCrypto.signedPolicy(
        hex(members.get(0).getAsJsonObject(), "seed"),
        hex(members.get(1).getAsJsonObject(), "seed"),
        derive("slh-dsa-opt-rand", 0, 32),
        policy);
  }

  private static SuiteRule rule(int suite, im.redpanda.crypto.proto.SuiteState state) {
    return SuiteRule.newBuilder().setSuiteId(suite).setState(state).build();
  }

  private static void rejectedAlert(MustFail cases) {
    Built alert = cases.of("alert");
    byte[] damaged = alert.frame(1).wire.clone();
    damaged[damaged.length - 1] ^= 1;
    cases.add(
        "alert-with-wrong-signature",
        "The last byte of the Alert's policy is flipped: the client closes for the missing suite",
        alert,
        true,
        1,
        "WAIT_SERVER_HELLO",
        HandshakeFailureV24.NO_COMMON_SUITE,
        edited(alert, 1, damaged));
  }

  /** A ref with a higher seq than the held bundle: the receiver asks for the bundle. */
  private static void higherSeq(MustFail cases) throws GeneralSecurityException {
    for (boolean atDialer : new boolean[] {true, false}) {
      Built base =
          cases.of(atDialer ? "retry-l-h2-to-l-h1-node-node" : "retry-l-h1-to-l-h2-node-node");
      int identity = base.find(!atDialer, IDENTITY, 0);
      int verify = base.find(!atDialer, VERIFY, 0);
      int finished = base.find(!atDialer, FINISHED, 0);
      HandshakeCodecV24.BundleRef ref = decodeRef(base.frame(identity).plaintext);
      byte[] higher =
          HandshakeCodecV24.encodeBundleRef(
              new HandshakeCodecV24.BundleRef(ref.fingerprint(), ref.seq() + 1));
      // the transcript up to the frame before Identity, then the changed one
      int before = base.keys.transcript.headMap(identity).lastKey();
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      bytes.writeBytes(base.keys.transcript.get(before));
      bytes.writeBytes(HandshakeCodecV24.frame(IDENTITY, higher));
      bytes.writeBytes(HandshakeCodecV24.frame(VERIFY, base.frame(verify).plaintext));
      byte[] hash = base.keys.hash(bytes.toByteArray());
      byte[] mac =
          atDialer
              ? base.keys.schedule.serverFinished(hash)
              : base.keys.schedule.clientFinished(hash);
      String key = base.frame(identity).keyName;
      cases.add(
          "higher-seq-at-" + (atDialer ? DIALER : ACCEPTOR),
          "The ref names a higher seq than that of the held bundle: the receiver sends NeedBundle,"
              + " and the held bundle does not answer it",
          base,
          atDialer,
          identity,
          "WAIT_BUNDLE",
          HandshakeFailureV24.BUNDLE_MISMATCH,
          sealed(base, key, base.frame(identity).counter, IDENTITY, higher),
          unchanged(base, verify),
          sealed(
              base,
              key,
              base.frame(finished).counter,
              FINISHED,
              HandshakeCodecV24.encodeFinished(mac)),
          sealed(
              base,
              key,
              base.frame(finished).counter + 1,
              IDENTITY,
              // the sender of both cases is bundle 1
              HandshakeCodecV24.encodeBundle(referenced(bundle(1)))));
    }
  }

  // ================================================================ changed frames that pass

  private static JsonArray goesOn(List<Built> built) {
    MustFail cases = new MustFail(built);
    Built fromNode = cases.of("policy-offer-from-node");
    int offer = fromNode.find(false, POLICY_OFFER, 0);
    List<JsonObject> rest = rest(fromNode, true, offer, FINISHED);
    cases.goesOn(
        "offer-of-another-root",
        "A correctly signed policy of another root is not applied and no fault",
        fromNode,
        true,
        offer,
        "DONE",
        1,
        then(offering("production"), rest));
    cases.goesOn(
        "offer-of-the-held-policy",
        "The policy the receiver holds, below the announced epoch: nothing changes",
        fromNode,
        true,
        offer,
        "DONE",
        1,
        then(offering("baseline"), rest));
    Built early = cases.of("need-bundle-at-acceptor-early-frames");
    int answer = early.find(true, IDENTITY, 1);
    cases.goesOn(
        "early-frames-at-the-limit",
        "The header of one more early frame that fills the limit: the node takes it and waits for"
            + " the body",
        early,
        false,
        answer,
        "WAIT_BUNDLE",
        2,
        whole(header(UNKNOWN_TYPE, roomLeft(early, answer))));
    return cases.all;
  }

  /** The largest {@code length} a further early frame may have before frame {@code answer}. */
  private static int roomLeft(Built early, int answer) {
    int held =
        early.frames.subList(0, answer).stream()
            .filter(sent -> sent.held)
            .mapToInt(sent -> sent.wire.length)
            .sum();
    return EarlyFramesV24.LIMIT - held - FrameReaderV24.HEADER_LENGTH;
  }

  private static JsonObject bundle(int index) {
    JsonObject reference = new JsonObject();
    reference.addProperty("bundle", index);
    return reference;
  }

  private static HandshakeCodecV24.BundleRef decodeRef(byte[] body) {
    try {
      return HandshakeCodecV24.decodeBundleRef(body);
    } catch (HandshakeRejectedV24 e) {
      throw new IllegalStateException(e);
    }
  }

  // ================================================================ the file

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
    root.add("mustFail", mustFail(built));
    root.add("goesOn", goesOn(built));
    return GSON.toJson(root) + "\n";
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
}
