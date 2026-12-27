package im.redpanda.transport;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.ByteString;
import im.redpanda.core.NodePolicy;
import im.redpanda.core.TestNodePolicies;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.RootProfile;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.policy.TrustedRoot;
import im.redpanda.crypto.proto.ClientHello;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.KeyBundle;
import im.redpanda.crypto.proto.SignedKeyBundle;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.proto.TypedKey;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeCodecV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The dialing sides of {@link HandshakeStormMeasurement}: real handshakes, some of which stop
 * early, send something else than asked, or never come back. All cryptography is that of the build.
 */
final class StormPeers {

  /** What a dialing side sends: first its opening, then an answer to every batch of the node. */
  interface Peer {
    List<byte[]> open() throws Exception;

    List<byte[]> answer(List<byte[]> fromNode) throws Exception;
  }

  private static final SuiteId L_H1 = LinkTestNodes.L_H1;
  private static final SuiteId L_H2 = LinkTestNodes.L_H2;
  private static final int UNKNOWN_SUITE = 0x7777;
  private static final int PING_FRAME = 5 + 16;

  private static final JsonObject POLICIES = policies();

  /** The policy of the node: the testnet baseline, epoch 1. */
  static final byte[] POLICY = signedPolicy("baseline");

  /** The speaker of an identity of its own; signs its anchor once, which takes over a second. */
  static IdentitySpeaker identity() {
    OwnIdentity identity = ownIdentity();
    return identity.speaker().orElseThrow();
  }

  static OwnIdentity ownIdentity() {
    OwnIdentity identity =
        OwnIdentity.forNode(
            StormPeers::now,
            new IdentityStore() {
              private IdentityState state;

              @Override
              public Optional<IdentityState> load() {
                return Optional.ofNullable(state);
              }

              @Override
              public void save(IdentityState next) {
                state = next;
              }
            },
            null);
    try {
      identity.refresh();
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
    return identity;
  }

  private static long now() {
    return System.currentTimeMillis() / 1000;
  }

  /** A node policy under the test testnet root of the vectors, in memory. */
  static NodePolicy nodePolicy() {
    JsonObject root = POLICIES.getAsJsonArray("roots").get(0).getAsJsonObject();
    List<byte[]> keys = new ArrayList<>();
    root.getAsJsonArray("members")
        .forEach(member -> keys.add(hex(member.getAsJsonObject().get("publicKey").getAsString())));
    try {
      RootProfile profile =
          RootProfile.of(Protocol24Suites.registry(), root.get("profileId").getAsInt(), keys);
      return TestNodePolicies.of(
          new PolicyService(
              Protocol24Suites.registry(),
              new TrustedRoot(profile, 1, POLICY),
              new MemoryPolicyStore()));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The environment of a node as {@link LinksV24} builds it, with a fresh bundle cache. */
  static HandshakeV24.Environment nodeEnvironment(NodePolicy policy) {
    return new HandshakeV24.Environment(
        Protocol24Suites.registry(),
        LinksV24.policiesOf(policy),
        verifier(policy),
        () -> SecureRandoms.randomBytes(32));
  }

  private static BundleVerifier verifier(NodePolicy policy) {
    return new BundleVerifier(Protocol24Suites.registry(), StormPeers::now, policy.view());
  }

  // ---------------------------------------------------------------------------------------------

  private final NodePolicy policy = nodePolicy();

  /** Knows the bundle of the node, so that no dialing side asks for it unless it is meant to. */
  private final BundleVerifier known = verifier(policy);

  /** A node that dials and is who it says. */
  final IdentitySpeaker genuine = identity();

  /** An identity whose genuine bundle the node never gets. */
  final IdentitySpeaker unseen = identity();

  private final SignatureSet operational = Protocol24Suites.nodeOperationalSet();
  private final AtomicLong counter = new AtomicLong();

  /** For a node with this signed bundle. */
  StormPeers(byte[] nodeBundle) {
    try {
      known.verify(nodeBundle);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private HandshakeV24.Environment dialerEnvironment(long claimedEpoch, BundleVerifier bundles) {
    HandshakeV24.Policies own = LinksV24.policiesOf(policy);
    HandshakeV24.Policies claiming =
        new HandshakeV24.Policies() {
          @Override
          public HandshakeV24.Held current() {
            HandshakeV24.Held held = own.current();
            return new HandshakeV24.Held(atEpoch(held.view(), claimedEpoch), () -> POLICY);
          }

          @Override
          public PolicyResult accept(byte[] signedPolicy) {
            return own.accept(signedPolicy);
          }
        };
    return new HandshakeV24.Environment(
        Protocol24Suites.registry(), claiming, bundles, () -> SecureRandoms.randomBytes(32));
  }

  /** A node that dials with {@code speaker}, its hello naming this policy epoch. */
  Dialer nodeDialer(IdentitySpeaker speaker, long claimedEpoch) {
    return new Dialer(HandshakeV24.dialer(dialerEnvironment(claimedEpoch, known), speaker, 59558));
  }

  /** A node that dials and does not have the bundle of the node yet. */
  Dialer newNodeDialer(IdentitySpeaker speaker) {
    return new Dialer(HandshakeV24.dialer(dialerEnvironment(1, verifier(policy)), speaker, 59558));
  }

  Dialer lightClient(long claimedEpoch) {
    return new Dialer(HandshakeV24.lightClient(dialerEnvironment(claimedEpoch, known)));
  }

  /** A light client that does not have the bundle of the node yet. */
  Dialer newLightClient() {
    return new Dialer(HandshakeV24.lightClient(dialerEnvironment(1, verifier(policy))));
  }

  /** A light client whose key share is for the suite the node does not prefer. */
  Dialer retryingLightClient() {
    return new Dialer(
        HandshakeV24.lightClient(
            TestEnvironments.environmentAt(
                1, known, () -> SecureRandoms.randomBytes(32), L_H2, L_H1)));
  }

  /**
   * A dialing side that runs the handshake as the build does. It counts the {@code PING}s and
   * {@code PONG}s it opens and leaves answering to the caller.
   */
  static final class Dialer implements Peer {
    final HandshakeV24 handshake;
    volatile EstablishedV24 session;
    volatile long pings;
    volatile long pongs;
    private final FrameReaderV24 reader = new FrameReaderV24();

    Dialer(HandshakeV24 handshake) {
      this.handshake = handshake;
    }

    @Override
    public List<byte[]> open() throws HandshakeRejectedV24 {
      return handshake.start();
    }

    @Override
    public List<byte[]> answer(List<byte[]> fromNode) throws HandshakeRejectedV24 {
      List<byte[]> send = new ArrayList<>();
      fromNode.forEach(reader::feed);
      while (true) {
        Optional<FrameReaderV24.Frame> frame =
            session == null
                ? reader.next(handshake::accepts, handshake::minimumLength)
                : reader.next(session::accepts, session.minimumLength());
        if (frame.isEmpty()) {
          return send;
        }
        if (session == null) {
          send.addAll(handshake.receive(frame.get()));
          session = handshake.established().orElse(null);
        } else {
          EstablishedV24.Received received = session.receive(frame.get());
          send.addAll(received.reply());
          if (received.kind() == EstablishedV24.Kind.PING) {
            pings++;
          } else if (received.kind() == EstablishedV24.Kind.PONG) {
            pongs++;
          }
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // dialing sides that do something else

  /** Sends the opening of {@code peer} and never answers. */
  static Peer silentAfterOpening(Peer peer) {
    return new Peer() {
      @Override
      public List<byte[]> open() throws Exception {
        return peer.open();
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) {
        return List.of();
      }
    };
  }

  private static Peer fixed(byte[]... frames) {
    return new Peer() {
      @Override
      public List<byte[]> open() {
        return List.of(frames);
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) {
        return List.of();
      }
    };
  }

  private static byte[] hello(boolean lightClient, long epoch, int... suites) {
    ClientHello.Builder hello =
        ClientHello.newBuilder()
            .setClientType(lightClient ? 1 : 0)
            .setPolicyEpoch(epoch)
            .setNonce(ByteString.copyFrom(SecureRandoms.randomBytes(32)))
            .setShareSuite(suites[0]);
    Arrays.stream(suites).forEach(hello::addSuites);
    return HandshakeCodecV24.frame(FrameTypeV24.CLIENT_HELLO, hello.build().toByteArray());
  }

  /** A hello whose X25519 share is the all-zero point. */
  Peer degenerateShare() throws Exception {
    byte[] frame = lightClient(1).open().get(0);
    ClientHello hello = ClientHello.parseFrom(Arrays.copyOfRange(frame, 5, frame.length));
    byte[] share = hello.getKemPublic().toByteArray();
    Arrays.fill(share, share.length - 32, share.length, (byte) 0);
    return fixed(
        HandshakeCodecV24.frame(
            FrameTypeV24.CLIENT_HELLO,
            hello.toBuilder().setKemPublic(ByteString.copyFrom(share)).build().toByteArray()));
  }

  /** A hello, then a Finished that no key has sealed. */
  Peer wrongFrameAfterHello() {
    Dialer dialer = lightClient(1);
    return new Peer() {
      private boolean sent;

      @Override
      public List<byte[]> open() throws Exception {
        return dialer.open();
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) {
        if (sent) {
          return List.of();
        }
        sent = true;
        return List.of(HandshakeCodecV24.frame(FrameTypeV24.FINISHED, new byte[82]));
      }
    };
  }

  /** A hello with a short key share for the other suite, as short as it can be. */
  Peer retryShortHello() {
    return fixed(hello(true, 1, 0x0112, 0x0111));
  }

  /** The hello and the second hello after the retry, then nothing. */
  Peer retryBothHellos() {
    Dialer dialer = retryingLightClient();
    return new Peer() {
      private boolean answered;

      @Override
      public List<byte[]> open() throws Exception {
        return dialer.open();
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) throws Exception {
        if (answered) {
          return List.of();
        }
        answered = true;
        return dialer.answer(fromNode);
      }
    };
  }

  /** No suite in common. */
  Peer noCommonSuite() {
    return fixed(hello(true, 1, UNKNOWN_SUITE));
  }

  /** No suite in common, a higher epoch named and {@code policy} sent for it. */
  Peer noCommonSuiteWithOffer(byte[] policy) {
    return fixed(hello(true, 2, UNKNOWN_SUITE), offer(policy));
  }

  static byte[] offer(byte[] signedPolicy) {
    return HandshakeCodecV24.frame(
        FrameTypeV24.POLICY_OFFER, HandshakeCodecV24.encodePolicyOffer(signedPolicy));
  }

  /** A hello that names a higher epoch, the given policy for it, then nothing. */
  Peer offeringAndSilent(byte[] signedPolicy) {
    Dialer dialer = lightClient(2);
    return new Peer() {
      private boolean sent;

      @Override
      public List<byte[]> open() throws Exception {
        return dialer.open();
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) throws Exception {
        if (sent) {
          return List.of();
        }
        sent = true;
        dialer.answer(fromNode);
        return List.of(offer(signedPolicy));
      }
    };
  }

  /** Delivers a bundle whose last anchor signature (SLH-DSA) is wrong, new bytes every call. */
  Peer wrongAnchorSignature(long claimedEpoch, boolean sameBytes) {
    byte[] bytes = unseen.bundle().signedBundle();
    long changed = sameBytes ? 0 : counter.incrementAndGet();
    for (int i = 0; i < Long.BYTES; i++) {
      bytes[bytes.length - 1 - i] ^= (byte) (changed >>> (8 * i));
    }
    bytes[bytes.length - 100] ^= 1;
    return nodeDialer(TestSpeakers.delivering(unseen, operational, bytes), claimedEpoch);
  }

  /** A genuine bundle, and a transcript signature whose ML-DSA half is wrong. */
  Peer wrongTranscriptSignature(long claimedEpoch) {
    return nodeDialer(
        TestSpeakers.tampering(
            genuine,
            operational,
            1,
            signature -> {
              signature[0] ^= 1;
              return signature;
            }),
        claimedEpoch);
  }

  private IdentitySpeaker extraKey;

  /** A bundle that also lists an SLH-DSA operational key, which the policy does not allow. */
  Peer extraOperationalKey(long claimedEpoch) throws Exception {
    if (extraKey == null) {
      IdentitySpeaker base = identity();
      SignatureSet.Member anchor = Protocol24Suites.nodeAnchorSet().members().get(2);
      SignedKeyBundle signed = SignedKeyBundle.parseFrom(base.bundle().signedBundle());
      KeyBundle bundle =
          KeyBundle.parseFrom(signed.getBundle()).toBuilder()
              .addSigKeys(
                  TypedKey.newBuilder()
                      .setAlgId(CryptoProtoCodec.wireValue(anchor.algId()))
                      .setKey(
                          ByteString.copyFrom(
                              SecureRandoms.randomBytes(anchor.signer().publicKeyLength()))))
              .build();
      extraKey =
          TestSpeakers.padded(
              base,
              operational,
              List.of(TestSpeakers.randomSignatures(anchor)),
              signed.toBuilder().setBundle(bundle.toByteString()).build().toByteArray());
    }
    return nodeDialer(extraKey, claimedEpoch);
  }

  /**
   * A node dialer whose bundle the node has not seen. When asked for it, it first sends 64 KiB of
   * {@code PING}s, and then the bundle only if {@code delivers}.
   */
  Peer heldPings(boolean delivers) {
    Dialer dialer = nodeDialer(genuine, 1);
    return onNeedBundle(
        dialer,
        bundle -> {
          List<byte[]> send = new ArrayList<>();
          for (int i = 0; i < 65536 / PING_FRAME; i++) {
            send.add(
                delivers
                    ? dialer.session.seal(FrameTypeV24.PING, new byte[0])
                    : HandshakeCodecV24.frame(FrameTypeV24.PING, new byte[16]));
          }
          if (delivers) {
            send.addAll(bundle);
          }
          return send;
        });
  }

  /**
   * The most a node keeps for a link before it is established: a padded transcript signature, 64
   * KiB of held frames and all but one byte of the largest bundle message.
   */
  Peer fullBuffers(int signatureBytes) {
    Dialer dialer =
        nodeDialer(
            TestSpeakers.tampering(unseen, operational, 1, s -> new byte[signatureBytes]), 1);
    return onNeedBundle(
        dialer,
        bundle -> {
          List<byte[]> send = new ArrayList<>();
          for (int i = 0; i < 65536 / PING_FRAME; i++) {
            send.add(HandshakeCodecV24.frame(FrameTypeV24.PING, new byte[16]));
          }
          byte[] partial = HandshakeCodecV24.frame(FrameTypeV24.IDENTITY, new byte[65536]);
          send.add(Arrays.copyOf(partial, partial.length - 1));
          return send;
        });
  }

  private interface Instead {
    List<byte[]> of(List<byte[]> bundle) throws Exception;
  }

  /** Runs the handshake and, when the node asks for the bundle, sends something else. */
  private static Peer onNeedBundle(Dialer dialer, Instead instead) {
    return new Peer() {
      private boolean asked;

      @Override
      public List<byte[]> open() throws Exception {
        return dialer.open();
      }

      @Override
      public List<byte[]> answer(List<byte[]> fromNode) throws Exception {
        boolean done = dialer.session != null;
        List<byte[]> send = dialer.answer(fromNode);
        if (!done) {
          return send;
        }
        if (asked || send.isEmpty()) {
          return List.of();
        }
        asked = true;
        return instead.of(send);
      }
    };
  }

  /** A newer genuine policy with its last root signature (SLH-DSA) damaged. */
  static byte[] newerPolicyWithWrongLastSignature() {
    byte[] bytes = signedPolicy("switch");
    bytes[bytes.length - 100] ^= 1;
    return bytes;
  }

  /** A newer policy with its first root signature (Ed25519) damaged, as a forger's would fail. */
  static byte[] newerPolicyWithWrongFirstSignature() throws IOException {
    SignedPolicy signed = SignedPolicy.parseFrom(signedPolicy("switch"));
    byte[] signature = signed.getRootSigs(0).getSig().toByteArray();
    signature[0] ^= 1;
    return signed.toBuilder()
        .setRootSigs(0, signed.getRootSigs(0).toBuilder().setSig(ByteString.copyFrom(signature)))
        .build()
        .toByteArray();
  }

  private static PolicyView atEpoch(PolicyView view, long epoch) {
    return new PolicyView() {
      @Override
      public SuiteState stateOf(SuiteId suite) {
        return view.stateOf(suite);
      }

      @Override
      public List<SuiteId> preferenceOrder(Layer layer) {
        return view.preferenceOrder(layer);
      }

      @Override
      public List<SuiteId> acceptanceOrder(Layer layer) {
        return view.acceptanceOrder(layer);
      }

      @Override
      public boolean accepts(SuiteId suite) {
        return view.accepts(suite);
      }

      @Override
      public boolean acceptsSigSet(List<AlgId> algIds) {
        return view.acceptsSigSet(algIds);
      }

      @Override
      public List<Layer> unusableLayers() {
        return view.unusableLayers();
      }

      @Override
      public long epoch() {
        return epoch;
      }

      @Override
      public boolean testnetRoot() {
        return view.testnetRoot();
      }
    };
  }

  private static JsonObject policies() {
    var stream = StormPeers.class.getResourceAsStream("/crypto-vectors/policy.json");
    if (stream == null) {
      throw new IllegalStateException("policy.json is not on the class path");
    }
    try (var reader = new InputStreamReader(stream, StandardCharsets.UTF_8)) {
      return JsonParser.parseReader(reader).getAsJsonObject();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] signedPolicy(String name) {
    for (var element : POLICIES.getAsJsonArray("policies")) {
      if (element.getAsJsonObject().get("name").getAsString().equals(name)) {
        return hex(element.getAsJsonObject().get("signedPolicy").getAsString());
      }
    }
    throw new IllegalArgumentException("no policy " + name);
  }

  private static byte[] hex(String text) {
    return HexFormat.of().parseHex(text);
  }
}
