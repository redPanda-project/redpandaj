package im.redpanda.transport.v24;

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
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicyService;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.crypto.policy.SuiteState;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.crypto.suite.TestSuites;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/** Two sides of a handshake over an in-memory wire, for the tests of the state machine. */
final class Handshakes {

  static final SuiteRegistry REGISTRY = TestSuites.kemRegistry();

  private static final SecureRandom RANDOM = new SecureRandom();

  private Handshakes() {}

  static List<SuiteId> kemSuites() {
    return REGISTRY.shipped(Layer.LINK).stream()
        .filter(id -> REGISTRY.link(id).filter(LinkSuite::usesKem).isPresent())
        .toList();
  }

  static byte[] randomNonce() {
    byte[] nonce = new byte[HandshakeCodecV24.NONCE_LENGTH];
    RANDOM.nextBytes(nonce);
    return nonce;
  }

  /** A policy view that accepts exactly these LINK suites, in this order. */
  static PolicyView view(List<SuiteId> suites) {
    return view(suites, 7);
  }

  static PolicyView view(List<SuiteId> suites, long epoch) {
    return view(suites, epoch, SuiteState.ACTIVE);
  }

  /** The same, with the accepted suites in the given state. */
  static PolicyView view(List<SuiteId> suites, long epoch, SuiteState state) {
    return new PolicyView() {
      @Override
      public SuiteState stateOf(SuiteId suite) {
        return suites.contains(suite) ? state : SuiteState.FORBIDDEN;
      }

      @Override
      public List<SuiteId> preferenceOrder(Layer layer) {
        return suites;
      }

      @Override
      public List<SuiteId> acceptanceOrder(Layer layer) {
        return suites;
      }

      @Override
      public boolean accepts(SuiteId suite) {
        return suites.contains(suite);
      }

      @Override
      public boolean acceptsSigSet(List<AlgId> algIds) {
        return true;
      }

      @Override
      public List<Layer> unusableLayers() {
        return List.of();
      }

      @Override
      public long epoch() {
        return epoch;
      }

      @Override
      public boolean testnetRoot() {
        return true;
      }
    };
  }

  /** A policy that stays as {@code view} says, whatever the other side sends. */
  static HandshakeV24.Policies fixed(Supplier<PolicyView> view) {
    return new HandshakeV24.Policies() {
      @Override
      public HandshakeV24.Held current() {
        return new HandshakeV24.Held(view.get(), () -> new byte[0]);
      }

      @Override
      public PolicyResult accept(byte[] signedPolicy) {
        return new PolicyResult(PolicyDecision.SAME, 0);
      }
    };
  }

  /** The policy of a real service, as a node has it. */
  static HandshakeV24.Policies of(PolicyService service) {
    return new HandshakeV24.Policies() {
      @Override
      public HandshakeV24.Held current() {
        AppliedPolicy current = service.current();
        return new HandshakeV24.Held(current, current::signedPolicy);
      }

      @Override
      public PolicyResult accept(byte[] signedPolicy) {
        return service.accept(signedPolicy);
      }
    };
  }

  /** Counts the key agreement operations of one side. */
  static class CountingKem implements HandshakeV24.KemOps {
    int generated;
    int encapsulated;
    int decapsulated;

    @Override
    public KeyPair generate(Kem kem) {
      generated++;
      return kem.generateKeyPair();
    }

    @Override
    public Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
      encapsulated++;
      return kem.encapsulate(publicKey);
    }

    @Override
    public byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
        throws GeneralSecurityException {
      decapsulated++;
      return kem.decapsulate(privateKey, ciphertext);
    }
  }

  /** What one side is built from. */
  static final class Party {
    final TestSpeakers speakers;
    IdentitySpeaker speaker;
    PolicyView policy;

    /** Instead of {@link #policy}, if set. */
    PolicyService service;

    boolean acceptsSigSet = true;
    final BundleVerifier bundles;
    final CountingKem kem = new CountingKem();

    Party(TestSpeakers speakers, IdentitySpeaker speaker, SuiteId... suites) {
      this.speakers = speakers;
      this.speaker = speaker;
      this.policy = view(List.of(suites));
      this.bundles =
          speakers.verifier(
              algIds -> service == null ? acceptsSigSet : service.current().acceptsSigSet(algIds));
    }

    HandshakeV24.Policies policies() {
      return service == null ? fixed(() -> policy) : Handshakes.of(service);
    }

    HandshakeV24.Environment environment() {
      return new HandshakeV24.Environment(
          REGISTRY, policies(), bundles, Handshakes::randomNonce, kem);
    }

    /** Makes the bundle of the other side known, as an earlier handshake would have. */
    Party knows(IdentitySpeaker other) {
      try {
        VerifiedBundle unused = bundles.verify(other.bundle().signedBundle());
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
      return this;
    }
  }

  /** How the bytes of one direction arrive. */
  enum Delivery {
    FRAME_BY_FRAME,
    BYTE_BY_BYTE,
    COALESCED
  }

  /** One end: the handshake, then the link, behind one frame reader. */
  static final class End {
    final String name;
    final HandshakeV24 handshake;
    final FrameReaderV24 reader = new FrameReaderV24();
    final List<byte[]> outbox = new ArrayList<>();
    final List<byte[]> received = new ArrayList<>();

    /** What was still to be sent when this side failed. */
    final List<byte[]> unsent = new ArrayList<>();

    final List<EstablishedV24.Kind> traffic = new ArrayList<>();
    EstablishedV24 link;
    HandshakeFailureV24 failure;

    End(String name, HandshakeV24 handshake) {
      this.name = name;
      this.handshake = handshake;
    }

    void start() {
      try {
        outbox.addAll(handshake.start());
      } catch (HandshakeRejectedV24 e) {
        failure = e.failure();
      }
    }

    void feed(byte[] bytes) {
      if (failure != null) {
        return;
      }
      reader.feed(bytes);
      try {
        while (true) {
          var next =
              link == null
                  ? reader.next(handshake::accepts, handshake::minimumLength, handshake::holds)
                  : reader.next(link::accepts, link.minimumLength());
          if (next.isEmpty()) {
            return;
          }
          process(next.get());
        }
      } catch (HandshakeRejectedV24 e) {
        failure = e.failure();
        unsent.addAll(outbox);
        outbox.clear();
        handshake.abort();
      }
    }

    private void process(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
      received.add(HandshakeCodecV24.frame(frame.type(), frame.body()));
      if (link == null) {
        outbox.addAll(handshake.receive(frame));
        link = handshake.established().orElse(null);
        if (link != null) {
          var early = link.nextEarly();
          while (early.isPresent()) {
            traffic(early.get());
            early = link.nextEarly();
          }
        }
      } else {
        traffic(frame);
      }
    }

    private void traffic(FrameReaderV24.Frame frame) throws HandshakeRejectedV24 {
      EstablishedV24.Received result = link.receive(frame);
      traffic.add(result.kind());
      outbox.addAll(result.reply());
    }

    void send(byte type) {
      try {
        outbox.add(link.seal(type, new byte[0]));
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  /** Changes one frame on the wire; {@code index} counts the frames of one direction from 0. */
  interface Tamper {
    byte[] apply(End to, int index, byte[] frame);
  }

  static final class Wire {
    final End dialer;
    End acceptor;
    Delivery delivery = Delivery.FRAME_BY_FRAME;
    Tamper tamper = (to, index, frame) -> frame;
    private int toAcceptor;
    private int toDialer;

    Wire(HandshakeV24 dialer, HandshakeV24 acceptor) {
      this.dialer = new End("dialer", dialer);
      this.acceptor = new End("acceptor", acceptor);
    }

    static Wire of(Party dialer, Party acceptor) {
      return new Wire(
          HandshakeV24.dialer(dialer.environment(), dialer.speaker, 59558),
          HandshakeV24.acceptor(acceptor.environment(), acceptor.speaker));
    }

    static Wire light(Party client, Party acceptor) {
      return new Wire(
          HandshakeV24.lightClient(client.environment()),
          HandshakeV24.acceptor(acceptor.environment(), acceptor.speaker));
    }

    Wire run() {
      dialer.start();
      acceptor.start();
      pump();
      return this;
    }

    void pump() {
      while (!dialer.outbox.isEmpty() || !acceptor.outbox.isEmpty()) {
        transfer(dialer, acceptor);
        transfer(acceptor, dialer);
      }
    }

    private void transfer(End from, End to) {
      List<byte[]> frames = new ArrayList<>(from.outbox);
      from.outbox.clear();
      List<byte[]> wire = new ArrayList<>();
      for (byte[] frame : frames) {
        int index = to == acceptor ? toAcceptor++ : toDialer++;
        // changed right before it arrives, so that the receiver stands where it will stand
        byte[] onTheWire = tamper.apply(to, index, frame);
        if (delivery == Delivery.FRAME_BY_FRAME) {
          to.feed(onTheWire);
        } else if (delivery == Delivery.BYTE_BY_BYTE) {
          for (byte one : onTheWire) {
            to.feed(new byte[] {one});
          }
        } else {
          wire.add(onTheWire);
        }
      }
      if (delivery == Delivery.COALESCED) {
        int length = wire.stream().mapToInt(frame -> frame.length).sum();
        byte[] all = new byte[length];
        int at = 0;
        for (byte[] frame : wire) {
          System.arraycopy(frame, 0, all, at, frame.length);
          at += frame.length;
        }
        to.feed(all);
      }
    }
  }
}
