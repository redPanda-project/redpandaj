package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.FrameTypeV24.PING;
import static im.redpanda.transport.v24.FrameTypeV24.PONG;
import static im.redpanda.transport.v24.FrameTypeV24.SERVER_HELLO;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Encapsulation;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.crypto.policy.PolicyView;
import im.redpanda.transport.v24.Handshakes.Party;
import im.redpanda.transport.v24.Handshakes.Wire;
import java.lang.reflect.Field;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * That a side which has ended, or no longer needs a key, has overwritten it. The keys are looked at
 * through the private fields that hold them: no method of a dead side hands anything out.
 */
class HandshakeKeysV24Test {

  private static final SuiteId L_H1 = SuiteId.of(0x0111);

  private static final TestSpeakers SPEAKERS = new TestSpeakers();
  private static final TestSpeakers.Node ALICE = SPEAKERS.node();
  private static final TestSpeakers.Node BOB = SPEAKERS.node();

  private static Party alice() {
    return new Party(SPEAKERS, ALICE.speaker(), L_H1);
  }

  private static Party bob() {
    return new Party(SPEAKERS, BOB.speaker(), L_H1);
  }

  private static Object field(Object owner, String name) {
    try {
      Field field = owner.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(owner);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static KeyScheduleV24 schedule(HandshakeV24 handshake) {
    return (KeyScheduleV24) field(handshake, "schedule");
  }

  /** The record keys a link holds at this moment. */
  private static List<RecordKeyV24> keys(EstablishedV24 link, String... names) {
    List<RecordKeyV24> keys = new ArrayList<>();
    for (String name : names) {
      RecordKeyV24 key = (RecordKeyV24) field(link, name);
      assertThat(key).as(name).isNotNull();
      keys.add(key);
    }
    return keys;
  }

  private static void assertErased(RecordKeyV24 key) {
    assertThat(key.key()).containsOnly(0);
    assertThat(key.iv()).containsOnly(0);
  }

  private static void assertKept(RecordKeyV24 key) {
    assertThat(key.key()).isNotEqualTo(new byte[key.key().length]);
  }

  private static void assertErased(KeyScheduleV24 schedule) {
    for (byte[] secret :
        new byte[][] {
          schedule.early,
          schedule.derivedEarly,
          schedule.handshakeSecret,
          schedule.derivedHandshake,
          schedule.master,
          schedule.serverFinishedKey,
          schedule.clientFinishedKey
        }) {
      assertThat(secret).containsOnly(0);
    }
  }

  /** A handshake that has ended without a link: no secret is left and nothing comes in. */
  private static void assertDead(HandshakeV24 handshake) {
    for (int type = 0; type < 256; type++) {
      assertThat(handshake.accepts((byte) type)).as("type %s", type).isFalse();
    }
    assertThat(handshake.established()).isEmpty();
    assertThat(field(handshake, "ephemeral")).isNull();
    KeyScheduleV24 schedule = schedule(handshake);
    if (schedule != null) {
      assertErased(schedule);
      assertErased(schedule.serverHandshake());
      assertErased(schedule.clientHandshake());
    }
    assertThatThrownBy(() -> handshake.receive(new FrameReaderV24.Frame(SERVER_HELLO, new byte[0])))
        .isInstanceOf(HandshakeRejectedV24.class);
  }

  /** A closed link, with every key it held before. */
  private static void assertDead(EstablishedV24 link, List<RecordKeyV24> held) {
    for (int type = 0; type < 256; type++) {
      assertThat(link.accepts((byte) type)).as("type %s", type).isFalse();
    }
    assertThat(link.maySend()).isFalse();
    held.forEach(HandshakeKeysV24Test::assertErased);
  }

  /** Runs the handshake up to the frame with this number towards one side. */
  private static Wire stoppedBefore(boolean dialer, int number) {
    Wire wire = Wire.of(alice(), bob());
    wire.tamper =
        (to, index, frame) -> {
          if (to == (dialer ? wire.dialer : wire.acceptor) && index == number) {
            throw new Stop();
          }
          return frame;
        };
    try {
      wire.run();
    } catch (Stop stop) {
      return wire;
    }
    throw new AssertionError("no such frame");
  }

  private static final class Stop extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  @Test
  void aRejectedFrameLeavesNoSecret() {
    // the dialer before the ServerHello and with its schedule, the acceptor after its flight
    for (Wire wire : List.of(stoppedBefore(true, 0), stoppedBefore(true, 1))) {
      rejected(wire.dialer.handshake);
    }
    rejected(stoppedBefore(false, 1).acceptor.handshake);
  }

  private static void rejected(HandshakeV24 handshake) {
    assertThatThrownBy(
            () -> handshake.receive(new FrameReaderV24.Frame(FrameTypeV24.PING, new byte[32])))
        .isInstanceOf(HandshakeRejectedV24.class);
    assertDead(handshake);
    assertThat(handshake.failure()).contains(HandshakeFailureV24.UNEXPECTED_TYPE);
  }

  /** A key operation, a nonce source or a policy that throws, on one side. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "generate",
        "dialer nonce",
        "decapsulate",
        "dialer policy",
        "encapsulate",
        "acceptor nonce",
        "acceptor policy"
      })
  void anUncheckedExceptionLeavesNoSecret(String source) {
    Party dialer = alice().knows(BOB.speaker());
    Party acceptor = bob().knows(ALICE.speaker());
    Handshakes.CountingKem ops = new Failing(source);
    Wire wire =
        new Wire(
            HandshakeV24.dialer(environment(dialer, "dialer", source, ops), dialer.speaker, 1),
            HandshakeV24.acceptor(
                environment(acceptor, "acceptor", source, ops), acceptor.speaker));

    assertThatThrownBy(wire::run).isInstanceOf(Injected.class);

    boolean atAcceptor = source.startsWith("acceptor") || source.equals("encapsulate");
    HandshakeV24 failed = atAcceptor ? wire.acceptor.handshake : wire.dialer.handshake;
    assertDead(failed);
    assertThat(failed.failure()).contains(HandshakeFailureV24.INTERNAL_ERROR);
    assertThatThrownBy(() -> failed.receive(new FrameReaderV24.Frame(SERVER_HELLO, new byte[0])))
        .isInstanceOfSatisfying(
            HandshakeRejectedV24.class,
            e -> assertThat(e.failure()).isEqualTo(HandshakeFailureV24.INTERNAL_ERROR));
  }

  private static final class Injected extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  private static final class Failing extends Handshakes.CountingKem {
    private final String source;

    private Failing(String source) {
      this.source = source;
    }

    private void at(String here) {
      if (source.equals(here)) {
        throw new Injected();
      }
    }

    @Override
    public KeyPair generate(Kem kem) {
      at("generate");
      return super.generate(kem);
    }

    @Override
    public Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
      at("encapsulate");
      return super.encapsulate(kem, publicKey);
    }

    @Override
    public byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
        throws GeneralSecurityException {
      at("decapsulate");
      return super.decapsulate(kem, privateKey, ciphertext);
    }
  }

  /** The policy throws at its second reading, the one at the end of the handshake. */
  private static HandshakeV24.Environment environment(
      Party party, String side, String source, HandshakeV24.KemOps ops) {
    int[] readings = {0};
    Supplier<PolicyView> policy =
        () -> {
          if (source.equals(side + " policy") && readings[0]++ > 0) {
            throw new Injected();
          }
          return party.policy;
        };
    return new HandshakeV24.Environment(
        Handshakes.REGISTRY,
        Handshakes.fixed(policy),
        party.bundles,
        () -> {
          if (source.equals(side + " nonce")) {
            throw new Injected();
          }
          return Handshakes.randomNonce();
        },
        ops);
  }

  @Test
  void abortLeavesNoSecret() {
    Wire wire = stoppedBefore(true, 1);

    for (HandshakeV24 handshake : List.of(wire.dialer.handshake, wire.acceptor.handshake)) {
      assertThat(schedule(handshake)).isNotNull();
      handshake.abort();

      assertDead(handshake);
      assertThat(handshake.failure()).isEmpty();
      assertThatThrownBy(
              () -> handshake.receive(new FrameReaderV24.Frame(SERVER_HELLO, new byte[0])))
          .isInstanceOfSatisfying(
              HandshakeRejectedV24.class,
              e -> assertThat(e.failure()).isEqualTo(HandshakeFailureV24.ABORTED));
    }
  }

  @Test
  void abortLeavesAFinishedHandshakeAlone() {
    Wire wire = Wire.of(alice(), bob()).run();

    wire.dialer.handshake.abort();
    wire.acceptor.handshake.abort();

    keys(wire.dialer.link, "send", "receive", "handshakeSend", "handshakeReceive")
        .forEach(HandshakeKeysV24Test::assertKept);
    keys(wire.acceptor.link, "send", "receive").forEach(HandshakeKeysV24Test::assertKept);
  }

  @Test
  void afterSuccessOnlyTheKeysStillNeededAreLeft() {
    Wire wire = Wire.of(alice(), bob()).run();

    assertThat(field(wire.dialer.handshake, "ephemeral")).isNull();
    assertErased(schedule(wire.dialer.handshake));
    assertErased(schedule(wire.acceptor.handshake));
    // the acceptor is done with its handshake keys
    assertErased(schedule(wire.acceptor.handshake).serverHandshake());
    assertErased(schedule(wire.acceptor.handshake).clientHandshake());
    // the dialing node keeps them until the first traffic frame of the other side
    List<RecordKeyV24> held = keys(wire.dialer.link, "handshakeSend", "handshakeReceive");
    held.forEach(HandshakeKeysV24Test::assertKept);

    wire.acceptor.send(PING);
    wire.pump();

    held.forEach(HandshakeKeysV24Test::assertErased);
  }

  @Test
  void aLightClientKeepsNoHandshakeKey() {
    Wire wire = Wire.light(new Party(SPEAKERS, null, L_H1), bob()).run();

    assertErased(schedule(wire.dialer.handshake));
    assertErased(schedule(wire.dialer.handshake).serverHandshake());
    assertErased(schedule(wire.dialer.handshake).clientHandshake());
  }

  @Test
  void closingALinkLeavesNoKey() {
    // before the first traffic frame the dialer still holds four keys
    Wire wire = Wire.of(alice(), bob()).run();
    List<RecordKeyV24> dialer =
        keys(wire.dialer.link, "send", "receive", "handshakeSend", "handshakeReceive");
    List<RecordKeyV24> acceptor = keys(wire.acceptor.link, "send", "receive");

    wire.dialer.link.close();
    wire.acceptor.link.close();

    assertDead(wire.dialer.link, dialer);
    assertDead(wire.acceptor.link, acceptor);
  }

  @Test
  void aFailedReceiveClosesTheLink() {
    Wire wire = Wire.of(alice(), bob()).run();
    List<RecordKeyV24> held =
        keys(wire.dialer.link, "send", "receive", "handshakeSend", "handshakeReceive");

    assertThatThrownBy(() -> wire.dialer.link.receive(new FrameReaderV24.Frame(PING, new byte[32])))
        .isInstanceOf(HandshakeRejectedV24.class);

    assertDead(wire.dialer.link, held);
  }

  @Test
  void aSendKeyThatCanSealNothingMoreClosesTheLink() throws ReflectiveOperationException {
    Wire wire = Wire.of(alice(), bob()).run();
    List<RecordKeyV24> held = keys(wire.acceptor.link, "send", "receive");
    Field counter = RecordKeyV24.class.getDeclaredField("counter");
    counter.setAccessible(true);
    counter.set(held.get(0), RecordKeyV24.COUNTER_LIMIT);

    assertThatThrownBy(() -> wire.acceptor.link.seal(PONG, new byte[0]))
        .isInstanceOf(GeneralSecurityException.class);

    assertDead(wire.acceptor.link, held);
  }

  // --- the KEM secret ---

  /** Keeps what the key operations hand to the handshake. */
  private static final class Keeping extends Handshakes.CountingKem {
    private Encapsulation encapsulation;
    private byte[] decapsulated;
    private int cut;

    @Override
    public Encapsulation encapsulate(Kem kem, PublicKey publicKey) throws InvalidKeyException {
      encapsulation = super.encapsulate(kem, publicKey);
      return encapsulation;
    }

    @Override
    public byte[] decapsulate(Kem kem, PrivateKey privateKey, byte[] ciphertext)
        throws GeneralSecurityException {
      byte[] secret = super.decapsulate(kem, privateKey, ciphertext);
      // a secret of another length makes the key schedule fail
      decapsulated = java.util.Arrays.copyOf(secret, secret.length - cut);
      return decapsulated;
    }
  }

  private static Wire keeping(Keeping ops, Supplier<byte[]> acceptorNonces) {
    Party dialer = alice();
    Party acceptor = bob();
    return new Wire(
        HandshakeV24.dialer(
            new HandshakeV24.Environment(
                Handshakes.REGISTRY,
                Handshakes.fixed(() -> dialer.policy),
                dialer.bundles,
                Handshakes::randomNonce,
                ops),
            dialer.speaker,
            1),
        HandshakeV24.acceptor(
            new HandshakeV24.Environment(
                Handshakes.REGISTRY,
                Handshakes.fixed(() -> acceptor.policy),
                acceptor.bundles,
                acceptorNonces,
                ops),
            acceptor.speaker));
  }

  @Test
  void theKemSecretIsOverwrittenOnBothSides() {
    Keeping ops = new Keeping();

    keeping(ops, Handshakes::randomNonce).run();

    assertThat(ops.encapsulation.sharedSecret()).containsOnly(0);
    assertThat(ops.decapsulated).containsOnly(0);
  }

  @Test
  void theKemSecretIsOverwrittenAlsoWhenNoKeysComeOutOfIt() {
    Keeping acceptor = new Keeping();
    Wire failingAcceptor =
        keeping(
            acceptor,
            () -> {
              throw new Injected();
            });
    Keeping dialer = new Keeping();
    dialer.cut = 1;
    Wire failingDialer = keeping(dialer, Handshakes::randomNonce);

    assertThatThrownBy(failingAcceptor::run).isInstanceOf(Injected.class);
    assertThatThrownBy(failingDialer::run).isInstanceOf(IllegalArgumentException.class);

    assertThat(acceptor.encapsulation.sharedSecret()).containsOnly(0);
    assertThat(dialer.decapsulated).containsOnly(0);
  }
}
