package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.VerifiedBundle;
import im.redpanda.crypto.proto.KeyBundleRequest;
import im.redpanda.transport.BundleNodesV24.Side;
import im.redpanda.transport.v24.BundleCodecV24;
import im.redpanda.transport.v24.CommandV24;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Key bundles over links: handing them out and asking for them. */
class LinksV24BundleTest {

  private static final byte REQUEST = CommandV24.KEY_BUNDLE_REQUEST.type();
  private static final byte ANSWER = CommandV24.KEY_BUNDLE_ANSWER.type();

  private final BundleNodesV24 nodes = new BundleNodesV24();

  @AfterEach
  void tearDown() throws IOException {
    nodes.close();
  }

  /** A node that keeps the requests it gets and answers them only when the test says so. */
  private static final class Silent {
    final List<Fingerprint> requests = new CopyOnWriteArrayList<>();
    private final List<LinkV24> on = new CopyOnWriteArrayList<>();

    Silent(Side side) {
      side.node
          .links
          .commands()
          .register(
              CommandV24.KEY_BUNDLE_REQUEST,
              null,
              request -> {
                on.add(request.link());
                requests.add(BundleCodecV24.decodeRequest(request.body()));
              });
    }

    void answer(Fingerprint fingerprint, byte[] signedBundle) {
      on.getLast().send(ANSWER, BundleCodecV24.encodeAnswer(fingerprint, signedBundle));
    }
  }

  private static byte[] bundleOf(Side side) {
    return side.own.speaker().bundle().signedBundle();
  }

  private static Optional<VerifiedBundle> result(CompletableFuture<Optional<VerifiedBundle>> future)
      throws Exception {
    return future.get(20, TimeUnit.SECONDS);
  }

  private static BundleExchangeV24 exchange(Side side) {
    return side.node.links.bundleExchange();
  }

  private static byte[] ask(LightClientV24 client, Fingerprint fingerprint)
      throws IOException, GeneralSecurityException {
    client.send(CommandV24.KEY_BUNDLE_REQUEST, BundleCodecV24.encodeRequest(fingerprint));
    BundleCodecV24.Answer answer;
    try {
      answer = BundleCodecV24.decodeAnswer(client.next(CommandV24.KEY_BUNDLE_ANSWER));
    } catch (im.redpanda.crypto.proto.MalformedCryptoMessageException e) {
      throw new AssertionError(e);
    }
    assertThat(answer.fingerprint()).isEqualTo(fingerprint);
    return answer.signedBundle();
  }

  @Test
  void aLightClientGetsTheBundleOfTheNodeAndOfAnotherAndAnEmptyAnswerForAnUnknownOne()
      throws Exception {
    Side node = nodes.side();
    Side other = nodes.side();
    other.connect(node);
    LightClientV24 client = node.lightClient();

    assertThat(ask(client, node.fingerprint())).isEqualTo(bundleOf(node));
    assertThat(ask(client, other.fingerprint())).isNotEmpty();
    assertThat(ask(client, new Fingerprint(new byte[Fingerprint.LENGTH]))).isEmpty();

    // a fingerprint of 31 bytes: skipped, without an answer
    client.send(
        CommandV24.KEY_BUNDLE_REQUEST,
        KeyBundleRequest.newBuilder()
            .setFingerprint(ByteString.copyFrom(new byte[31]))
            .build()
            .toByteArray());
    assertThat(client.commandsUntilPong()).isEmpty();
  }

  @Test
  void theNodeItselfIsAskedFirstAndThenOthers() throws Exception {
    Side asker = nodes.side();
    Side middle = nodes.side();
    Side far = nodes.side();
    asker.connect(middle);
    far.connect(middle);
    Silent silent = new Silent(far);
    asker.connect(far);
    // the handshake has brought the bundle already, the request still goes to the node itself
    CompletableFuture<Optional<VerifiedBundle>> direct = exchange(asker).fetch(far.fingerprint());
    await(() -> silent.requests.size() == 1);
    assertThat(exchange(asker).fetch(far.fingerprint())).isSameAs(direct);
    assertThat(silent.requests).hasSize(1);

    silent.answer(far.fingerprint(), new byte[0]);

    assertThat(result(direct)).map(VerifiedBundle::fingerprint).contains(far.fingerprint());
    assertThat(exchange(asker).openFetches()).isZero();
  }

  @Test
  void aBundleOfANodeWithoutADirectLinkComesFromANeighbour() throws Exception {
    Side asker = nodes.side();
    Side middle = nodes.side();
    Side far = nodes.side();
    asker.connect(middle);
    far.connect(middle);
    assertThat(asker.heldSeq(far)).isZero();

    assertThat(result(exchange(asker).fetch(far.fingerprint())))
        .map(VerifiedBundle::fingerprint)
        .contains(far.fingerprint());
    assertThat(asker.heldSeq(far)).isEqualTo(far.seq());

    assertThat(result(exchange(asker).fetch(new Fingerprint(new byte[Fingerprint.LENGTH]))))
        .isEmpty();
  }

  @Test
  void onlyAnAnswerWithThatFingerprintOnThatLinkInTimeCounts() throws Exception {
    Side asker = nodes.side();
    Side asked = nodes.side();
    Side other = nodes.side();
    Side wanted = nodes.side();
    Silent first = new Silent(asked);
    asker.connect(asked);
    LinkV24 fromAsked = asker.linkTo(asked);
    CompletableFuture<Optional<VerifiedBundle>> fetch = exchange(asker).fetch(wanted.fingerprint());
    await(() -> first.requests.size() == 1);
    asker.connect(other);
    LinkV24 fromOther = asker.linkTo(other);

    // another connection
    other
        .linkTo(asker)
        .send(ANSWER, BundleCodecV24.encodeAnswer(wanted.fingerprint(), bundleOf(wanted)));
    await(() -> fromOther.commandsSkipped() == 1);
    // another fingerprint
    first.answer(other.fingerprint(), bundleOf(other));
    await(() -> fromAsked.commandsSkipped() == 1);
    // after the deadline
    nodes.advance(Duration.ofSeconds(10));
    first.answer(wanted.fingerprint(), bundleOf(wanted));
    await(() -> fromAsked.commandsSkipped() == 2);
    assertThat(fetch).isNotDone();
    assertThat(asker.heldSeq(wanted)).isZero();

    exchange(asker).tick(asker.node.links.nanoTime());

    assertThat(result(fetch)).isEmpty();
  }

  @Test
  void theBundleOfAnotherIdentityIsNotTakenForTheOneAskedFor() throws Exception {
    Side asker = nodes.side();
    Side asked = nodes.side();
    Side wanted = nodes.side();
    Side stranger = nodes.side();
    Silent silent = new Silent(asked);
    asker.connect(asked);
    for (byte[] delivered : List.of(bundleOf(stranger), new byte[] {1, 2, 3})) {
      CompletableFuture<Optional<VerifiedBundle>> fetch =
          exchange(asker).fetch(wanted.fingerprint());
      await(() -> silent.requests.size() == 1);

      silent.answer(wanted.fingerprint(), delivered);

      assertThat(result(fetch)).isEmpty();
      silent.requests.clear();
    }
    assertThat(asker.heldSeq(stranger)).isZero();
    assertThat(asker.heldSeq(wanted)).isZero();
  }

  @Test
  void aClosedLinkMovesTheRequestOn() throws Exception {
    Side asker = nodes.side();
    Side asked = nodes.side();
    Silent silent = new Silent(asked);
    asker.connect(asked);
    CompletableFuture<Optional<VerifiedBundle>> fetch = exchange(asker).fetch(asked.fingerprint());
    await(() -> silent.requests.size() == 1);

    asker.linkTo(asked).close("test");
    exchange(asker).tick(asker.node.links.nanoTime());

    assertThat(result(fetch)).isEmpty();
  }

  @Test
  void aLinkHasFourRequestsOpenAtMost() throws Exception {
    Side asker = nodes.side();
    Side asked = nodes.side();
    Silent silent = new Silent(asked);
    asker.connect(asked);
    List<CompletableFuture<Optional<VerifiedBundle>>> fetches = new ArrayList<>();
    for (int i = 1; i <= 5; i++) {
      byte[] bytes = new byte[Fingerprint.LENGTH];
      bytes[0] = (byte) i;
      fetches.add(exchange(asker).fetch(new Fingerprint(bytes)));
    }

    await(() -> silent.requests.size() == 4);
    assertThat(result(fetches.get(4))).isEmpty();
    assertThat(exchange(asker).openFetches()).isEqualTo(4);
    nodes.advance(Duration.ofSeconds(10));
    exchange(asker).tick(asker.node.links.nanoTime());
    assertThat(fetches).allMatch(CompletableFuture::isDone);
    assertThat(silent.requests).hasSize(4);
  }

  @Test
  void aConnectionGets256BundlesADayAndAnAddress256AtOnceAndThenOneASecond() throws Exception {
    nodes.freezeClock();
    Side node = nodes.side();
    LightClientV24 first = node.lightClient();
    Fingerprint own = node.fingerprint();
    for (int i = 0; i < 256; i++) {
      assertThat(ask(first, own)).isNotEmpty();
    }
    assertThat(ask(first, own)).isEmpty();

    // the address has had its share too, whatever the connection
    LightClientV24 second = node.lightClient();
    assertThat(ask(second, own)).isEmpty();
    nodes.advance(Duration.ofSeconds(1));
    assertThat(ask(second, own)).isNotEmpty();
    assertThat(ask(second, own)).isEmpty();

    // the first connection stays at its limit until its day is over
    nodes.advance(Duration.ofHours(23));
    assertThat(ask(first, own)).isEmpty();
    assertThat(ask(second, own)).isNotEmpty();
    nodes.advance(Duration.ofHours(1));
    assertThat(ask(first, own)).isNotEmpty();
  }
}
