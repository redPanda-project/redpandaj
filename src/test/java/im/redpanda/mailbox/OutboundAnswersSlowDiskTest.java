package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundService.DepositResult;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.AckFetchResponse;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.FetchResponse;
import im.redpanda.outbound.v1.FlaschenpostPutResponse;
import im.redpanda.outbound.v1.MailItem;
import im.redpanda.outbound.v1.Notify;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.RevokeOhResponse;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import im.redpanda.proto.FlaschenpostPut;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * The answers of a connection while a commit of the store takes long: the commit is held up by a
 * latch. The handlers are called on the test thread, so that they return at all shows that the
 * connection is not held up.
 */
@Timeout(value = 20, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OutboundAnswersSlowDiskTest {

  private static final KademliaId NODE_ID = new KademliaId();

  private static final long WAIT_SECONDS = 3;

  @TempDir Path dir;

  private final NodeId clientA = NodeId.generateWithSimpleKey();
  private final NodeId clientB = NodeId.generateWithSimpleKey();
  private final Gate gate = new Gate();
  private final AtomicInteger failedCommands = new AtomicInteger();

  /** The frames that were out when a failed command ended the link. */
  private volatile int writtenAtFailure = -1;

  private OutboundStore store;
  private OutboundService service;
  private ServerContext context;
  private Peer peer;

  private static final class Gate implements Consumer<Runnable> {
    private final AtomicBoolean hold = new AtomicBoolean();
    private final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch held = new CountDownLatch(1);
    final AtomicBoolean fail = new AtomicBoolean();

    @Override
    public void accept(Runnable commit) {
      if (hold.get()) {
        held.countDown();
        try {
          release.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
      if (fail.compareAndSet(true, false)) {
        throw new IllegalStateException("disk full");
      }
      commit.run();
    }

    void close() {
      hold.set(true);
    }

    void open() {
      hold.set(false);
      release.countDown();
    }
  }

  @BeforeEach
  void setUp() {
    open();
    store.handles().put(oh(clientA), handle(clientA));
    store.handles().put(oh(clientB), handle(clientB));
    store.mailbox().addMessage(oh(clientA), item("a"));
    store.mailbox().addMessage(oh(clientB), item("b"));
  }

  private void open() {
    store = OutboundStore.fileBacked(dir.resolve("o.mapdb").toString(), gate);
    service = new OutboundService(store, NODE_ID);
    context = ServerContext.buildDefaultServerContext();
    context.setOutboundService(service);
    peer =
        new Peer("127.0.0.1", 9500) {
          @Override
          public void disconnectConnection(SocketChannel connection, String reason) {
            if (connection == getSocketChannel()) {
              writtenAtFailure = written().size();
              failedCommands.incrementAndGet();
            }
            super.disconnectConnection(connection, reason);
          }
        };
    peer.setConnected(true);
    peer.setLightClient(true);
    PeerTestSupport.initWriteBuffer(peer, 65536);
  }

  @AfterEach
  void closeStore() {
    gate.open();
    store.close();
  }

  @Test
  void otherRequestsAreAnsweredWhileADepositWaitsForTheDisk() throws Exception {
    gate.close();

    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    service.handleFetch(peer, fetch(clientB));
    service.handleFetch(peer, fetch(clientA));
    service.handleSubscribe(peer, subscribe(clientB));

    assertThat(commands(answers(3)))
        .containsExactly(
            Command.OUTBOUND_FETCH_RES, Command.OUTBOUND_FETCH_RES, Command.OUTBOUND_SUBSCRIBE_RES);
  }

  @Test
  void theRecipientHasADepositBeforeItsSenderGetsAnAnswer() throws Exception {
    service.handleSubscribe(peer, subscribe(clientA));
    NodeId sender = NodeId.generateWithSimpleKey();
    store.handles().put(oh(sender), handle(sender));
    service.handleSubscribe(peer, subscribe(sender));
    answers(2);
    ReturnPath ackPath = new ReturnPath(oh(sender), new byte[16], List.of());
    gate.close();

    MailboxDepositPolicy.handlePut(
        context,
        service,
        putMessage(clientA).setReturnPath(ByteString.copyFrom(ackPath.serialize())).build(),
        peer);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    // the recipient is told and can fetch; no answer and no R-ACK
    assertThat(commands(answers(1))).containsExactly(Command.OUTBOUND_NOTIFY);
    service.handleFetch(peer, fetch(clientA));
    assertThat(FetchResponse.parseFrom(answers(1).get(0).body()).getItemsList()).hasSize(2);
    assertThat(store.mailbox().lastAssignedSeq(oh(sender))).isZero();
    gate.open();

    // the answer and the notify of the R-ACK, none for the recipient again
    List<Frame> frames = answers(2);
    assertThat(commands(frames))
        .containsExactlyInAnyOrder(Command.FLASCHENPOST_PUT_RES, Command.OUTBOUND_NOTIFY);
    for (Frame frame : frames) {
      if (frame.command() == Command.OUTBOUND_NOTIFY) {
        assertThat(Notify.parseFrom(frame.body()).getOhId()).isEqualTo(oh(sender).toByteString());
      }
    }
    assertThat(store.mailbox().fetchMessages(oh(sender), 10)).hasSize(1);
  }

  @Test
  void aDepositAckedBeforeItsCommitIsConfirmedOnceThatSucceeds() throws Exception {
    CompletableFuture<DepositResult> confirmation = ackBeforeTheCommit();
    assertThat(confirmation).isNotDone();
    assertThat(written()).isEmpty();
    gate.open();

    assertThat(confirmation.get(WAIT_SECONDS, TimeUnit.SECONDS)).isEqualTo(DepositResult.DEPOSITED);
    assertThat(commands(answers(1))).containsExactly(Command.OUTBOUND_ACK_FETCH_RES);
    assertThat(store.mailbox().fetchMessages(oh(clientA), 10)).isEmpty();
  }

  @Test
  void aDepositAckedBeforeItsCommitFailsIsNeitherConfirmedNorBack() throws Exception {
    CompletableFuture<DepositResult> confirmation = ackBeforeTheCommit();
    gate.fail.set(true);
    gate.open();

    assertThatThrownBy(() -> confirmation.get(WAIT_SECONDS, TimeUnit.SECONDS))
        .hasRootCauseMessage("disk full");
    await(() -> failedCommands.get() > 0 && service.openAnswerLanes() == 0);
    // the ack is not answered either
    assertThat(writtenAtFailure).isZero();
    // what was committed before is there, the lost deposit is not
    assertThat(store.mailbox().fetchMessages(oh(clientA), 10))
        .extracting(item -> item.getPayload().toStringUtf8())
        .containsExactly("a");
  }

  /**
   * A deposit that the recipient fetches and acks while its commit is held up.
   *
   * @return what its sender is told
   */
  private CompletableFuture<DepositResult> ackBeforeTheCommit() throws Exception {
    gate.close();
    CompletableFuture<DepositResult> confirmation = new CompletableFuture<>();
    service.depositLater(
        oh(clientA),
        new byte[] {1},
        null,
        (result, failure) -> {
          if (failure == null) {
            confirmation.complete(result);
          } else {
            confirmation.completeExceptionally(failure);
          }
        });
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    List<MailItem> fetched = store.mailbox().fetchMessages(oh(clientA), 10);
    assertThat(fetched).hasSize(2);
    service.handleAckFetch(peer, ack(clientA, clientA, fetched.get(1).getSequenceId()));
    await(() -> store.mailbox().usedBytes(oh(clientA)) == 0);
    return confirmation;
  }

  @Test
  void aRefusedAckWaitsBehindTheOneBeforeIt() throws Exception {
    gate.close();

    service.handleAckFetch(peer, ack(clientA, clientA));
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    service.handleAckFetch(peer, ack(clientA, clientB)); // signed with the wrong key
    assertThat(written()).isEmpty();
    gate.open();

    List<Frame> frames = answers(2);
    assertThat(AckFetchResponse.parseFrom(frames.get(0).body()).getStatus()).isEqualTo(Status.OK);
    assertThat(AckFetchResponse.parseFrom(frames.get(1).body()).getStatus())
        .isEqualTo(Status.INVALID_SIGNATURE);
    await(() -> service.openAnswerLanes() == 0);
  }

  @Test
  void aRegistrationIsAnsweredAndAnnouncedOnlyOnceItIsDurable() throws Exception {
    NodeId fresh = NodeId.generateWithSimpleKey();
    AtomicInteger announced = new AtomicInteger();
    service.setOhRegisteredListener(id -> announced.incrementAndGet());
    gate.close();

    service.handleRegister(peer, register(fresh));
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    assertThat(written()).isEmpty();
    assertThat(announced).hasValue(0);
    gate.open();

    assertThat(commands(answers(1))).containsExactly(Command.OUTBOUND_REGISTER_OH_RES);
    assertThat(announced).hasValue(1);
  }

  @Test
  void aFailedCommitClosesTheConnectionBeforeLaterAnswersAreLetGo() throws Exception {
    gate.close();

    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    MailboxDepositPolicy.handlePut(
        context,
        service,
        putMessage(clientA).setContent(ByteString.copyFrom(new byte[70_000])).build(),
        peer);
    assertThat(written()).isEmpty();
    gate.fail.set(true);
    gate.open();

    await(() -> failedCommands.get() == 1 && service.openAnswerLanes() == 0);
    assertThat(peer.isConnected()).isFalse();
    // neither the answer to the failed request nor the one behind it is out
    assertThat(writtenAtFailure).isZero();
  }

  @Test
  void aRevokeIsAnsweredOnlyOnceItIsDurable() throws Exception {
    gate.close();

    service.handleRevoke(peer, revoke(clientA));
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    service.handleRevoke(peer, revoke(clientA)); // gone in memory, waits for the first
    assertThat(written()).isEmpty();
    gate.open();

    List<Frame> frames = answers(2);
    assertThat(RevokeOhResponse.parseFrom(frames.get(0).body()).getStatus()).isEqualTo(Status.OK);
    assertThat(RevokeOhResponse.parseFrom(frames.get(1).body()).getStatus())
        .isEqualTo(Status.NOT_FOUND);
  }

  @Test
  void aForwardThatThrowsClosesTheConnection() {
    Peer broken =
        new Peer("127.0.0.1", 9501) {
          @Override
          public KademliaId getKademliaId() {
            throw new IllegalStateException("forwarding fails");
          }
        };
    broken.setConnected(true);
    broken.setLightClient(true);
    PeerTestSupport.initWriteBuffer(broken, 65536);
    peer = broken;

    assertThatThrownBy(() -> put(NodeId.generateWithSimpleKey())).hasMessage("forwarding fails");

    assertThat(broken.isConnected()).isFalse();
    assertThat(service.openAnswerLanes()).isZero();
  }

  @Test
  void aRequestThatThrowsInItsHandlerClosesItsConnection() throws Exception {
    store.beforeRollback =
        () -> {
          throw new IllegalStateException("rollback failed");
        };
    gate.close();
    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    gate.fail.set(true);
    gate.open();
    await(() -> failedCommands.get() == 1);

    OutboundCommandHandler handler = new OutboundCommandHandler(service);
    assertClosesItsConnection(
        connection -> handler.handleRegister(connection, register(clientA).toByteArray()));
    assertClosesItsConnection(
        connection -> handler.handleFetch(connection, fetch(clientA).toByteArray()));
    assertClosesItsConnection(
        connection -> handler.handleRevoke(connection, revoke(clientA).toByteArray()));
    assertClosesItsConnection(
        connection -> handler.handleAckFetch(connection, ack(clientA, clientA).toByteArray()));
    assertClosesItsConnection(
        connection -> handler.handleSubscribe(connection, subscribe(clientA).toByteArray()));
    assertClosesItsConnection(
        connection ->
            MailboxDepositPolicy.handlePut(
                context, service, putMessage(clientA).build(), connection));
  }

  private interface Command23 {
    void run(Peer connection) throws Exception;
  }

  private static void assertClosesItsConnection(Command23 command) {
    Peer connection = newPeer();
    assertThatThrownBy(() -> command.run(connection)).hasMessage("rollback failed");
    assertThat(connection.isConnected()).isFalse();
  }

  @Test
  void aFetchStillKnowsItsMailboxAfterItWasLoadedAgain() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    CountDownLatch reading = new CountDownLatch(1);
    store.mailbox().beforeRead =
        key -> {
          reading.countDown();
          awaitLatch(read);
        };
    try {
      service.handleFetch(peer, fetch(clientA));
      assertThat(reading.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      failACommit(() -> store.mailbox().addMessage(oh(clientB), item("lost")));
      assertThat(store.removeHandle(oh(clientA))).isTrue();
      store.handles().put(oh(clientA), handle(clientA));
      store.mailbox().addMessage(oh(clientA), item("new"));
    } finally {
      read.countDown();
    }

    FetchResponse response = FetchResponse.parseFrom(answers(1).get(0).body());
    assertThat(response.getStatus()).isEqualTo(Status.NOT_FOUND);
  }

  @Test
  void aFetchReadsAMailboxWhoseRemovalWasNotWritten() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    CountDownLatch reading = new CountDownLatch(1);
    store.mailbox().beforeRead =
        key -> {
          reading.countDown();
          awaitLatch(read);
        };
    try {
      service.handleFetch(peer, fetch(clientA));
      assertThat(reading.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      failACommit(() -> store.removeHandle(oh(clientA)));
    } finally {
      read.countDown();
    }

    FetchResponse response = FetchResponse.parseFrom(answers(1).get(0).body());
    assertThat(response.getStatus()).isEqualTo(Status.OK);
    assertThat(response.getItemsCount()).isEqualTo(1);
  }

  private void failACommit(Runnable operation) {
    gate.fail.set(true);
    assertThatThrownBy(operation::run).hasMessage("disk full");
  }

  @Test
  void anAckDoesNothingToAMailboxThatWasRegisteredAnewDuringItsRead() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    CountDownLatch reading = new CountDownLatch(1);
    store.mailbox().beforeRead =
        key -> {
          reading.countDown();
          awaitLatch(read);
        };
    try {
      service.handleAckFetch(peer, ack(clientA, clientA));
      assertThat(reading.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(store.removeHandle(oh(clientA))).isTrue();
      store.handles().put(oh(clientA), handle(clientA));
      store.mailbox().addMessage(oh(clientA), item("new"));
    } finally {
      read.countDown();
    }

    assertThat(AckFetchResponse.parseFrom(answers(1).get(0).body()).getStatus())
        .isEqualTo(Status.OK);
    assertThat(store.mailbox().fetchMessages(oh(clientA), 10)).hasSize(1);
  }

  @Test
  void anAnswerDoesNotGoToALaterConnection() throws Exception {
    gate.close();
    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

    try (SocketChannel next = SocketChannel.open()) {
      peer.setSocketChannel(next);
      service.handleSubscribe(peer, subscribe(clientB));
      gate.open();

      await(() -> service.openAnswerLanes() == 0);
      assertThat(commands(written())).containsExactly(Command.OUTBOUND_SUBSCRIBE_RES);
    }
  }

  @Test
  void aBusyStoreTellsTheSenderToComeAgain() throws Exception {
    NodeId sender = NodeId.generateWithSimpleKey();
    store.handles().put(oh(sender), handle(sender));
    ReturnPath ackPath = new ReturnPath(oh(sender), new byte[16], List.of());
    gate.close();
    for (int i = 0; i < StoreWriter.MAX_PENDING_OPERATIONS; i++) {
      int n = i;
      store.txLater(
          () -> {
            store.handles().put(oh(clientB), new HandleRecord(new byte[32], n, Long.MAX_VALUE));
            return null;
          });
    }

    MailboxDepositPolicy.handlePut(
        context,
        service,
        putMessage(clientA).setReturnPath(ByteString.copyFrom(ackPath.serialize())).build(),
        peer);

    assertThat(putStatus(answers(1).get(0))).isEqualTo(Status.RATE_LIMIT);
    assertThat(store.mailbox().lastAssignedSeq(oh(sender))).isZero();
  }

  @Test
  void aMailboxReadFromTheFileKeepsThePlaceOfItsAnswer() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    store.mailbox().beforeRead = key -> awaitLatch(read);
    try {
      service.handleFetch(peer, fetch(clientA));
      service.handleAckFetch(peer, ack(clientB, clientB));
      for (int i = 1; i < MailboxLimits.MAX_OPEN_FETCHES; i++) {
        service.handleFetch(peer, fetch(clientA));
      }
      service.handleFetch(peer, fetch(clientA));
      service.handleSubscribe(peer, subscribe(clientA));

      assertThat(commands(answers(1))).containsExactly(Command.OUTBOUND_SUBSCRIBE_RES);
    } finally {
      read.countDown();
    }

    List<Frame> frames = answers(MailboxLimits.MAX_OPEN_FETCHES + 2);
    List<FetchResponse> fetched = new ArrayList<>();
    for (Frame frame : frames) {
      if (frame.command() == Command.OUTBOUND_FETCH_RES) {
        fetched.add(FetchResponse.parseFrom(frame.body()));
      }
    }
    assertThat(fetched).hasSize(MailboxLimits.MAX_OPEN_FETCHES + 1);
    assertThat(fetched.subList(0, MailboxLimits.MAX_OPEN_FETCHES))
        .allSatisfy(response -> assertThat(response.getItemsCount()).isEqualTo(1));
    assertThat(fetched.get(MailboxLimits.MAX_OPEN_FETCHES).getStatus())
        .isEqualTo(Status.RATE_LIMIT);
  }

  @Test
  void closingSendsTheAnswersThatBecomeDurable() throws Exception {
    gate.close();
    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
    assertThat(written()).isEmpty();
    Thread release = Thread.ofVirtual().unstarted(gate::open);

    release.start();
    store.close();

    assertThat(putStatus(written().get(0))).isEqualTo(Status.OK);
  }

  @Test
  void aConnectionWithTooManyAnswersWaitingIsClosed() {
    AnswerOrder order = new AnswerOrder();
    order.open(peer, Command.OUTBOUND_FETCH_RES);
    for (int i = 1; i < AnswerOrder.MAX_WAITING; i++) {
      order.open(peer, Command.OUTBOUND_FETCH_RES).send(new byte[1]);
    }
    assertThat(peer.isConnected()).isTrue();

    order.open(peer, Command.OUTBOUND_FETCH_RES).send(new byte[1]);

    assertThat(peer.isConnected()).isFalse();
  }

  @Test
  void aFailedCommitLeavesALaterConnectionOpen() throws Exception {
    peer = newPeer();
    gate.close();
    put(clientA);
    assertThat(gate.held.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();

    try (SocketChannel next = SocketChannel.open()) {
      peer.setSocketChannel(next);
      gate.fail.set(true);
      gate.open();

      await(() -> service.openAnswerLanes() == 0);
      assertThat(peer.isConnected()).isTrue();
      assertThat(next.isOpen()).isTrue();
    }
  }

  @Test
  void heldFetchesAreBoundedPerMailboxAndForTheNode() throws Exception {
    List<NodeId> mailboxes = new ArrayList<>();
    int full = MailboxLimits.MAX_HELD_FETCHES / MailboxLimits.MAX_HELD_FETCHES_PER_MAILBOX;
    for (int i = 0; i <= full; i++) {
      NodeId mailbox = NodeId.generateWithSimpleKey();
      store.handles().put(oh(mailbox), handle(mailbox));
      store.mailbox().addMessage(oh(mailbox), item("x"));
      mailboxes.add(mailbox);
    }
    store.close();
    open();
    NodeId cached = NodeId.generateWithSimpleKey();
    store.handles().put(oh(cached), handle(cached));
    CountDownLatch read = new CountDownLatch(1);
    store.mailbox().beforeRead = key -> awaitLatch(read);
    List<Peer> waiting = new ArrayList<>();
    try {
      for (int i = 0; i < full; i++) {
        Peer connection = newPeer();
        for (int j = 0; j < MailboxLimits.MAX_HELD_FETCHES_PER_MAILBOX; j++) {
          service.handleFetch(connection, fetch(mailboxes.get(i)));
        }
        assertThat(written(connection)).isEmpty();
        waiting.add(connection);
        if (i == 0) {
          assertFetchStatus(mailboxes.get(0), Status.RATE_LIMIT); // the mailbox is full
        }
      }
      assertFetchStatus(mailboxes.get(full), Status.RATE_LIMIT); // the node is full
      assertFetchStatus(cached, Status.OK); // nothing to hold
    } finally {
      read.countDown();
    }

    for (Peer connection : waiting) {
      await(() -> written(connection).size() == MailboxLimits.MAX_HELD_FETCHES_PER_MAILBOX);
    }
    await(() -> service.openAnswerLanes() == 0);
    // the places are free again
    store.close();
    open();
    CountDownLatch again = new CountDownLatch(1);
    store.mailbox().beforeRead = key -> awaitLatch(again);
    try {
      service.handleFetch(peer, fetch(mailboxes.get(full)));
      assertThat(written()).isEmpty();
    } finally {
      again.countDown();
    }
    assertThat(FetchResponse.parseFrom(answers(1).get(0).body()).getStatus()).isEqualTo(Status.OK);
  }

  private void assertFetchStatus(NodeId mailbox, Status status) throws IOException {
    Peer connection = newPeer();
    service.handleFetch(connection, fetch(mailbox));
    await(() -> written(connection).size() == 1);
    assertThat(FetchResponse.parseFrom(written(connection).get(0).body()).getStatus())
        .isEqualTo(status);
  }

  @Test
  void aFetchOfAClosedConnectionIsNotAnswered() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    store.mailbox().beforeRead = key -> awaitLatch(read);
    try {
      service.handleFetch(peer, fetch(clientA));
      peer.setConnected(false);
    } finally {
      read.countDown();
    }

    await(() -> service.openAnswerLanes() == 0);
    assertThat(written()).isEmpty();
  }

  @Test
  void aWaitingFetchDoesNotReadAMailboxRegisteredAnew() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    CountDownLatch reading = new CountDownLatch(1);
    store.mailbox().beforeRead =
        key -> {
          reading.countDown();
          awaitLatch(read);
        };
    try {
      service.handleFetch(peer, fetch(clientA));
      assertThat(reading.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
      assertThat(store.removeHandle(oh(clientA))).isTrue();
      store.handles().put(oh(clientA), handle(clientA));
      store.mailbox().addMessage(oh(clientA), item("new"));
    } finally {
      read.countDown();
    }

    FetchResponse response = FetchResponse.parseFrom(answers(1).get(0).body());
    assertThat(response.getStatus()).isEqualTo(Status.NOT_FOUND);
    assertThat(response.getItemsCount()).isZero();
  }

  @Test
  void theStoreIsFreeBetweenTheAnswersOfWaitingFetches() throws Exception {
    store.close();
    open();
    CountDownLatch read = new CountDownLatch(1);
    store.mailbox().beforeRead = key -> awaitLatch(read);
    AtomicInteger sections = new AtomicInteger();
    AtomicInteger free = new AtomicInteger();
    store.mailbox().betweenWaiters =
        () -> {
          sections.incrementAndGet();
          Thread other = Thread.ofVirtual().start(() -> store.handles().count());
          try {
            if (other.join(Duration.ofSeconds(WAIT_SECONDS))) {
              free.incrementAndGet();
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        };
    try {
      service.handleFetch(peer, fetch(clientA));
      service.handleFetch(peer, fetch(clientA));
    } finally {
      read.countDown();
    }

    answers(2);
    assertThat(sections).hasValue(2);
    assertThat(free).hasValue(2);
  }

  @Test
  void anAnswerThatCannotBeWrittenHoldsUpNothingAndEndsTheConnection() {
    AtomicBoolean failing = new AtomicBoolean(true);
    AtomicInteger written = new AtomicInteger();
    Peer broken =
        new Peer("127.0.0.1", 9502) {
          @Override
          public boolean enqueueFrameOn(SocketChannel connection, byte command, byte[] payload) {
            if (failing.getAndSet(false)) {
              throw new IllegalStateException("write fails");
            }
            written.incrementAndGet();
            return true;
          }
        };
    broken.setConnected(true);
    AnswerOrder order = new AnswerOrder();
    AnswerOrder.Answer first = order.open(broken, Command.OUTBOUND_FETCH_RES);
    AnswerOrder.Answer second = order.open(broken, Command.OUTBOUND_FETCH_RES);
    second.send(new byte[1]);

    first.send(new byte[1]);

    assertThat(order.lanes()).isZero();
    // nothing follows on the answer that is missing
    assertThat(written).hasValue(0);
    assertThat(broken.isConnected()).isFalse();
  }

  // --- helpers ---

  private static Peer newPeer() {
    Peer connection = new Peer("127.0.0.1", 9503);
    connection.setConnected(true);
    connection.setLightClient(true);
    PeerTestSupport.initWriteBuffer(connection, 65536);
    return connection;
  }

  private record Frame(byte command, byte[] body) {}

  /** The frames written to the peer so far. */
  private List<Frame> written() {
    return written(peer);
  }

  private static List<Frame> written(Peer peer) {
    PeerTestSupport.writeBufferLock(peer).lock();
    try {
      ByteBuffer copy = PeerTestSupport.writeBuffer(peer).duplicate().flip();
      List<Frame> frames = new ArrayList<>();
      while (copy.hasRemaining()) {
        byte command = copy.get();
        byte[] body = new byte[copy.getInt()];
        copy.get(body);
        frames.add(new Frame(command, body));
      }
      return frames;
    } finally {
      PeerTestSupport.writeBufferLock(peer).unlock();
    }
  }

  /** Waits for {@code count} frames, and takes them out of the buffer. */
  private List<Frame> answers(int count) {
    await(() -> written().size() >= count);
    List<Frame> frames = written();
    assertThat(frames).hasSize(count);
    PeerTestSupport.writeBuffer(peer).clear();
    return frames;
  }

  private static List<Byte> commands(List<Frame> frames) {
    return frames.stream().map(Frame::command).toList();
  }

  private static Status putStatus(Frame frame) throws IOException {
    assertThat(frame.command()).isEqualTo(Command.FLASCHENPOST_PUT_RES);
    return FlaschenpostPutResponse.parseFrom(frame.body()).getStatus();
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
    while (!condition.getAsBoolean()) {
      assertThat(System.nanoTime()).as("waited too long").isLessThan(deadline);
      Thread.onSpinWait();
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await(20, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void put(NodeId to) {
    MailboxDepositPolicy.handlePut(context, service, putMessage(to).build(), peer);
  }

  private static FlaschenpostPut.Builder putMessage(NodeId to) {
    return FlaschenpostPut.newBuilder()
        .setOhId(oh(to).toByteString())
        .setContent(ByteString.copyFromUtf8("hello"))
        .setWantResponse(true);
  }

  private static OhId oh(NodeId node) {
    return OhId.derivedFrom(node.getVerifyKeyBytes());
  }

  private static HandleRecord handle(NodeId node) {
    return MailboxOwner.of(node).record(NODE_ID, 1L, Long.MAX_VALUE);
  }

  private static MailItem item(String payload) {
    return MailItem.newBuilder().setPayload(ByteString.copyFromUtf8(payload)).build();
  }

  private static byte[] nonce() {
    byte[] nonce = new byte[16];
    new SecureRandom().nextBytes(nonce);
    return nonce;
  }

  /** The signature over version byte, command, oh_id and what {@code rest} adds. */
  private static ByteString sign(
      NodeId key, byte command, NodeId mailbox, int length, Consumer<ByteBuffer> rest) {
    byte[] id = oh(mailbox).toBytes();
    ByteBuffer buffer = ByteBuffer.allocate(2 + id.length + length);
    buffer.put(OutboundAuth.SIGNING_VERSION_ED25519).put(command).put(id);
    rest.accept(buffer);
    return ByteString.copyFrom(key.sign(buffer.array()));
  }

  private static FetchRequest fetch(NodeId mailbox) {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    return FetchRequest.newBuilder()
        .setOhId(oh(mailbox).toByteString())
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setLimit(10)
        .setSignature(
            sign(
                mailbox,
                Command.OUTBOUND_FETCH_REQ,
                mailbox,
                8 + nonce.length + 4 + 8,
                b -> b.putLong(now).put(nonce).putInt(10).putLong(0)))
        .build();
  }

  private static SubscribeRequest subscribe(NodeId mailbox) {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    return SubscribeRequest.newBuilder()
        .setOhId(oh(mailbox).toByteString())
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setSignature(
            sign(
                mailbox,
                Command.OUTBOUND_SUBSCRIBE_REQ,
                mailbox,
                8 + nonce.length,
                b -> b.putLong(now).put(nonce)))
        .build();
  }

  private static RevokeOhRequest revoke(NodeId mailbox) {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    return RevokeOhRequest.newBuilder()
        .setOhId(oh(mailbox).toByteString())
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setSignature(
            sign(
                mailbox,
                Command.OUTBOUND_REVOKE_OH_REQ,
                mailbox,
                8 + nonce.length,
                b -> b.putLong(now).put(nonce)))
        .build();
  }

  private static AckFetchRequest ack(NodeId mailbox, NodeId key) {
    return ack(mailbox, key, 1);
  }

  private static AckFetchRequest ack(NodeId mailbox, NodeId key, long upTo) {
    long now = System.currentTimeMillis();
    byte[] nonce = nonce();
    return AckFetchRequest.newBuilder()
        .setOhId(oh(mailbox).toByteString())
        .setAckedSequenceId(upTo)
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setSignature(
            sign(
                key,
                Command.OUTBOUND_ACK_FETCH_REQ,
                mailbox,
                8 + 8 + nonce.length,
                b -> b.putLong(upTo).putLong(now).put(nonce)))
        .build();
  }

  private static RegisterOhRequest register(NodeId mailbox) {
    long now = System.currentTimeMillis();
    long expires = now + 3_600_000;
    byte[] nonce = nonce();
    return RegisterOhRequest.newBuilder()
        .setOhId(oh(mailbox).toByteString())
        .setOhAuthPublicKey(ByteString.copyFrom(mailbox.getVerifyKeyBytes()))
        .setRequestedExpiresAt(expires)
        .setTimestampMs(now)
        .setNonce(ByteString.copyFrom(nonce))
        .setSignature(
            sign(
                mailbox,
                Command.OUTBOUND_REGISTER_OH_REQ,
                mailbox,
                8 + 8 + nonce.length,
                b -> b.putLong(expires).putLong(now).put(nonce)))
        .setOwnerSignature(
            ByteString.copyFrom(MailboxOwner.of(mailbox).ownerSignature(NODE_ID, expires)))
        .build();
  }
}
