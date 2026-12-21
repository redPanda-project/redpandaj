package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import im.redpanda.core.Command;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.mailbox.OutboundHandleStore.PutOutcome;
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
import im.redpanda.transport.Peer;
import im.redpanda.transport.PeerTestSupport;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * T211: per-source limits on mailbox requests (register, fetch, ack, subscribe) and the node-wide
 * cap on the number of mailboxes. The service runs on a fake nano clock (no sleeps); a peer's
 * source address is its {@code ip} string, so a "reconnect" is a new {@link Peer} with the same
 * address.
 */
class OutboundServiceLimitsTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private final AtomicLong nanos = new AtomicLong(1_000_000_000L);
  private OutboundStore store;
  private OutboundService service;
  private int nextPort = 40_000;

  @BeforeEach
  void setUp() {
    store = OutboundStore.inMemory();
    service = new OutboundService(store, nanos::get, peer -> literal(peer.getIp()));
  }

  // --- register per source ---

  @Test
  void reconnectFromTheSameAddressDoesNotResetTheRegisterBudget() throws Exception {
    Client client = new Client();
    // Six connections from one address, each spending its full per-connection window: the source
    // budget of 30 is used up, although no single connection is over its own limit.
    int perSource = MailboxLimits.REGISTER_PER_SOURCE_BURST;
    int perConnection = MailboxLimits.REGISTER_LIMIT_PER_WINDOW;
    for (int c = 0; c < perSource / perConnection; c++) {
      Peer connection = connect("10.0.0.1");
      for (int i = 0; i < perConnection; i++) {
        assertThat(register(connection, client, newOhId())).isEqualTo(Status.OK);
      }
    }

    Peer reconnected = connect("10.0.0.1");
    assertThat(register(reconnected, client, newOhId())).isEqualTo(Status.RATE_LIMIT);

    // The connection stays usable: one refill interval later the same connection gets through.
    advanceMillis(60_000 / (long) MailboxLimits.REGISTER_PER_SOURCE_REFILL_PER_MINUTE);
    assertThat(reconnected.isConnected()).isTrue();
    assertThat(register(reconnected, client, newOhId())).isEqualTo(Status.OK);
  }

  @Test
  void registerBudgetsOfDifferentAddressesAreIndependent() throws Exception {
    Client client = new Client();
    exhaustRegisterBudget("10.0.0.1", client);
    assertThat(register(connect("10.0.0.1"), client, newOhId())).isEqualTo(Status.RATE_LIMIT);

    assertThat(register(connect("10.0.0.2"), client, newOhId())).isEqualTo(Status.OK);
  }

  @Test
  void ipv6AddressesInOneSlash64ShareTheRegisterBudget() throws Exception {
    Client client = new Client();
    exhaustRegisterBudget("2001:db8:1:2::a", client);

    assertThat(register(connect("2001:db8:1:2::b"), client, newOhId()))
        .isEqualTo(Status.RATE_LIMIT);
    assertThat(register(connect("2001:db8:1:3::a"), client, newOhId())).isEqualTo(Status.OK);
  }

  @Test
  void perConnectionRegisterLimitStillAppliesBelowTheSourceBudget() throws Exception {
    Client client = new Client();
    Peer connection = connect("10.0.0.1");
    for (int i = 0; i < MailboxLimits.REGISTER_LIMIT_PER_WINDOW; i++) {
      assertThat(register(connection, client, newOhId())).isEqualTo(Status.OK);
    }
    assertThat(register(connection, client, newOhId())).isEqualTo(Status.RATE_LIMIT);
  }

  @Test
  void registersAreCountedPerSourceBeforeTheSignatureCheck() throws Exception {
    Client client = new Client();
    int perConnection = MailboxLimits.REGISTER_LIMIT_PER_WINDOW;
    for (int c = 0; c < MailboxLimits.REGISTER_PER_SOURCE_BURST / perConnection; c++) {
      Peer connection = connect("10.0.0.1");
      for (int i = 0; i < perConnection; i++) {
        service.handleRegister(connection, withBadSignature(client.register(newOhId())));
        assertThat(readRegister(connection).getStatus()).isEqualTo(Status.INVALID_SIGNATURE);
      }
    }
    assertThat(register(connect("10.0.0.1"), client, newOhId())).isEqualTo(Status.RATE_LIMIT);
    // ... and only that source's budget.
    assertThat(register(connect("10.0.0.2"), client, newOhId())).isEqualTo(Status.OK);
  }

  // --- node-wide mailbox cap ---

  @Test
  void mailboxCapRefusesANewMailboxWithRateLimitButRenewsAnExistingOne() throws Exception {
    Client client = new Client();
    OhId existing = newOhId();
    assertThat(register(connect("10.0.1.1"), client, existing)).isEqualTo(Status.OK);
    fillHandlesUpTo(MailboxLimits.MAX_MAILBOXES);
    assertThat(store.handles().count()).isEqualTo(MailboxLimits.MAX_MAILBOXES);

    OhId fresh = newOhId();
    Peer newcomer = connect("10.0.1.2");
    RegisterOhResponse refused = registerResponse(newcomer, client, fresh);
    assertThat(refused.getStatus()).isEqualTo(Status.RATE_LIMIT);
    assertThat(refused.getStatus()).isNotEqualTo(Status.QUOTA_EXCEEDED);
    assertThat(store.handles().get(fresh)).isNull();
    assertThat(newcomer.isConnected()).isTrue();

    long expiresBefore = store.handles().get(existing).getExpiresAtMs();
    RegisterOhResponse renewed = registerResponse(connect("10.0.1.3"), client, existing, 3_600_000);
    assertThat(renewed.getStatus()).isEqualTo(Status.OK);
    assertThat(store.handles().get(existing).getExpiresAtMs()).isGreaterThan(expiresBefore);
    assertThat(store.handles().count()).isEqualTo(MailboxLimits.MAX_MAILBOXES);

    // Revoking a mailbox frees a slot for the refused one.
    assertThat(revoke(connect("10.0.1.3"), client, existing)).isEqualTo(Status.OK);
    assertThat(store.handles().count()).isEqualTo(MailboxLimits.MAX_MAILBOXES - 1);
    assertThat(register(newcomer, client, fresh)).isEqualTo(Status.OK);
    assertThat(store.handles().count()).isEqualTo(MailboxLimits.MAX_MAILBOXES);
  }

  @Test
  void putWithinCapCreatesUpToTheCapAndAlwaysRenews() {
    OutboundHandleStore handles = store.handles();
    OhId a = newOhId();
    OhId b = newOhId();
    OhId c = newOhId();
    assertThat(handles.putWithinCap(a, record(60_000), 2)).isEqualTo(PutOutcome.CREATED);
    assertThat(handles.putWithinCap(b, record(60_000), 2)).isEqualTo(PutOutcome.CREATED);
    assertThat(handles.putWithinCap(c, record(60_000), 2)).isEqualTo(PutOutcome.REFUSED_CAP);
    assertThat(handles.get(c)).isNull();
    assertThat(handles.putWithinCap(a, record(120_000), 2)).isEqualTo(PutOutcome.RENEWED);
    // An expired handle still occupies its slot until the cleanup removes it, and renews.
    assertThat(handles.putWithinCap(b, record(-1), 2)).isEqualTo(PutOutcome.RENEWED);
    assertThat(handles.putWithinCap(b, record(60_000), 2)).isEqualTo(PutOutcome.RENEWED);
    assertThat(handles.count()).isEqualTo(2);
  }

  @Test
  void mailboxCountFollowsCreateRenewRevokeAndExpiry() {
    OutboundHandleStore handles = store.handles();
    OhId a = newOhId();
    OhId b = newOhId();
    OhId c = newOhId();
    handles.put(a, record(60_000));
    handles.put(a, record(120_000)); // renewal
    handles.put(b, record(-60_000)); // already expired
    handles.putWithinCap(c, record(60_000), MailboxLimits.MAX_MAILBOXES);
    assertThat(handles.count()).isEqualTo(3);

    store.removeHandle(a); // revoke path
    store.removeHandle(a); // removing an absent handle changes nothing
    assertThat(handles.count()).isEqualTo(2);

    assertThat(store.cleanupExpiredHandles(System.currentTimeMillis())).isEqualTo(1);
    assertThat(handles.count()).isEqualTo(1);
    assertThat(handles.get(c)).isNotNull();
  }

  @Test
  void mailboxCountIsReadFromTheStoreOnOpen(@TempDir Path dir) {
    String path = dir.resolve("outbound_v2_test.mapdb").toString();
    OutboundStore first = OutboundStore.fileBacked(path);
    try {
      for (int i = 0; i < 3; i++) {
        first.handles().put(newOhId(), record(60_000));
      }
    } finally {
      first.close();
    }

    OutboundStore reopened = OutboundStore.fileBacked(path);
    try {
      assertThat(reopened.handles().count()).isEqualTo(3);
      reopened.handles().put(newOhId(), record(60_000));
      assertThat(reopened.handles().count()).isEqualTo(4);
    } finally {
      reopened.close();
    }
  }

  // --- fetch / ack / subscribe per source ---

  @Test
  void fetchOverThePerSourceLimitAnswersRateLimitAndTheConnectionStaysUsable() throws Exception {
    Client client = new Client();
    OhId oh = newOhId();
    assertThat(register(connect("10.0.2.1"), client, oh)).isEqualTo(Status.OK);
    Peer connection = connect("10.0.2.1");

    // Counted before the signature check: requests with a bad signature use up the budget too.
    for (int i = 0; i < MailboxLimits.FETCH_PER_SOURCE_BURST; i++) {
      service.handleFetch(connection, withBadSignature(client.fetch(oh)));
      assertThat(readFetch(connection).getStatus()).isEqualTo(Status.INVALID_SIGNATURE);
    }
    service.handleFetch(connection, client.fetch(oh));
    assertThat(readFetch(connection).getStatus()).isEqualTo(Status.RATE_LIMIT);

    // Only this source's budget is used up.
    Peer other = connect("10.0.2.2");
    service.handleFetch(other, client.fetch(oh));
    assertThat(readFetch(other).getStatus()).isEqualTo(Status.OK);

    advanceMillis(1_000);
    assertThat(connection.isConnected()).isTrue();
    service.handleFetch(connection, client.fetch(oh));
    assertThat(readFetch(connection).getStatus()).isEqualTo(Status.OK);
  }

  @Test
  void ackOverThePerSourceLimitAnswersRateLimitAndTheConnectionStaysUsable() throws Exception {
    Client client = new Client();
    OhId oh = newOhId();
    assertThat(register(connect("10.0.3.1"), client, oh)).isEqualTo(Status.OK);
    Peer connection = connect("10.0.3.1");

    for (int i = 0; i < MailboxLimits.ACK_PER_SOURCE_BURST; i++) {
      service.handleAckFetch(connection, client.ack(oh, 0));
      assertThat(readAck(connection).getStatus()).isEqualTo(Status.OK);
    }
    service.handleAckFetch(connection, client.ack(oh, 0));
    assertThat(readAck(connection).getStatus()).isEqualTo(Status.RATE_LIMIT);

    Peer other = connect("10.0.3.2");
    service.handleAckFetch(other, client.ack(oh, 0));
    assertThat(readAck(other).getStatus()).isEqualTo(Status.OK);

    advanceMillis(1_000);
    service.handleAckFetch(connection, client.ack(oh, 0));
    assertThat(readAck(connection).getStatus()).isEqualTo(Status.OK);
  }

  @Test
  void subscribeOverThePerSourceLimitAnswersRateLimitAndTheConnectionStaysUsable()
      throws Exception {
    Client client = new Client();
    OhId oh = newOhId();
    assertThat(register(connect("10.0.4.1"), client, oh)).isEqualTo(Status.OK);
    Peer connection = connect("10.0.4.1");

    for (int i = 0; i < MailboxLimits.SUBSCRIBE_PER_SOURCE_BURST; i++) {
      service.handleSubscribe(connection, client.subscribe(oh));
      assertThat(readSubscribe(connection).getStatus()).isEqualTo(Status.OK);
    }
    service.handleSubscribe(connection, client.subscribe(oh));
    assertThat(readSubscribe(connection).getStatus()).isEqualTo(Status.RATE_LIMIT);

    Peer other = connect("10.0.4.2");
    service.handleSubscribe(other, client.subscribe(oh));
    assertThat(readSubscribe(other).getStatus()).isEqualTo(Status.OK);

    advanceMillis(1_000);
    service.handleSubscribe(connection, client.subscribe(oh));
    assertThat(readSubscribe(connection).getStatus()).isEqualTo(Status.OK);
  }

  // --- the lab and recovery patterns never hit a limit ---

  /**
   * Five clients on 127.0.0.1 register 3 mailboxes each and subscribe, then poll every 5 s for 10
   * minutes (fetch every mailbox, ack whatever arrived), all in the same instant; halfway through
   * every client reconnects, renews its mailboxes and subscribes again.
   */
  @Test
  void labPatternOfFiveClientsOnLoopbackNeverHitsALimit() throws Exception {
    List<Client> clients = new ArrayList<>();
    for (int i = 0; i < 5; i++) {
      Client client = new Client();
      client.connection = connect("127.0.0.1");
      for (int m = 0; m < 3; m++) {
        client.mailboxes.add(newOhId());
      }
      clients.add(client);
    }

    List<Status> answers = new ArrayList<>();
    for (Client client : clients) {
      connectAndSubscribeAll(client, answers);
    }
    for (int tick = 1; tick <= 120; tick++) {
      advanceMillis(5_000);
      if (tick == 60) {
        for (Client client : clients) {
          client.connection = connect("127.0.0.1");
          connectAndSubscribeAll(client, answers);
        }
      }
      for (Client client : clients) {
        for (OhId oh : client.mailboxes) {
          if (tick % 3 == 0) {
            service.depositMessage(oh, "hello".getBytes(StandardCharsets.UTF_8));
          }
          service.handleFetch(client.connection, client.fetch(oh));
          FetchResponse fetched = readFetch(client.connection);
          answers.add(fetched.getStatus());
          if (fetched.getItemsCount() > 0) {
            service.handleAckFetch(client.connection, client.ack(oh, fetched.getNextCursor()));
            answers.add(readAck(client.connection).getStatus());
          }
        }
      }
    }

    assertThat(answers).hasSizeGreaterThan(1_800).containsOnly(Status.OK);
  }

  /**
   * A node lost its mailboxes; three devices behind one address (10 mailboxes each, e.g. three 1:1
   * channels and a group) re-register all of them, one register per missing mailbox per 5 s poll
   * tick. Only the per-connection window paces them: all are back after the window turned over
   * once, the per-source budget never refuses one.
   */
  @Test
  void devicesBehindOneAddressRecoverAllMailboxesWithinTheirPerConnectionWindow() throws Exception {
    List<Client> devices = new ArrayList<>();
    for (int d = 0; d < 3; d++) {
      Client device = new Client();
      device.connection = connect("100.64.0.1");
      for (int m = 0; m < 10; m++) {
        device.mailboxes.add(newOhId());
      }
      devices.add(device);
    }

    Set<OhId> registered = new HashSet<>();
    long elapsedMs = 0;
    while (registered.size() < 30 && elapsedMs <= 120_000) {
      for (Client device : devices) {
        for (OhId oh : device.mailboxes) {
          if (!registered.contains(oh) && register(device.connection, device, oh) == Status.OK) {
            registered.add(oh);
          }
        }
      }
      if (registered.size() < 30) {
        advanceMillis(5_000);
        elapsedMs += 5_000;
      }
    }

    assertThat(registered).hasSize(30);
    // 5 per connection at once, the next 5 when the 60 s window has turned over.
    assertThat(elapsedMs).isLessThanOrEqualTo(MailboxLimits.REGISTER_WINDOW_MS + 5_000);
  }

  // --- source address and log throttle ---

  @Test
  void sourceAddressIsTheRemoteAddressOfTheConnection() throws Exception {
    try (ServerSocketChannel server = ServerSocketChannel.open()) {
      server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
      try (SocketChannel client = SocketChannel.open(server.getLocalAddress());
          SocketChannel accepted = server.accept()) {
        Peer peer = new Peer("ignored-host-string", 1);
        peer.setSocketChannel(accepted);
        assertThat(OutboundService.sourceAddressOf(peer))
            .isEqualTo(((InetSocketAddress) client.getLocalAddress()).getAddress());
      }
    }
  }

  @Test
  void connectionWithoutAnAddressIsCountedAgainstOneSharedSource() {
    Peer peer = new Peer("127.0.0.1", 1);
    assertThat(OutboundService.sourceAddressOf(peer)).isEqualTo(OutboundService.UNKNOWN_SOURCE);
    assertThat(OutboundService.UNKNOWN_SOURCE.getAddress()).containsExactly(0, 0, 0, 0);
  }

  @Test
  void limitHitsAreLoggedAtMostOncePerInterval() {
    OutboundService.LimitHitLog log = new OutboundService.LimitHitLog("test", nanos::get);
    InetAddress source = literal("10.0.0.1");
    assertThat(log.record(source)).isTrue();
    advanceMillis(1_000);
    assertThat(log.record(source)).isFalse();
    assertThat(log.record(source)).isFalse();
    advanceMillis(MailboxLimits.LIMIT_HIT_LOG_INTERVAL_MS);
    assertThat(log.record(source)).isTrue();
    assertThat(log.record(source)).isFalse();
  }

  // --- helpers ---

  private void connectAndSubscribeAll(Client client, List<Status> answers) throws Exception {
    for (OhId oh : client.mailboxes) {
      answers.add(register(client.connection, client, oh));
      service.handleSubscribe(client.connection, client.subscribe(oh));
      answers.add(readSubscribe(client.connection).getStatus());
    }
  }

  private void exhaustRegisterBudget(String ip, Client client) throws Exception {
    int perConnection = MailboxLimits.REGISTER_LIMIT_PER_WINDOW;
    for (int c = 0; c < MailboxLimits.REGISTER_PER_SOURCE_BURST / perConnection; c++) {
      Peer connection = connect(ip);
      for (int i = 0; i < perConnection; i++) {
        assertThat(register(connection, client, newOhId())).isEqualTo(Status.OK);
      }
    }
  }

  private void fillHandlesUpTo(int total) {
    OutboundHandleStore handles = store.handles();
    long counter = 0;
    while (handles.count() < total) {
      byte[] id = new byte[OhId.GARLIC_BYTES];
      ByteBuffer.wrap(id).putLong(0x7EDA_0000_0000_0000L + counter++);
      handles.put(OhId.fromBytes(id), record(60_000));
    }
  }

  private Status register(Peer peer, Client client, OhId oh) throws Exception {
    return registerResponse(peer, client, oh).getStatus();
  }

  private RegisterOhResponse registerResponse(Peer peer, Client client, OhId oh) throws Exception {
    return registerResponse(peer, client, oh, 60_000);
  }

  private RegisterOhResponse registerResponse(Peer peer, Client client, OhId oh, long ttlMs)
      throws Exception {
    service.handleRegister(peer, client.register(oh, ttlMs));
    return readRegister(peer);
  }

  private Status revoke(Peer peer, Client client, OhId oh) throws Exception {
    service.handleRevoke(peer, client.revoke(oh));
    return RevokeOhResponse.parseFrom(readFrame(peer, Command.OUTBOUND_REVOKE_OH_RES)).getStatus();
  }

  private Peer connect(String ip) {
    Peer peer = new Peer(ip, nextPort++);
    PeerTestSupport.initWriteBuffer(peer, 64 * 1024);
    PeerTestSupport.writeBuffer(peer).clear();
    peer.setConnected(true);
    return peer;
  }

  private void advanceMillis(long millis) {
    nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
  }

  private static HandleRecord record(long ttlMs) {
    long now = System.currentTimeMillis();
    return new HandleRecord(new byte[32], now, now + ttlMs);
  }

  private static OhId newOhId() {
    byte[] id = new byte[OhId.GARLIC_BYTES];
    RANDOM.nextBytes(id);
    return OhId.fromBytes(id);
  }

  private static InetAddress literal(String ip) {
    try {
      return InetAddress.getByName(ip); // numeric literals only in this test: no lookup
    } catch (UnknownHostException e) {
      throw new IllegalArgumentException(ip, e);
    }
  }

  private static RegisterOhRequest withBadSignature(RegisterOhRequest req) {
    return req.toBuilder().setSignature(ByteString.copyFrom(new byte[64])).build();
  }

  private static FetchRequest withBadSignature(FetchRequest req) {
    return req.toBuilder().setSignature(ByteString.copyFrom(new byte[64])).build();
  }

  private static RegisterOhResponse readRegister(Peer peer) throws Exception {
    return RegisterOhResponse.parseFrom(readFrame(peer, Command.OUTBOUND_REGISTER_OH_RES));
  }

  private static FetchResponse readFetch(Peer peer) throws Exception {
    return FetchResponse.parseFrom(readFrame(peer, Command.OUTBOUND_FETCH_RES));
  }

  private static AckFetchResponse readAck(Peer peer) throws Exception {
    return AckFetchResponse.parseFrom(readFrame(peer, Command.OUTBOUND_ACK_FETCH_RES));
  }

  private static SubscribeResponse readSubscribe(Peer peer) throws Exception {
    return SubscribeResponse.parseFrom(readFrame(peer, Command.OUTBOUND_SUBSCRIBE_RES));
  }

  /** The payload of the next response frame, skipping connection-notify frames. */
  private static byte[] readFrame(Peer peer, byte expectedCommand) {
    ByteBuffer buffer = PeerTestSupport.writeBuffer(peer);
    buffer.flip();
    try {
      while (true) {
        byte command = buffer.get();
        byte[] payload = new byte[buffer.getInt()];
        buffer.get(payload);
        if (command != Command.OUTBOUND_NOTIFY) { // a subscribed mailbox got a deposit
          assertThat(command).isEqualTo(expectedCommand);
          return payload;
        }
      }
    } finally {
      buffer.compact();
    }
  }

  /** One light client: its signing key, its mailboxes and its current connection. */
  private static final class Client {
    final NodeId key = NodeId.generateWithSimpleKey();
    final List<OhId> mailboxes = new ArrayList<>();
    Peer connection;

    RegisterOhRequest register(OhId oh) {
      return register(oh, 60_000);
    }

    RegisterOhRequest register(OhId oh, long ttlMs) {
      long now = System.currentTimeMillis();
      long expires = now + ttlMs;
      byte[] nonce = nonce();
      ByteBuffer buf = signingBuffer(Command.OUTBOUND_REGISTER_OH_REQ, oh, 8 + 8 + nonce.length);
      buf.putLong(expires).putLong(now).put(nonce);
      return RegisterOhRequest.newBuilder()
          .setOhId(oh.toByteString())
          .setOhAuthPublicKey(ByteString.copyFrom(key.getVerifyKeyBytes()))
          .setRequestedExpiresAt(expires)
          .setTimestampMs(now)
          .setNonce(ByteString.copyFrom(nonce))
          .setSignature(ByteString.copyFrom(key.sign(buf.array())))
          .build();
    }

    FetchRequest fetch(OhId oh) {
      long now = System.currentTimeMillis();
      byte[] nonce = nonce();
      int limit = 50;
      long cursor = 0;
      ByteBuffer buf = signingBuffer(Command.OUTBOUND_FETCH_REQ, oh, 8 + nonce.length + 4 + 8);
      buf.putLong(now).put(nonce).putInt(limit).putLong(cursor);
      return FetchRequest.newBuilder()
          .setOhId(oh.toByteString())
          .setLimit(limit)
          .setCursor(cursor)
          .setTimestampMs(now)
          .setNonce(ByteString.copyFrom(nonce))
          .setSignature(ByteString.copyFrom(key.sign(buf.array())))
          .build();
    }

    AckFetchRequest ack(OhId oh, long ackedSeqId) {
      long now = System.currentTimeMillis();
      byte[] nonce = nonce();
      ByteBuffer buf = signingBuffer(Command.OUTBOUND_ACK_FETCH_REQ, oh, 8 + 8 + nonce.length);
      buf.putLong(ackedSeqId).putLong(now).put(nonce);
      return AckFetchRequest.newBuilder()
          .setOhId(oh.toByteString())
          .setAckedSequenceId(ackedSeqId)
          .setTimestampMs(now)
          .setNonce(ByteString.copyFrom(nonce))
          .setSignature(ByteString.copyFrom(key.sign(buf.array())))
          .build();
    }

    SubscribeRequest subscribe(OhId oh) {
      long now = System.currentTimeMillis();
      byte[] nonce = nonce();
      ByteBuffer buf = signingBuffer(Command.OUTBOUND_SUBSCRIBE_REQ, oh, 8 + nonce.length);
      buf.putLong(now).put(nonce);
      return SubscribeRequest.newBuilder()
          .setOhId(oh.toByteString())
          .setTimestampMs(now)
          .setNonce(ByteString.copyFrom(nonce))
          .setSignature(ByteString.copyFrom(key.sign(buf.array())))
          .build();
    }

    RevokeOhRequest revoke(OhId oh) {
      long now = System.currentTimeMillis();
      byte[] nonce = nonce();
      ByteBuffer buf = signingBuffer(Command.OUTBOUND_REVOKE_OH_REQ, oh, 8 + nonce.length);
      buf.putLong(now).put(nonce);
      return RevokeOhRequest.newBuilder()
          .setOhId(oh.toByteString())
          .setTimestampMs(now)
          .setNonce(ByteString.copyFrom(nonce))
          .setSignature(ByteString.copyFrom(key.sign(buf.array())))
          .build();
    }

    private static ByteBuffer signingBuffer(byte command, OhId oh, int rest) {
      ByteBuffer buf = ByteBuffer.allocate(2 + oh.length() + rest);
      buf.put(OutboundAuth.SIGNING_VERSION_ED25519);
      buf.put(command);
      oh.writeTo(buf);
      return buf;
    }

    private static byte[] nonce() {
      byte[] n = new byte[16];
      RANDOM.nextBytes(n);
      return n;
    }
  }
}
