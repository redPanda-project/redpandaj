package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.dht.KademliaCommandHandler;
import im.redpanda.dht.StoredRecord;
import im.redpanda.dht.TestRecords;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.ops.JobScheduler;
import im.redpanda.outbound.v1.OhNodeRecord;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.testutil.MailboxOwner;
import im.redpanda.transport.Peer;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Lookups shortly after midnight UTC, when a host has not announced under today's key yet. */
class OhResolveAfterMidnightTest {

  private static final long DAY = Duration.ofDays(1).toMillis();
  private static final long MINUTE = Duration.ofMinutes(1).toMillis();

  /** The last midnight but one, so that every record of the tests lies in the past. */
  private static final long MIDNIGHT = (System.currentTimeMillis() / DAY - 1) * DAY;

  private final MailboxOwner owner = MailboxOwner.create();
  private final OhId ohId = owner.ohId();
  private final KademliaId oldHost = new KademliaId();
  private final KademliaId newHost = new KademliaId();

  /** A node with one other node, which holds {@code records} and notes what it is asked for. */
  private static final class Net {
    final ServerContext node = ServerContext.buildDefaultServerContext();
    final List<StoredRecord> records = new CopyOnWriteArrayList<>();
    final List<KademliaId> asked = new CopyOnWriteArrayList<>();

    /** In the order of the first request: one search may ask for its key more than once. */
    Set<KademliaId> askedKeys() {
      return new LinkedHashSet<>(asked);
    }

    /** Answers every search with every record, as a node of protocol 23 could. */
    boolean answersAnything = false;

    Net(boolean protocol24) {
      node.setProtocol24(protocol24);
      node.setSuiteRegistry(TestRecords.SUITES);
      Peer other =
          new Peer("127.0.0.1", 1, NodeId.generateWithSimpleKey()) {
            @Override
            public boolean isIntegrated() {
              return true;
            }

            @Override
            public Fingerprint fingerprintOfNodeV24() {
              return new Fingerprint(new byte[Fingerprint.LENGTH]);
            }

            @Override
            public boolean tryEnqueueFrame(byte command, byte[] payload, long time, TimeUnit unit) {
              if (command == Command.KADEMLIA_GET) {
                answer(this, payload);
              }
              return true;
            }
          };
      other.setConnected(true);
      node.getPeerList().add(other);
    }

    private void answer(Peer from, byte[] payload) {
      try {
        KademliaGet get = KademliaGet.parseFrom(payload);
        KademliaId searched = new KademliaId(get.getSearchedId().getKeyBytes().toByteArray());
        asked.add(searched);
        for (StoredRecord record : records) {
          if (answersAnything || record.getId().equals(searched)) {
            byte[] answer = answerOf(record, get.getJobId());
            // after the search has noted that it asked
            JobScheduler.runLater(() -> deliver(from, answer), 50);
          }
        }
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalStateException(e);
      }
    }

    private static byte[] answerOf(StoredRecord record, int jobId) {
      KademliaGetAnswer.Builder answer = KademliaGetAnswer.newBuilder().setAckId(jobId);
      record.writeTo(answer);
      return answer.build().toByteArray();
    }

    private void deliver(Peer from, byte[] answer) {
      try {
        new KademliaCommandHandler(node).handleKademliaGetAnswer(from, answer);
      } catch (InvalidProtocolBufferException e) {
        throw new IllegalStateException(e);
      }
    }

    /** The host resolved at {@code now}, {@code null} if the lookup fails. */
    KademliaId resolve(OhId ohId, long now) throws Exception {
      CompletableFuture<OhNodeRecord> result = new CompletableFuture<>();
      OhResolveJob.resolve(node, ohId, () -> now, result::complete, () -> result.complete(null));
      OhNodeRecord record = result.get(30, TimeUnit.SECONDS);
      return record == null ? null : new KademliaId(record.getNodeId().toByteArray());
    }

    KademliaId key(OhId ohId, long day) {
      return node.isProtocol24()
          ? OhDht.announceKey(TestRecords.SUITES, ohId, day).location()
          : OhDht.announceKademliaId(ohId, day);
    }
  }

  private StoredRecord announcement(Net net, KademliaId host, long at) {
    return net.node.isProtocol24()
        ? OhDht.buildAnnounceRecord(TestRecords.SUITES, ohId, host, at)
        : owner.announcement(host, at);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void yesterdaysRecordIsFoundShortlyAfterMidnight(boolean protocol24) throws Exception {
    Net net = new Net(protocol24);
    net.records.add(announcement(net, oldHost, MIDNIGHT - 10 * MINUTE));

    assertThat(net.resolve(ohId, MIDNIGHT + 5 * MINUTE)).isEqualTo(oldHost);
    assertThat(net.askedKeys())
        .containsExactly(net.key(ohId, MIDNIGHT), net.key(ohId, MIDNIGHT - MINUTE));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void yesterdaysRecordHeldHereServesWhenTodayGivesNothing(boolean protocol24) throws Exception {
    Net net = new Net(protocol24);
    assertThat(
            net.node.getKadStoreManager().put(announcement(net, oldHost, MIDNIGHT - 10 * MINUTE)))
        .isTrue();

    assertThat(net.resolve(ohId, MIDNIGHT + 5 * MINUTE)).isEqualTo(oldHost);
    assertThat(net.askedKeys()).containsExactly(net.key(ohId, MIDNIGHT));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void todaysRecordWinsOverYesterdaysHeldHere(boolean protocol24) throws Exception {
    Net net = new Net(protocol24);
    assertThat(
            net.node.getKadStoreManager().put(announcement(net, oldHost, MIDNIGHT - 10 * MINUTE)))
        .isTrue();
    net.records.add(announcement(net, newHost, MIDNIGHT + MINUTE));

    assertThat(net.resolve(ohId, MIDNIGHT + 5 * MINUTE)).isEqualTo(newHost);
    assertThat(net.askedKeys()).containsExactly(net.key(ohId, MIDNIGHT));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void afterTheFirstHourOnlyTodayIsSearched(boolean protocol24) throws Exception {
    Net net = new Net(protocol24);
    StoredRecord yesterdays = announcement(net, oldHost, MIDNIGHT - 10 * MINUTE);
    assertThat(net.node.getKadStoreManager().put(yesterdays)).isTrue();
    net.records.add(yesterdays);

    assertThat(net.resolve(ohId, MIDNIGHT + OhResolveJob.YESTERDAY_LOOKUP_MS)).isNull();
    assertThat(net.askedKeys()).containsExactly(net.key(ohId, MIDNIGHT));
  }

  /** Protocol 24 takes an answer of the searched pair only, so none is this old there. */
  @Test
  void aRecordTooOldIsRefused() throws Exception {
    Net net = new Net(false);
    net.answersAnything = true;
    net.records.add(
        announcement(net, oldHost, MIDNIGHT + 5 * MINUTE - OhDht.MAX_RECORD_AGE_MS - 1));

    assertThat(net.resolve(ohId, MIDNIGHT + 5 * MINUTE)).isNull();
  }
}
