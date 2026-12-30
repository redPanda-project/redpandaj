package im.redpanda.dht;

import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.proto.DhtRecord;
import im.redpanda.proto.JobAck;
import im.redpanda.proto.KademliaGet;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import im.redpanda.transport.Peer;
import java.util.function.Predicate;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * The DHT's inbound wire commands: 120 (KADEMLIA_STORE), 121 (KADEMLIA_GET), 122
 * (KADEMLIA_GET_ANSWER) and 130 (JOB_ACK, the insert-job correlation ack).
 *
 * <p>Split verbatim out of {@code core.InboundCommandProcessor} by T116 (DDD review 2026-08-31, §6
 * P2 step 2): the dispatcher parses the frame, the DHT owns what the frame means. Nothing here
 * changed behaviourally.
 *
 * <p>The {@code jobRegistry.get(id) instanceof …} correlation is the hand-rolled pending-
 * conversation registry the review's §"Fehlende Konzepte" flags; it moves as-is and is not this
 * task's business.
 */
public class KademliaCommandHandler {

  private static final Logger logger = LogManager.getLogger();

  private static final int SIGNER_ID_LENGTH = 32;

  private final ServerContext serverContext;

  public KademliaCommandHandler(ServerContext serverContext) {
    this.serverContext = serverContext;
  }

  public void handleJobAck(Peer peer, byte[] payload) throws InvalidProtocolBufferException {
    JobAck ackMsg = JobAck.parseFrom(payload);
    int jobId = ackMsg.getJobId();
    var runningJob = serverContext.getJobRegistry().get(jobId);
    if (runningJob instanceof KademliaInsertJob job) {
      job.ack(peer);
      // TD133: this was a System.out.println with peer.getNodeId().toString() on it. A light
      // client that never sent a public key has a null NodeId, so an ACK from one NPEd out of the
      // dispatcher — the log4j placeholder renders "null" instead.
      logger.debug("ACK for job {} from peer {} (node id {})", jobId, peer, peer.getNodeId());
    }
  }

  public void handleKademliaGet(Peer peer, byte[] payload) throws InvalidProtocolBufferException {
    KademliaGet getMsg = KademliaGet.parseFrom(payload);
    int jobId = getMsg.getJobId();
    var searchedId = new KademliaId(getMsg.getSearchedId().getKeyBytes().toByteArray());
    byte[] signerId = null;
    if (serverContext.isProtocol24()) {
      signerId = getMsg.getSignerId().toByteArray();
      if (signerId.length != SIGNER_ID_LENGTH) {
        logger.debug("KADEMLIA_GET without a signer id from {}, ignored", peer);
        return;
      }
    }
    var store = serverContext.getKadStoreManager();
    StoredRecord kadContent =
        signerId == null ? store.get(searchedId) : store.get(searchedId, signerId);
    if (kadContent != null) {
      var builder = KademliaGetAnswer.newBuilder().setAckId(jobId);
      kadContent.writeTo(builder);
      byte[] answer = builder.build().toByteArray();
      if (!peer.fitsFrame(Command.KADEMLIA_GET_ANSWER, answer.length)) {
        // debug: whoever asks decides how often this is reached
        logger.debug(
            "KADEMLIA_GET_ANSWER of {} bytes is above the frame limit, not sent to {}",
            answer.length,
            peer);
      } else if (!peer.enqueueFrame(Command.KADEMLIA_GET_ANSWER, answer)) {
        logger.debug(
            "could not queue KADEMLIA_GET_ANSWER for {}: peer disconnected or its write buffer is full",
            peer);
      }
    } else {
      new KademliaSearchJobAnswerPeer(serverContext, searchedId, signerId, peer, jobId).start();
    }
  }

  public void handleKademliaStore(Peer peer, byte[] payload) throws InvalidProtocolBufferException {
    KademliaStore storeMsg = KademliaStore.parseFrom(payload);
    int jobId = storeMsg.getJobId();
    if (serverContext.isProtocol24()) {
      storeRecord(peer, storeMsg.getRecord(), jobId);
      return;
    }
    if (storeMsg.getContent().size() > KadStoreManager.MAX_RECORD_CONTENT_BYTES) {
      logger.debug("not storing a record of {} bytes", storeMsg.getContent().size());
      return;
    }
    var kadContent =
        new KadContent(
            storeMsg.getTimestamp(),
            storeMsg.getPublicKey().toByteArray(),
            storeMsg.getContent().toByteArray(),
            storeMsg.getSignature().toByteArray());
    if (!kadContent.verify()) {
      logger.error("Kademlia content verification failed!");
      return;
    }
    serverContext.getKadStoreManager().put(kadContent);
    acknowledge(peer, jobId);
  }

  /**
   * Stores a record of protocol 24. It is acknowledged if its pair is held afterwards as new as the
   * record or newer; one that is held so already is not verified again.
   */
  private void storeRecord(Peer peer, DhtRecord message, int jobId) {
    var store = serverContext.getKadStoreManager();
    boolean[] held = {false};
    DhtRecordV24 record =
        readRecord(
            peer,
            message,
            candidate -> {
              if (!KadStoreManager.hasValidAge(candidate.getTimestamp())) {
                return false;
              }
              held[0] = store.holds(candidate);
              return !held[0];
            });
    if (record != null) {
      store.put(record);
      held[0] = store.holds(record);
    }
    if (held[0]) {
      acknowledge(peer, jobId);
    }
  }

  private void acknowledge(Peer peer, int jobId) {
    if (jobId != 0) {
      var ackMsg = JobAck.newBuilder().setJobId(jobId).build();
      if (!peer.enqueueFrame(Command.JOB_ACK, ackMsg.toByteArray())) {
        logger.debug(
            "could not queue JOB_ACK for {}: peer disconnected or its write buffer is full", peer);
      }
    }
  }

  public void handleKademliaGetAnswer(Peer peer, byte[] payload)
      throws InvalidProtocolBufferException {
    KademliaGetAnswer answerMsg = KademliaGetAnswer.parseFrom(payload);
    if (serverContext.isProtocol24()) {
      // nothing is verified for an answer no search waits for
      if (serverContext.getJobRegistry().get(answerMsg.getAckId())
          instanceof KademliaSearchJob job) {
        DhtRecordV24 found = readRecord(peer, answerMsg.getRecord(), job::searches);
        if (found != null) {
          job.answeredWith(found, peer);
        }
      }
      return;
    }
    if (answerMsg.getContent().size() > KadStoreManager.MAX_RECORD_CONTENT_BYTES) {
      logger.debug("ignoring an answer with a record of {} bytes", answerMsg.getContent().size());
      return;
    }
    var kadContent =
        new KadContent(
            answerMsg.getTimestamp(),
            answerMsg.getPublicKey().toByteArray(),
            answerMsg.getContent().toByteArray(),
            answerMsg.getSignature().toByteArray());
    if (kadContent.verify()) {
      var byId = serverContext.getJobRegistry().get(answerMsg.getAckId());
      if (byId instanceof KademliaSearchJob job) {
        job.ack(kadContent, peer);
      }
    } else {
      logger.error("Kademlia content verification failed!");
    }
  }

  /**
   * The record of protocol 24 of a message, {@code null} if it is not a valid one or not wanted,
   * see {@link DhtRecordV24#read(im.redpanda.crypto.suite.SuiteRegistry, DhtRecord, Predicate)}.
   */
  private DhtRecordV24 readRecord(Peer peer, DhtRecord record, Predicate<DhtRecordV24> wanted) {
    var registry = serverContext.getSuiteRegistry();
    DhtRecordV24 read =
        registry == null ? null : DhtRecordV24.read(registry, record, wanted).orElse(null);
    if (read == null) {
      // debug: whoever sends decides how often this is reached
      logger.debug("DHT record from {} not taken", peer);
    }
    return read;
  }
}
