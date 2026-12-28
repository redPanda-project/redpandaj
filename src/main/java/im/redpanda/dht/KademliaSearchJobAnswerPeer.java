package im.redpanda.dht;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.transport.Peer;
import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class KademliaSearchJobAnswerPeer extends KademliaSearchJob {

  private static final Logger logger = LogManager.getLogger();

  private final Peer answerTo;
  private final int ackID;

  public KademliaSearchJobAnswerPeer(
      ServerContext serverContext, KademliaId id, Peer answerTo, int ackID) {
    this(serverContext, id, null, answerTo, ackID);
  }

  /** On protocol 24 the search is for the record of one signer. */
  public KademliaSearchJobAnswerPeer(
      ServerContext serverContext, KademliaId id, byte[] signerId, Peer answerTo, int ackID) {
    super(serverContext, id, signerId);
    this.answerTo = answerTo;
    this.ackID = ackID;
  }

  @Override
  protected ArrayList<KadContent> success() {

    ArrayList<KadContent> kadContents = super.success();
    // on protocol 24 there is one record, the newest of the searched signer
    List<? extends StoredRecord> records =
        serverContext.isProtocol24()
            ? found().stream().toList()
            : kadContents == null ? List.of() : kadContents;

    if (records.isEmpty()) {
      logger.debug("kademlia answer job failed, did not find an entry in time");
      fail();
      return null;
    }

    if (!answerTo.isConnected()) {
      return kadContents;
    }

    /** write the least 3 newst entries... */
    for (int i = 0; i < Math.min(3, records.size()); i++) {

      var answerMsg = KademliaGetAnswer.newBuilder().setAckId(ackID);
      records.get(i).writeTo(answerMsg);

      // TD110: the peer can disconnect between the isConnected() check above and here, or its
      // write buffer can be full, and a dropped answer used to leave the requester waiting for its
      // whole job timeout with no trace on our side. Stop after the first drop: the remaining
      // frames would go to the same peer.
      byte[] answer = answerMsg.build().toByteArray();
      if (!answerTo.fitsFrame(Command.KADEMLIA_GET_ANSWER, answer.length)) {
        // debug: whoever asks decides how often this is reached
        logger.debug(
            "KADEMLIA_GET_ANSWER of {} bytes is above the frame limit, not sent to {}",
            answer.length,
            answerTo);
        continue;
      }
      if (!answerTo.enqueueFrame(Command.KADEMLIA_GET_ANSWER, answer)) {
        logger.debug(
            "could not queue KADEMLIA_GET_ANSWER for {}: peer disconnected or its write buffer"
                + " is full, dropping the remaining {} answer(s)",
            answerTo,
            Math.min(3, records.size()) - i - 1);
        break;
      }
    }

    return kadContents;
  }
}
