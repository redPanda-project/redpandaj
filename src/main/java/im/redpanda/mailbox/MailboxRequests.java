package im.redpanda.mailbox;

import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import im.redpanda.outbound.v1.AckFetchRequest;
import im.redpanda.outbound.v1.FetchRequest;
import im.redpanda.outbound.v1.RegisterOhRequest;
import im.redpanda.outbound.v1.RevokeOhRequest;
import im.redpanda.outbound.v1.Status;
import im.redpanda.outbound.v1.SubscribeRequest;
import java.util.function.BooleanSupplier;

/**
 * What differs between the protocols in the five signed mailbox requests: which fields are read and
 * what is signed. Limits, time window, replay cache and everything after the check are shared, see
 * {@link OutboundService}. A handle passed in was registered on the protocol of the implementation.
 */
interface MailboxRequests {

  /**
   * @param refusal the answer of a request that is refused before its signature is looked at, or
   *     {@code null}
   * @param signed whether the signature is valid; only with no refusal
   */
  record Check(Status refusal, BooleanSupplier signed) {
    static Check refused(Status status) {
      return new Check(status, null);
    }

    static Check signature(BooleanSupplier signed) {
      return new Check(null, signed);
    }
  }

  /**
   * @param record what to store if the check passes; only with no refusal
   */
  record Registration(Check check, HandleRecord record) {
    static Registration refused(Status status) {
      return new Registration(Check.refused(status), null);
    }
  }

  Registration register(OhId ohId, RegisterOhRequest req, long createdAtMs, long expiresAtMs);

  Check fetch(OhId ohId, HandleRecord handle, FetchRequest req);

  Check ack(OhId ohId, HandleRecord handle, AckFetchRequest req);

  Check revoke(OhId ohId, HandleRecord handle, RevokeOhRequest req);

  Check subscribe(OhId ohId, HandleRecord handle, SubscribeRequest req);

  /**
   * Whether fetch and subscribe answer NOT_FOUND for the handle so that its owner registers it
   * again, because the stored record lacks what the node needs to announce it.
   */
  default boolean lacksOwnerSignature(OhId ohId, HandleRecord handle) {
    return false;
  }
}
