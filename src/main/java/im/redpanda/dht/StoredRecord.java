package im.redpanda.dht;

import im.redpanda.identity.KademliaId;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import java.nio.ByteBuffer;

/** What the store and the DHT jobs need of a record: {@link KadContent} or {@link DhtRecordV24}. */
public interface StoredRecord {

  /** A record is stored and searched by this: on protocol 23 the signer is {@code null}. */
  record Key(KademliaId location, ByteBuffer signerId) {
    public static Key of(KademliaId location, byte[] signerId) {
      return new Key(location, signerId == null ? null : ByteBuffer.wrap(signerId.clone()));
    }

    /** A copy of the signer id, {@code null} on protocol 23. */
    public byte[] signer() {
      return signerId == null ? null : signerId.array().clone();
    }
  }

  /** The location. */
  KademliaId getId();

  /** The signer id of a record of protocol 24; {@code null} on protocol 23. */
  default byte[] signerId() {
    return null;
  }

  default Key key() {
    return Key.of(getId(), signerId());
  }

  /** The kind of a record of protocol 24; 0 on protocol 23. */
  default int kind() {
    return 0;
  }

  long getTimestamp();

  byte[] getContent();

  /** What the record counts in the size of the store. */
  default int storedSize() {
    return getContent().length;
  }

  void writeTo(KademliaStore.Builder store);

  void writeTo(KademliaGetAnswer.Builder answer);
}
