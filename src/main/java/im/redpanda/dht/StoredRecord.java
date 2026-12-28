package im.redpanda.dht;

import im.redpanda.identity.KademliaId;
import im.redpanda.proto.KademliaGetAnswer;
import im.redpanda.proto.KademliaStore;
import java.nio.ByteBuffer;

/** What the store and the DHT jobs need of a record: {@link KadContent} or {@link DhtRecordV24}. */
public interface StoredRecord {

  /** A record is stored and searched by this: on protocol 23 the signer is {@code null}. */
  record Key(KademliaId location, ByteBuffer signerId) {
    static Key of(KademliaId location, byte[] signerId) {
      return new Key(location, signerId == null ? null : ByteBuffer.wrap(signerId.clone()));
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

  long getTimestamp();

  byte[] getContent();

  void writeTo(KademliaStore.Builder store);

  void writeTo(KademliaGetAnswer.Builder answer);
}
