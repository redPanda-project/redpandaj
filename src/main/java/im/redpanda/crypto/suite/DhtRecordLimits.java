package im.redpanda.crypto.suite;

/**
 * The registry values of the DHT records of protocol 24 (SPEC-crypto-agility §3.3): the content of
 * a record is exactly that long.
 *
 * @param channelRecordBytes content of a channel record
 * @param mailboxRecordBytes content of a mailbox announce record
 */
public record DhtRecordLimits(int channelRecordBytes, int mailboxRecordBytes) {

  /** The values this build ships; the registry files are rendered from them. */
  public static final DhtRecordLimits STANDARD = new DhtRecordLimits(1024, 256);

  public DhtRecordLimits {
    if (channelRecordBytes <= 0 || mailboxRecordBytes <= 0) {
      throw new IllegalArgumentException("DHT record sizes must be positive");
    }
  }
}
