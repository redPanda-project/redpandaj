package im.redpanda.dht;

import im.redpanda.crypto.suite.DhtRecordLimits;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.util.concurrent.ThreadLocalRandom;

/** DHT records of protocol 24 for tests. */
public final class TestRecords {

  public static final SuiteRegistry SUITES = Protocol24Suites.registry();

  private TestRecords() {}

  public static byte[] secret() {
    byte[] secret = new byte[32];
    ThreadLocalRandom.current().nextBytes(secret);
    return secret;
  }

  /** A channel record of a secret of its own, of now. */
  public static DhtRecordV24 channelRecord() {
    return DhtRecordV24.create(
        SUITES,
        DhtRecordV24.KIND_CHANNEL,
        secret(),
        new byte[DhtRecordLimits.STANDARD.channelRecordBytes()],
        System.currentTimeMillis());
  }

  /** A mailbox record of a secret of its own, of now. */
  public static DhtRecordV24 mailboxRecord() {
    return DhtRecordV24.create(
        SUITES,
        DhtRecordV24.KIND_MAILBOX,
        secret(),
        new byte[DhtRecordLimits.STANDARD.mailboxRecordBytes()],
        System.currentTimeMillis());
  }
}
