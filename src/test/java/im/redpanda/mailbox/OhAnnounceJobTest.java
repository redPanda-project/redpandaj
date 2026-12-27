package im.redpanda.mailbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.mailbox.OhAnnounceJob.SingleAnnounceJob;
import java.security.SecureRandom;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * First-delivery-latency: a freshly registered OH must announce promptly (small jitter) so the
 * first deposits are not lost, while the periodic re-announce keeps the full anti-profiling
 * stagger. Verifies the two announce paths are scheduled with the correct stagger bound.
 */
class OhAnnounceJobTest {

  private static final SecureRandom RANDOM = new SecureRandom();

  private ServerContext serverContext;
  private OhId ohId;

  @BeforeEach
  void setUp() {
    serverContext = ServerContext.buildDefaultServerContext();
    byte[] ohIdBytes = new byte[KademliaId.ID_LENGTH_BYTES];
    RANDOM.nextBytes(ohIdBytes);
    ohId = OhId.fromBytes(ohIdBytes);
  }

  @Test
  void newRegistrationStagger_isShortAndStrictlyBelowFullStagger() {
    assertThat(OhAnnounceJob.NEW_REGISTRATION_STAGGER_MS).isEqualTo(2_000L);
    assertThat(OhAnnounceJob.ANNOUNCE_STAGGER_MS).isEqualTo(30_000L);
    assertThat(OhAnnounceJob.NEW_REGISTRATION_STAGGER_MS)
        .as("a fresh registration must announce faster than the periodic re-announce")
        .isLessThan(OhAnnounceJob.ANNOUNCE_STAGGER_MS);
  }

  @Test
  void newRegistration_isScheduledWithinTheShortStagger() {
    // sample many times: a new registration is never scheduled beyond the short stagger bound
    for (int i = 0; i < 1_000; i++) {
      SingleAnnounceJob job =
          new SingleAnnounceJob(serverContext, ohId, OhAnnounceJob.NEW_REGISTRATION_STAGGER_MS);
      assertThat(job.getMaxStaggerMs()).isEqualTo(OhAnnounceJob.NEW_REGISTRATION_STAGGER_MS);
      assertThat(job.getDelayMs()).isBetween(0L, OhAnnounceJob.NEW_REGISTRATION_STAGGER_MS);
    }
  }

  @Test
  void periodicReAnnounce_keepsTheFullStagger() {
    // the periodic path is scheduled with the full anti-profiling stagger bound
    for (int i = 0; i < 1_000; i++) {
      SingleAnnounceJob job =
          new SingleAnnounceJob(serverContext, ohId, OhAnnounceJob.ANNOUNCE_STAGGER_MS);
      assertThat(job.getMaxStaggerMs()).isEqualTo(OhAnnounceJob.ANNOUNCE_STAGGER_MS);
      assertThat(job.getDelayMs()).isBetween(0L, OhAnnounceJob.ANNOUNCE_STAGGER_MS);
    }
  }

  @Test
  void withoutAnIdentityThePeriodicRunWaitsAndSchedulesNothing() {
    serverContext.setProtocol24(true);
    OutboundStore store = OutboundStore.inMemory();
    store
        .handles()
        .put(ohId, new OutboundHandleStore.HandleRecord(new byte[32], 0, Long.MAX_VALUE));
    serverContext.setOutboundStore(store);
    OhAnnounceJob job = new OhAnnounceJob(serverContext);
    job.start();
    try {
      job.work();

      assertThat(job.getReRunDelay()).isLessThan(OhAnnounceJob.BASE_PERIOD_MS / 10);
    } finally {
      job.done();
    }
  }

  @Test
  void withoutAnIdentityASingleAnnounceInsertsNothing() {
    serverContext.setProtocol24(true);
    SingleAnnounceJob job = new SingleAnnounceJob(serverContext, ohId, 0, 0);

    assertThatCode(job::work).doesNotThrowAnyException();
    assertThat(
            serverContext
                .getKadStoreManager()
                .get(OhDht.announceKademliaId(ohId, System.currentTimeMillis())))
        .isNull();
  }
}
