package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** The periodic schedule of a job never outlives the job. */
class JobScheduleTest {

  private static final long HOUR_MS = 60L * 60L * 1000L;

  private final ServerContext serverContext = new ServerContext();

  private Job job() {
    return new Job(serverContext, HOUR_MS) {
      @Override
      public void init() {}

      @Override
      public void work() {}
    };
  }

  @Test
  void aNewDelayReplacesTheSchedule() {
    Job job = job();
    job.start();
    ScheduledFuture<?> first = job.schedule();

    job.setReRunDelay(2 * HOUR_MS);

    assertThat(first.isCancelled()).isTrue();
    assertThat(job.schedule().isCancelled()).isFalse();
    assertThat(job.schedule().getDelay(TimeUnit.MILLISECONDS)).isGreaterThan(HOUR_MS);
    job.done();
    assertThat(job.schedule().isCancelled()).isTrue();
  }

  @Test
  void aNewDelayAfterDoneSchedulesNothing() {
    Job job = job();
    job.start();
    job.done();
    ScheduledFuture<?> cancelled = job.schedule();

    job.setReRunDelay(2 * HOUR_MS);

    assertThat((Object) job.schedule()).isSameAs(cancelled);
    assertThat(cancelled.isCancelled()).isTrue();
  }

  @Test
  void aNewDelayBeforeStartIsTheOneStartUses() {
    Job job = job();

    job.setReRunDelay(2 * HOUR_MS);
    assertThat((Object) job.schedule()).isNull();
    job.start();

    assertThat(job.schedule().getDelay(TimeUnit.MILLISECONDS)).isGreaterThan(HOUR_MS);
    job.done();
  }

  @Test
  void aJobThatIsDoneBeforeItIsScheduledGetsNoSchedule() {
    Job job = job();
    job.done();

    job.start();

    assertThat((Object) job.schedule()).isNull();
    assertThat(serverContext.getJobRegistry().get(job.getJobId())).isNull();
  }
}
