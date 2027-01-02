package im.redpanda.routing;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import im.redpanda.ops.Job;
import java.util.concurrent.ThreadLocalRandom;

public class PeerPerformanceTestSchedulerJob extends Job {

  public PeerPerformanceTestSchedulerJob(ServerContext serverContext) {
    super(serverContext, 200L * 1L * 1L, true);
  }

  @Override
  public void init() {}

  @Override
  public void work() {

    if (Server.isShuttingDown()) {
      done();
      return;
    }

    new PeerPerformanceTestGarlicMessageJob(serverContext).start();

    if (PeerPerformanceTestGarlicMessageJob.getCountSuccess(serverContext)
            + PeerPerformanceTestGarlicMessageJob.getCountFailed(serverContext)
        < 5000) {
      setReRunDelay(100L);
    } else {
      setReRunDelay(2000L);
    }

    if (ThreadLocalRandom.current().nextDouble() < 0.01) {
      PeerPerformanceTestGarlicMessageJob.decayRates(serverContext);
    }

    if (ThreadLocalRandom.current().nextDouble() < 0.01) {
      // lets randomly wait such that multiple edges are ready at once for more hops
      setReRunDelay(2000L);
    }
  }
}
