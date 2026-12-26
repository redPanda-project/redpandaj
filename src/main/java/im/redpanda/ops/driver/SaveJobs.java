package im.redpanda.ops.driver;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.Job;
import im.redpanda.transport.Saver;

public class SaveJobs extends Job {

  public SaveJobs(ServerContext serverContext) {
    super(serverContext, 1000L * 60L * 15L, true);
  }

  @Override
  public void init() {
    // no need for job setup
  }

  @Override
  public void work() {
    serverContext.getLocalSettings().save(serverContext.getPort());
    serverContext.getNodeStore().saveToDisk();
    // after saveToDisk(): its recovery may have installed a successor, which shares the graph
    serverContext.getNodeStore().saveGraph();
    Saver.savePeers(serverContext.getPeerList());
    // a crypto policy whose write failed
    if (serverContext.getNodePolicy() != null) {
      serverContext.getNodePolicy().retryPending();
    }
  }
}
