package im.redpanda.ops;

import im.redpanda.core.ServerContext;
import im.redpanda.identity.crypt.SecureRandoms;

public class ServerRestartJob extends Job {

  private static final long STARTED_AT = System.currentTimeMillis();
  private long restartTime;

  public ServerRestartJob(ServerContext serverContext) {
    super(serverContext, 1000L * 60L * 60L, true);
    restartTime = 1000L * 60L * 60L * 12L * 1L + SecureRandoms.nextInt(60 * 60 * 8) * 1000L;
  }

  @Override
  public void init() {
    // not needed
  }

  @Override
  public void work() {

    if (System.currentTimeMillis() - STARTED_AT < restartTime) {
      return;
    }

    if (!Settings.isLoadUpdates()) {
      return;
    }

    System.out.println(
        "########################\n#    Server restart due to Job... #\n########################");

    // ends the process also if saving fails: a throw out of work() does not end a permanent job,
    // and a node with shuttingDown set does no I/O. The exit also gives the JVM hook its retry at
    // the save, since Server.shutdown() only marks itself done on success.
    new ProcessRestart().restart(serverContext);
  }
}
