package im.redpanda.ops;

import im.redpanda.core.Server;
import im.redpanda.core.ServerContext;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.util.function.Consumer;

/** Ends the process such that the start script starts it again. */
public class ProcessRestart {

  private static final long HALT_AFTER_MILLIS = 30_000;

  /** Freed first, so that the marker can be written with a full heap; one for all instances. */
  private static volatile byte[] reserve = new byte[1024 * 1024];

  private final File marker;
  private final Consumer<ServerContext> save;
  private final Runnable exit;
  private final Runnable halt;
  private final long haltAfterMillis;

  public ProcessRestart() {
    this(
        new File(".restart"),
        Server::shutdown,
        () -> System.exit(0),
        () -> Runtime.getRuntime().halt(0),
        HALT_AFTER_MILLIS);
  }

  /** With replaceable effects, for tests. */
  public ProcessRestart(
      File marker,
      Consumer<ServerContext> save,
      Runnable exit,
      Runnable halt,
      long haltAfterMillis) {
    this.marker = marker;
    this.save = save;
    this.exit = exit;
    this.halt = halt;
    this.haltAfterMillis = haltAfterMillis;
  }

  /** Writes the restart marker, saves the state and ends the process. */
  public void restart(ServerContext serverContext) {
    // The state is saved if possible, but the process must end: after an out-of-memory error
    // saving or the exit itself can hang or fail, so a thread started first halts after a bounded
    // wait, and without such a thread the process halts at once.
    reserve = null;
    boolean guarded = false;
    boolean marked = false;
    try {
      startHaltGuard();
      guarded = true;
      writeMarker();
      marked = true;
      save.accept(serverContext);
    } finally {
      try {
        if (!marked) {
          writeMarker();
        }
      } finally {
        (guarded ? exit : halt).run();
      }
    }
  }

  /** Package-private so that a test can have it fail. */
  void startHaltGuard() {
    Thread.ofPlatform()
        .name("restart-halt-guard")
        .daemon()
        .start(
            () -> {
              try {
                Thread.sleep(haltAfterMillis);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                halt.run();
              }
            });
  }

  private void writeMarker() {
    if (marker.exists()) {
      return;
    }
    try {
      new FileOutputStream(marker).close();
    } catch (IOException e) {
      e.printStackTrace();
      System.out.println("could not create .restart file, the restart will fail... exiting...");
    }
  }
}
