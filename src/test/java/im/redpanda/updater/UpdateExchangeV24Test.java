package im.redpanda.updater;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.ServerContext;
import im.redpanda.core.UpdateStartup;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.transport.Peer;
import java.io.File;
import java.nio.ByteBuffer;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** What the receiving side keeps of connections and nodes. */
class UpdateExchangeV24Test {

  @TempDir File directory;

  private final Executor pool = UpdateTransfer.updateTaskPool;
  private UpdateV24Fixture fixture;
  private UpdateExchangeV24 exchange;
  private byte[] offer;

  /** A connection that counts the requests it gets. */
  private static final class Line extends Peer {
    private final Fingerprint node;
    boolean connected = true;
    int requests;

    Line(int number) {
      super("127.0.0.1", number);
      node = new Fingerprint(ByteBuffer.allocate(Fingerprint.LENGTH).putInt(number).array());
    }

    @Override
    public Fingerprint fingerprintOfNodeV24() {
      return node;
    }

    @Override
    public boolean isConnected() {
      return connected;
    }

    @Override
    public boolean enqueueFrame(byte command, byte[] body) {
      if (command == Command.UPDATE_V2_REQUEST) {
        requests++;
      }
      return true;
    }

    @Override
    public void disconnect(String reason) {
      connected = false;
    }
  }

  @BeforeEach
  void setUp() {
    fixture = new UpdateV24Fixture(directory);
    UpdateTransfer.updateTaskPool = UpdateTransfer.SAME_THREAD_TASK_POOL;
    ServerContext context = ServerContext.buildDefaultServerContext();
    UpdateStartup.start(context, UpdateV24Fixture.root());
    exchange = new UpdateExchangeV24(context, new AtomicLong()::get);
    offer =
        UpdateV24Fixture.offer(
            Artifact.NODE_JAR,
            UpdateV24Fixture.record(Artifact.NODE_JAR, UpdateV24Fixture.TS, new byte[10]));
  }

  @AfterEach
  void tearDown() {
    UpdateTransfer.updateTaskPool = pool;
    fixture.close();
  }

  private Line offering(int number) {
    Line line = new Line(number);
    exchange.attached(line);
    exchange.offered(line, offer);
    return line;
  }

  /** A node that breaks a rule, so that something is remembered of it. */
  private void breakRule(int number) {
    Line line = new Line(number);
    exchange.attached(line);
    exchange.offered(line, new byte[1]);
    assertThat(line.connected).isFalse();
    exchange.closed(line);
  }

  @Test
  void onlySoManyNodesAreRemembered() {
    breakRule(1);
    for (int number = 2; number <= UpdateExchangeV24.REMEMBERED_NODES; number++) {
      breakRule(number);
    }
    Line blocked = offering(1);
    assertThat(blocked.requests).isZero();
    exchange.closed(blocked);

    // the one not seen longest is the second now
    breakRule(UpdateExchangeV24.REMEMBERED_NODES + 1);

    assertThat(offering(2).requests).isEqualTo(1);
  }

  @Test
  void nothingIsKeptOfAConnectionThatIsGone() {
    Line gone = new Line(1);
    gone.connected = false;

    exchange.attached(gone);
    exchange.offered(gone, offer);

    assertThat(gone.requests).isZero();
  }
}
