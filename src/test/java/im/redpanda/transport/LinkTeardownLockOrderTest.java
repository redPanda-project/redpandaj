package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.transport.LinkTestNodes.Node;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * The teardown of a protocol-24 link stays inside the lock order of {@link PeerList}. It runs on
 * the selector thread, among others, and under the {@code writeBufferLock} of a dialled peer; the
 * address book takes that lock under its own monitor, and the dial backs call into the address
 * book. So a teardown that reaches one of the two can stop the node. Here both monitors are held by
 * another thread, and the teardown has to finish all the same.
 */
class LinkTeardownLockOrderTest {

  /** Without a deadlock the teardown is done at once. */
  private static final Duration TIMEOUT = Duration.ofSeconds(5);

  private final LinkTestNodes nodes = new LinkTestNodes();

  @AfterEach
  void tearDown() {
    nodes.close();
  }

  @Test
  void disconnectingADialledPeerNeedsNoLockOutsideItsWriteBufferLock() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    Peer address = a.dial(b);
    LinkV24 link = a.awaitDialed(address);
    awaitPeerOfTheNode(a, b);

    assertFinishesWhileTheAddressesAreLocked(a, () -> address.disconnect("test"));

    assertThat(link.state()).isEqualTo(LinkV24.State.CLOSED);
    assertThat(a.links.servicePeers().node(b.speaker.fingerprint())).isEmpty();
  }

  /** What the selector thread does when the other side is gone. */
  @Test
  void closingAnAcceptedLinkNeedsNoLockOutsideTheWriteBufferLock() throws Exception {
    Node a = nodes.node();
    Node b = nodes.node();
    a.awaitDialed(a.dial(b));
    awaitPeerOfTheNode(b, a);
    LinkV24 link = b.awaitLink();

    assertFinishesWhileTheAddressesAreLocked(b, () -> link.close("test"));

    assertThat(b.links.servicePeers().node(a.speaker.fingerprint())).isEmpty();
  }

  private static void awaitPeerOfTheNode(Node node, Node other) {
    await(() -> node.links.servicePeers().node(other.speaker.fingerprint()).isPresent());
  }

  private static void assertFinishesWhileTheAddressesAreLocked(Node node, Runnable teardown)
      throws InterruptedException {
    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread thread = new Thread(teardown, "teardown-under-test");
    thread.setDaemon(true);
    thread.setUncaughtExceptionHandler((ignored, thrown) -> failure.set(thrown));
    boolean finished;
    // in the documented order
    synchronized (node.links.peerLists().dialBack) {
      synchronized (node.links.addresses()) {
        thread.start();
        finished = thread.join(TIMEOUT);
      }
    }
    // released, so that a thread that waited for one of them ends before the nodes are closed
    thread.join(TIMEOUT.toMillis());
    assertThat(failure).hasValue(null);
    assertThat(finished)
        .as(
            "the teardown of a link waits for the address book or the dial backs; do not call them"
                + " from there, see the lock order in PeerList")
        .isTrue();
  }
}
