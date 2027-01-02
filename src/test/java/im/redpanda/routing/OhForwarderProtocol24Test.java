package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
import im.redpanda.mailbox.OhId;
import im.redpanda.transport.Peer;
import java.util.ArrayList;
import org.junit.jupiter.api.Test;

/** The Kademlia step, the only way through another node on protocol 24. */
class OhForwarderProtocol24Test {

  private final ServerContext serverContext = ServerContext.buildDefaultServerContext();

  OhForwarderProtocol24Test() {
    serverContext.setProtocol24(true);
  }

  @Test
  void withoutAnIdentityThereIsNoNextHop() {
    link(new KademliaId());

    assertThat(OhForwarder.selectNextPeer(serverContext, new KademliaId())).isNull();
  }

  @Test
  void theFullXorDistanceDecidesAndADepositNeedsNoProgress() {
    KademliaId own = loadIdentity();
    // this target and both of us differ first in the same bit: only the later bits tell
    KademliaId target = flip(flip(own, 0), 1);
    Peer neighbour = link(flip(own, 1));
    assertThat(OhForwarder.selectNextPeer(serverContext, target)).isSameAs(neighbour);

    // the neighbour is not closer to this one than we are
    KademliaId behind = flip(own, 2);
    assertThat(OhForwarder.selectNextPeer(serverContext, behind))
        .as("v2 packets go to closer nodes only")
        .isNull();
    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, behind, null))
        .isSameAs(neighbour);
  }

  @Test
  void aDepositDoesNotGoBackWhereItCameFrom() {
    KademliaId own = loadIdentity();
    KademliaId target = flip(own, 0);
    Peer nearest = link(flip(target, 100));

    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, target, nearest.getKademliaId()))
        .isNull();

    Peer second = link(flip(target, 50));
    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, target, nearest.getKademliaId()))
        .isSameAs(second);
    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, target, null)).isSameAs(nearest);
  }

  @Test
  void aDepositDoesNotGoBackToItsSenderThatIsAlsoItsTarget() {
    KademliaId own = loadIdentity();
    KademliaId target = flip(own, 0);
    link(target);

    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, target, target)).isNull();

    Peer other = link(flip(target, 50));
    assertThat(OhForwarder.selectNextPeerForDeposit(serverContext, target, target)).isSameAs(other);
  }

  @Test
  void whatANodeDoesNotTakeAndAHostThatIsNotFoundAreCounted() {
    KademliaId own = loadIdentity();
    KademliaId target = flip(own, 0);
    NodeId neighbour = new NodeId(target);
    Peer closed =
        new NodePeerV24(neighbour, new ArrayList<>()) {
          @Override
          public boolean enqueueFrame(byte command, byte[] payload) {
            return false;
          }
        };
    serverContext.getPeerList().add(closed);
    long deposits = RoutingDrops.FORWARD_NOT_QUEUED.count(serverContext);
    long onions = RoutingDrops.ONION_NOT_QUEUED.count(serverContext);
    long hosts = RoutingDrops.FORWARD_HOST_UNKNOWN.count(serverContext);
    OhForwarder.PendingDeposit deposit =
        new OhForwarder.PendingDeposit(
            OhId.fromBytes(new KademliaId().getBytes()), new byte[1], 0, null, null, null);

    OhForwarder.routeToNode(serverContext, target, deposit);
    GarlicRouter.routeToNextHop(serverContext, target, new byte[2048], 0);
    OhForwarder.onResolveFailed(serverContext, deposit, true);

    assertThat(RoutingDrops.FORWARD_NOT_QUEUED.count(serverContext)).isEqualTo(deposits + 1);
    assertThat(RoutingDrops.ONION_NOT_QUEUED.count(serverContext)).isEqualTo(onions + 1);
    assertThat(RoutingDrops.FORWARD_HOST_UNKNOWN.count(serverContext)).isEqualTo(hosts + 1);
  }

  private KademliaId loadIdentity() {
    TestSpeakers.Node own = new TestSpeakers().node();
    serverContext.setOwnIdentity(own.identity());
    return serverContext.getOwnNodeId();
  }

  /** The id with the given bit, counted from the most significant one, inverted. */
  private static KademliaId flip(KademliaId id, int bit) {
    byte[] bytes = id.getBytes().clone();
    bytes[bit / 8] ^= (byte) (0x80 >>> (bit % 8));
    return new KademliaId(bytes);
  }

  private Peer link(KademliaId id) {
    NodeId nodeId = new NodeId(id);
    Peer peer = new NodePeerV24(nodeId, new ArrayList<>());
    serverContext.getPeerList().add(peer);
    return peer;
  }
}
