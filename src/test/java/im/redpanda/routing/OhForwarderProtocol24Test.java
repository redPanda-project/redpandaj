package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.TestSpeakers;
import im.redpanda.identity.KademliaId;
import im.redpanda.identity.NodeId;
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
