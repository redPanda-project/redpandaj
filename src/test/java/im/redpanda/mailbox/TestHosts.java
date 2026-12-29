package im.redpanda.mailbox;

import com.google.protobuf.ByteString;
import im.redpanda.core.ServerContext;
import im.redpanda.identity.KademliaId;
import im.redpanda.outbound.v1.OhNodeRecord;

/** Tells a node who hosts a mailbox, as a resolved announcement would. */
public final class TestHosts {

  private TestHosts() {}

  public static void know(ServerContext node, OhId ohId, KademliaId host) {
    OhResolveCoalescer coalescer = node.getOhResolveCoalescer();
    long farAhead = System.currentTimeMillis() + 60 * 60 * 1000;
    OhResolveCoalescer.Joined joined =
        coalescer.join(ohId, new OhResolveCoalescer.Waiter(record -> {}, () -> {}), farAhead);
    coalescer.complete(
        ohId,
        joined.lookup(),
        OhNodeRecord.newBuilder().setNodeId(ByteString.copyFrom(host.getBytes())).build(),
        farAhead);
  }
}
