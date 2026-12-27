package im.redpanda.routing;

import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.NodeId;
import im.redpanda.transport.Peer;
import java.util.Arrays;
import java.util.List;

/** A stand-in for a protocol-24 node with a link, which notes the commands sent to it. */
class NodePeerV24 extends Peer {

  private final Fingerprint fingerprint;
  private final List<Byte> sent;

  NodePeerV24(NodeId id, List<Byte> sent) {
    super("127.0.0.1", 1, id);
    this.fingerprint =
        new Fingerprint(Arrays.copyOf(id.getKademliaId().getBytes(), Fingerprint.LENGTH));
    this.sent = sent;
    setConnected(true);
  }

  @Override
  public Fingerprint fingerprintOfNodeV24() {
    return fingerprint;
  }

  @Override
  public boolean enqueueFrame(byte command, byte[] payload) {
    return sent.add(command);
  }
}
