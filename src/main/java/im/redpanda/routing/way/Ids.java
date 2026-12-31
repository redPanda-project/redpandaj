package im.redpanda.routing.way;

import im.redpanda.identity.KademliaId;

/** The XOR metric on node ids, without building new ids. */
final class Ids {
  private Ids() {}

  /** Negative when {@code a} is nearer to {@code target} than {@code b}. */
  static int compare(KademliaId target, KademliaId a, KademliaId b) {
    byte[] t = target.getBytes();
    byte[] x = a.getBytes();
    byte[] y = b.getBytes();
    for (int i = 0; i < t.length; i++) {
      int d = ((x[i] ^ t[i]) & 0xff) - ((y[i] ^ t[i]) & 0xff);
      if (d != 0) {
        return d;
      }
    }
    return 0;
  }

  /** Leading bits both ids share: the halving of the distance {@code b} falls in. */
  static int commonPrefix(KademliaId a, KademliaId b) {
    byte[] x = a.getBytes();
    byte[] y = b.getBytes();
    for (int i = 0; i < x.length; i++) {
      int d = (x[i] ^ y[i]) & 0xff;
      if (d != 0) {
        return i * 8 + Integer.numberOfLeadingZeros(d) - 24;
      }
    }
    return x.length * 8;
  }
}
