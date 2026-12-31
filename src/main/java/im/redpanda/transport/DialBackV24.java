package im.redpanda.transport;

import im.redpanda.crypto.identity.Fingerprint;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Whether an address that an inbound node claims answers: one plain connect to where its link came
 * from and the port it named, without a handshake. Unanswered, it is tried again after {@link
 * #AGAIN_AFTER} while the link stands. At most {@link #MAX_OPEN} connects are open at once, one per
 * IPv4 address or IPv6 /48. They do not block; the timer of the links looks after them.
 */
final class DialBackV24 {

  private static final Logger logger = LogManager.getLogger();

  static final int MAX_OPEN = 4;

  static final Duration TIMEOUT = Duration.ofSeconds(3);

  static final Duration AGAIN_AFTER = Duration.ofHours(1);

  /** Opens the channel of a connect; other than the standard one in tests only. */
  @FunctionalInterface
  interface Opener {
    SocketChannel open() throws IOException;
  }

  volatile Opener opener = SocketChannel::open;

  /** One link to try; guarded by the dial back. */
  private static final class Probe {
    private final Fingerprint node;
    private final InetAddress source;
    private final String aggregate;
    private final String ip;
    private final int port;

    /** The open connect, or null. */
    private SocketChannel channel;

    private long startedNanos;

    /** After an unanswered connect: when the next one is due. */
    private Long againNanos;

    private Probe(LinkV24 link) {
      this.node = link.node();
      this.source = link.address();
      this.aggregate = link.aggregate();
      this.ip = link.ip();
      this.port = link.peerListenPort();
    }
  }

  private final AddressBookV24 addresses;

  /** At most one per link, those of closed links go with the next round. */
  private final Map<LinkV24, Probe> probes = new LinkedHashMap<>();

  private int open;

  DialBackV24(AddressBookV24 addresses) {
    this.addresses = addresses;
  }

  synchronized void add(LinkV24 link) {
    probes.putIfAbsent(link, new Probe(link));
  }

  /** Starts what is due and takes the results of what runs. */
  synchronized void tick(long now) {
    for (Iterator<Map.Entry<LinkV24, Probe>> entries = probes.entrySet().iterator();
        entries.hasNext(); ) {
      Map.Entry<LinkV24, Probe> entry = entries.next();
      Probe probe = entry.getValue();
      if (!entry.getKey().isEstablished()) {
        close(probe);
        entries.remove();
      } else if (probe.channel != null && answers(probe, now)) {
        finish(probe);
        entries.remove();
      }
    }
    // the free slots go from the front, to those that have waited longest
    for (Iterator<Probe> waiting = probes.values().iterator(); waiting.hasNext(); ) {
      Probe probe = waiting.next();
      if (probe.channel == null && isDue(probe, now) && answers(probe, now)) {
        finish(probe);
        waiting.remove();
      }
    }
  }

  private void finish(Probe probe) {
    addresses.answered(probe.node, probe.ip, probe.port);
    close(probe);
  }

  private boolean isDue(Probe probe, long now) {
    return open < MAX_OPEN
        && (probe.againNanos == null || now - probe.againNanos >= 0)
        && probes.values().stream()
            .noneMatch(other -> other.channel != null && other.aggregate.equals(probe.aggregate));
  }

  /** Whether the connect of the probe, started here if none is open, has succeeded. */
  private boolean answers(Probe probe, long now) {
    try {
      if (probe.channel == null) {
        try {
          probe.channel = opener.open();
        } catch (IOException e) {
          // says nothing about the node: still due
          logger.debug("could not open a dial back: {}", e.toString());
          return false;
        }
        open++;
        probe.startedNanos = now;
        probe.channel.configureBlocking(false);
        if (probe.channel.connect(new InetSocketAddress(probe.ip, probe.port))) {
          return true;
        }
      }
      if (probe.channel.finishConnect()) {
        return true;
      }
      if (now - probe.startedNanos < TIMEOUT.toNanos()) {
        return false;
      }
    } catch (IOException | RuntimeException e) {
      logger.debug("no answer at {}:{}: {}", probe.ip, probe.port, e.toString());
    }
    close(probe);
    probe.againNanos = now + AGAIN_AFTER.toNanos();
    addresses.unanswered(probe.node, probe.source);
    return false;
  }

  private void close(Probe probe) {
    if (probe.channel == null) {
      return;
    }
    try {
      probe.channel.close();
    } catch (IOException e) {
      logger.debug("could not close a dial back", e);
    }
    probe.channel = null;
    open--;
  }

  synchronized void stop() {
    probes.values().forEach(this::close);
    probes.clear();
  }
}
