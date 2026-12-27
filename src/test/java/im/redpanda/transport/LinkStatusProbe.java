package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.transport.v24.EstablishedV24;
import java.lang.reflect.Field;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * For the end-to-end tests: the protocol-24 links of a running node in one line, and how many
 * commands its links have not taken since the start.
 */
public final class LinkStatusProbe {

  private static final long SAMPLE_MILLIS = 100;

  private final ServerContext context;

  /** Per link, also of closed ones: unknown or wrong-direction frames, and refused commands. */
  private final Map<LinkV24, long[]> counted = new IdentityHashMap<>();

  private LinkStatusProbe(ServerContext context) {
    this.context = context;
  }

  public static LinkStatusProbe start(ServerContext context) {
    LinkStatusProbe probe = new LinkStatusProbe(context);
    Thread sampler = new Thread(probe::sample, "link-status-probe");
    sampler.setDaemon(true);
    sampler.start();
    return probe;
  }

  /**
   * {@code skipped=<n> refused=<n> links=<fingerprint>/<suite>/<out|in>,...}, links between nodes
   * only.
   */
  public synchronized String describe() {
    count();
    long skipped = counted.values().stream().mapToLong(c -> c[0]).sum();
    long refused = counted.values().stream().mapToLong(c -> c[1]).sum();
    LinksV24 links = context.getConnectionHandler().startedLinksV24();
    String nodes =
        links == null
            ? ""
            : links.links().stream()
                .filter(l -> l.isEstablished() && !l.isDuplicate() && l.node() != null)
                .map(
                    l ->
                        l.node()
                            + "/"
                            + established(l).suiteName()
                            + "/"
                            + (l.isDialer() ? "out" : "in"))
                .sorted()
                .collect(Collectors.joining(","));
    return "skipped=" + skipped + " refused=" + refused + " links=" + nodes;
  }

  private void sample() {
    while (true) {
      synchronized (this) {
        count();
      }
      try {
        Thread.sleep(SAMPLE_MILLIS);
      } catch (InterruptedException e) {
        return;
      }
    }
  }

  private void count() {
    LinksV24 links = context.getConnectionHandler().startedLinksV24();
    if (links == null) {
      return;
    }
    for (LinkV24 link : links.links()) {
      EstablishedV24 established = established(link);
      counted.put(
          link,
          new long[] {established == null ? 0 : established.skipped(), link.commandsSkipped()});
    }
  }

  private static EstablishedV24 established(LinkV24 link) {
    try {
      Field field = LinkV24.class.getDeclaredField("established");
      field.setAccessible(true);
      return (EstablishedV24) field.get(link);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
