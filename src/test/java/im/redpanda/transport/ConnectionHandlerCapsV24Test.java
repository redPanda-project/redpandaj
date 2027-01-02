package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import im.redpanda.ops.SourceConcurrencyCap;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** The caps of protocol 24 with their numbers: each level and who gives way at it. */
class ConnectionHandlerCapsV24Test {

  @RegisterExtension final ClosedHandlers handlers = new ClosedHandlers();

  private final SourceConcurrencyCap<Object> halfOpen =
      ConnectionHandler.newHalfOpenHandshakeCapV24();
  private final SourceConcurrencyCap<Object> lightClients = ConnectionHandler.newLightClientCap();

  private static InetAddress ipv4(int n) {
    return address(new byte[] {10, (byte) (n >> 16), (byte) (n >> 8), (byte) n});
  }

  /** Host {@code host} in /64 number {@code subnet} of /48 number {@code site}. */
  private static InetAddress ipv6(int site, int subnet, int host) {
    byte[] bytes = new byte[16];
    bytes[0] = 0x20;
    bytes[1] = 0x01;
    bytes[2] = 0x0d;
    bytes[3] = (byte) 0xb8;
    bytes[4] = (byte) (site >> 8);
    bytes[5] = (byte) site;
    bytes[6] = (byte) (subnet >> 8);
    bytes[7] = (byte) subnet;
    bytes[14] = (byte) (host >> 8);
    bytes[15] = (byte) host;
    return address(bytes);
  }

  private static InetAddress address(byte[] bytes) {
    try {
      return InetAddress.getByAddress(bytes);
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Takes {@code count} handles that all have room and returns them in that order. */
  private static List<Object> fill(
      SourceConcurrencyCap<Object> cap, int count, IntFunction<InetAddress> from) {
    List<Object> handles = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      Object handle = new Object();
      assertThat(cap.acquire(from.apply(i), handle)).isEmpty();
      handles.add(handle);
    }
    return handles;
  }

  private static Optional<SourceConcurrencyCap.Eviction<Object>> one(
      SourceConcurrencyCap<Object> cap, InetAddress from) {
    return cap.acquireWithReason(from, new Object());
  }

  private static void assertGivesWay(
      SourceConcurrencyCap<Object> cap,
      InetAddress from,
      Object expected,
      SourceConcurrencyCap.EvictionReason reason) {
    assertThat(one(cap, from))
        .hasValueSatisfying(
            eviction -> {
              assertThat(eviction.handle()).isSameAs(expected);
              assertThat(eviction.reason()).isEqualTo(reason);
            });
  }

  @Test
  void anIpv4AddressHas32HalfOpenHandshakes() {
    List<Object> held = fill(halfOpen, 32, i -> ipv4(1));

    assertGivesWay(halfOpen, ipv4(1), held.get(0), SourceConcurrencyCap.EvictionReason.KEY_CAP);
    assertThat(halfOpen.openHandles()).isEqualTo(32);
  }

  @Test
  void anIpv6Slash64Has32HalfOpenHandshakes() {
    List<Object> other = fill(halfOpen, 8, i -> ipv6(1, 2, i));
    List<Object> held = fill(halfOpen, 32, i -> ipv6(1, 1, i));

    assertGivesWay(
        halfOpen, ipv6(1, 1, 99), held.get(0), SourceConcurrencyCap.EvictionReason.SOURCE_CAP);
    assertThat(halfOpen.openHandles()).isEqualTo(other.size() + held.size());
  }

  @Test
  void aSlash48Has48HalfOpenHandshakes() {
    List<Object> held = fill(halfOpen, 48, i -> ipv6(1, i, 1));

    assertGivesWay(
        halfOpen, ipv6(1, 77, 1), held.get(0), SourceConcurrencyCap.EvictionReason.KEY_CAP);
  }

  @Test
  void allSourcesTogetherHave128HalfOpenHandshakes() {
    List<Object> held = fill(halfOpen, 128, i -> ipv4(i + 1));

    // all groups are equal: the oldest of all
    assertGivesWay(
        halfOpen, ipv4(1000), held.get(0), SourceConcurrencyCap.EvictionReason.LARGEST_GROUP);
    assertThat(halfOpen.openHandles()).isEqualTo(128);
  }

  @Test
  void atTheTotalTheOldestOfTheLargestGroupGivesWay() {
    fill(halfOpen, 100, i -> ipv4(i + 1));
    // the /48 has 20, spread over ten /64s of which the last has the most
    fill(halfOpen, 9, i -> ipv6(1, i, 1));
    List<Object> largestSource = fill(halfOpen, 11, i -> ipv6(1, 9, i));
    fill(halfOpen, 8, i -> ipv4(500));

    assertGivesWay(
        halfOpen,
        ipv4(1000),
        largestSource.get(0),
        SourceConcurrencyCap.EvictionReason.LARGEST_GROUP);
    assertThat(halfOpen.evictFromLargestGroup(null)).hasValue(largestSource.get(1));
  }

  @Test
  void anIpv4AddressAndAnIpv6Slash64Have64LightClients() {
    List<Object> v4 = fill(lightClients, 64, i -> ipv4(1));
    List<Object> v6 = fill(lightClients, 64, i -> ipv6(1, 1, i));

    assertGivesWay(lightClients, ipv4(1), v4.get(0), SourceConcurrencyCap.EvictionReason.KEY_CAP);
    assertGivesWay(
        lightClients, ipv6(1, 1, 99), v6.get(0), SourceConcurrencyCap.EvictionReason.SOURCE_CAP);
  }

  @Test
  void aSlash48Has96LightClients() {
    List<Object> held = fill(lightClients, 96, i -> ipv6(1, i % 2, i));
    fill(lightClients, 1, i -> ipv6(2, 0, 1));

    assertGivesWay(
        lightClients, ipv6(1, 7, 1), held.get(0), SourceConcurrencyCap.EvictionReason.KEY_CAP);
  }

  @Test
  void allSourcesTogetherHave128LightClients() {
    fill(lightClients, 63, i -> ipv4(i + 10));
    List<Object> first = fill(lightClients, 1, i -> ipv4(1));
    fill(lightClients, 63, i -> ipv4(i + 100));
    List<Object> second = fill(lightClients, 1, i -> ipv4(1));

    assertGivesWay(
        lightClients, ipv4(1000), first.get(0), SourceConcurrencyCap.EvictionReason.LARGEST_GROUP);
    assertThat(lightClients.release(second.get(0))).isTrue();
    assertThat(lightClients.openHandles()).isEqualTo(127);
  }

  private Optional<Object> fromOwnGroup(InetAddress from, Object newcomer) {
    return halfOpen.evictFromOwnGroup(from, newcomer, 4, 8);
  }

  @Test
  void aSourceGivesUpItsOldestOnceItHasEnoughOthers() {
    List<Object> own = fill(halfOpen, 3, i -> ipv4(1));
    fill(halfOpen, 9, i -> ipv4(i + 10));
    Object newcomer = new Object();
    assertThat(halfOpen.acquire(ipv4(1), newcomer)).isEmpty();
    // the newcomer does not count
    assertThat(fromOwnGroup(ipv4(1), newcomer)).isEmpty();

    assertThat(halfOpen.acquire(ipv4(1), new Object())).isEmpty();

    assertThat(fromOwnGroup(ipv4(1), newcomer)).hasValue(own.get(0));
    assertThat(fromOwnGroup(ipv4(1), newcomer)).isEmpty();
  }

  @Test
  void aSlash48GivesUpTheOldestOfItsLargestSourceOnceItHasEnoughOthers() {
    fill(halfOpen, 1, i -> ipv6(1, 1, 1));
    List<Object> largest = fill(halfOpen, 3, i -> ipv6(1, 2, i));
    // as large as the one before, but younger
    fill(halfOpen, 3, i -> ipv6(1, 3, i));
    fill(halfOpen, 9, i -> ipv6(2, i, 1));
    Object newcomer = new Object();
    assertThat(halfOpen.acquire(ipv6(1, 9, 1), newcomer)).isEmpty();
    assertThat(fromOwnGroup(ipv6(1, 9, 1), newcomer)).isEmpty();

    fill(halfOpen, 1, i -> ipv6(1, 4, 1));

    assertThat(fromOwnGroup(ipv6(1, 9, 1), newcomer)).hasValue(largest.get(0));
    assertThat(fromOwnGroup(ipv6(1, 9, 1), newcomer)).isEmpty();
  }

  @Test
  void theLargestGroupNeverGivesUpTheHandleToKeep() {
    Object only = new Object();
    assertThat(halfOpen.acquire(ipv4(1), only)).isEmpty();

    assertThat(halfOpen.evictFromLargestGroup(only)).isEmpty();
    assertThat(halfOpen.openHandles()).isOne();
  }

  @Test
  void withTheSwitchOffTheHandlerKeepsTheCapOfProtocol23() {
    ServerContext context = ServerContext.buildDefaultServerContext();
    context.setProtocol24(false);
    SourceConcurrencyCap<HalfOpenConnection> own =
        handlers.add(new ConnectionHandler(context, false)).getHalfOpenHandshakeCap();

    // neither a cap per /64 nor one on all together
    for (int i = 0; i < ConnectionHandler.INBOUND_HALF_OPEN_PER_IPV6_48; i++) {
      assertThat(own.acquire(ipv6(1, 1, i), handshake())).isEmpty();
    }
    for (int i = 0; i <= ConnectionHandler.INBOUND_HALF_OPEN_V24_TOTAL; i++) {
      assertThat(own.acquire(ipv4(i + 1), handshake())).isEmpty();
    }
  }

  private static HalfOpenConnection handshake() {
    return new PeerInHandshake("192.0.2.1", null);
  }
}
