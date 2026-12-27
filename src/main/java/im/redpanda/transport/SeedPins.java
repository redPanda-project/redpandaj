package im.redpanda.transport;

import im.redpanda.core.ServerContext;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.identity.crypt.Utils;
import im.redpanda.ops.Settings;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.logging.log4j.LogManager;

/**
 * The fingerprints expected at pinned addresses (SPEC-crypto-agility §4.5): a dial to such an
 * address is given up if the node there names another identity. Keyed by address and port, not by
 * their text. Protocol 24 only. Immutable.
 */
public final class SeedPins {

  public static final SeedPins NONE = new SeedPins(Map.of());

  /** {@code ip:port} with an IPv6 address in brackets. */
  private static final Pattern ADDRESS =
      Pattern.compile("(\\[[^\\]]*:[^\\]]*\\]|[^\\[\\]:]+):(\\d{1,5})");

  /** The port of a bracketed seed that names none. */
  static final int DEFAULT_IPV6_SEED_PORT = 59558;

  /** The identity expected at one pinned address. */
  record Pin(InetSocketAddress address, Fingerprint fingerprint) {}

  private final Map<InetSocketAddress, Fingerprint> pins;

  private SeedPins(Map<InetSocketAddress, Fingerprint> pins) {
    this.pins = pins;
  }

  /**
   * Reads the configured pins and holds the configured seeds against them; does nothing with the
   * protocol 24 switch off.
   *
   * @throws IllegalStateException if the pins are unusable or a seed has none, see {@link #parse}
   *     and {@link #requirePinned}: the node does not start then, it would dial unchecked
   */
  public static void start(ServerContext serverContext) {
    if (!serverContext.isProtocol24()) {
      return;
    }
    SeedPins pins = parse(Settings.seedPins());
    if (pins.pins.isEmpty()) {
      return;
    }
    pins.requirePinned(Settings.knownNodes);
    LogManager.getLogger(SeedPins.class)
        .info("protocol 24: {} pinned address(es)", pins.pins.size());
    serverContext.setSeedPins(pins);
  }

  /**
   * @param configured a comma-separated list of {@code ip:port=fingerprint}, the fingerprint as 64
   *     hex digits and only IP literals as addresses; null or blank for none
   * @throws IllegalStateException for an entry that cannot be read or an address that is there
   *     twice
   */
  static SeedPins parse(String configured) {
    if (configured == null) {
      return NONE;
    }
    Map<InetSocketAddress, Fingerprint> pins = new HashMap<>();
    for (String raw : configured.split(",")) {
      String entry = raw.trim();
      if (entry.isEmpty()) {
        continue;
      }
      int separator = entry.indexOf('=');
      Matcher address = ADDRESS.matcher(separator < 0 ? "" : entry.substring(0, separator));
      if (!address.matches()) {
        throw unreadable(entry);
      }
      InetSocketAddress pinned = literal(address.group(1), Integer.parseInt(address.group(2)));
      Fingerprint fingerprint;
      try {
        fingerprint = new Fingerprint(HexFormat.of().parseHex(entry.substring(separator + 1)));
      } catch (IllegalArgumentException e) {
        throw unreadable(entry);
      }
      if (pinned == null) {
        throw unreadable(entry);
      }
      if (pins.put(pinned, fingerprint) != null) {
        throw new IllegalStateException("seed pins name an address twice: '" + entry + "'");
      }
    }
    return new SeedPins(Map.copyOf(pins));
  }

  /**
   * @param seeds the configured seeds, {@code host:port} or a bracketed IPv6 address
   * @throws IllegalStateException for a seed that is named by a host name or has no pin
   */
  void requirePinned(String[] seeds) {
    for (String seed : seeds) {
      int end = seed.indexOf(']');
      String host = end < 0 ? seed.substring(0, seed.lastIndexOf(':')) : seed.substring(0, end + 1);
      String port = seed.substring(host.length());
      InetSocketAddress address =
          literal(
              host, port.isEmpty() ? DEFAULT_IPV6_SEED_PORT : Integer.parseInt(port.substring(1)));
      if (address == null || !pins.containsKey(address)) {
        throw new IllegalStateException(
            "seed pins are set, but the known node '"
                + seed
                + "' has none; every known node needs a pin and an IP address");
      }
    }
  }

  /** The fingerprint expected at this address, if it is pinned. */
  Optional<Fingerprint> at(InetSocketAddress address) {
    return Optional.ofNullable(pins.get(address));
  }

  /** The address of an IP literal, never looked up; null for anything else. */
  private static InetSocketAddress literal(String host, int port) {
    if (!Utils.isIpLiteral(host) || port < 1 || port > 0xFFFF) {
      return null;
    }
    try {
      return new InetSocketAddress(InetAddress.getByName(host), port);
    } catch (UnknownHostException e) {
      return null;
    }
  }

  private static IllegalStateException unreadable(String entry) {
    return new IllegalStateException(
        "cannot read the seed pin '" + entry + "', expected ip:port=<64 hex digits>");
  }
}
