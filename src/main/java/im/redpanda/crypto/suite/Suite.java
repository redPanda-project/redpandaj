package im.redpanda.crypto.suite;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Map;

/**
 * What every registry row has in common, whatever its layer: identity and documentation. The ports
 * are deliberately not here — each layer's suite type carries exactly the roles that layer uses, so
 * no caller holds a port it does not need (SPEC-crypto-agility §8).
 */
public sealed interface Suite permits LinkSuite, OnionSuite, E2eSuite {

  /** The registry id of this row. */
  SuiteId id();

  /** Short registry name, e.g. {@code L-C1}. */
  String name();

  /**
   * The layer this row belongs to. Given by the suite type, not derived from the id: a test-only id
   * ({@code 0xFF00}-{@code 0xFFFF}) names no layer.
   */
  Layer layer();

  /** One line saying what the row is for (the "Purpose" column of the registry). */
  String purpose();

  /**
   * The sizes in bytes that are registry values of this row rather than properties of one of its
   * algorithms, by name. Empty for layers that have none. Protocol code uses the typed accessor of
   * its suite type; this view exists for the generated registry files.
   */
  default Map<String, Integer> sizes() {
    return Map.of();
  }
}
