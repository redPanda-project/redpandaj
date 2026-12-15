package im.redpanda.crypto.suite;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;

/**
 * What every registry row has in common, whatever its layer: identity and documentation. The ports
 * are deliberately not here — each layer's suite type carries exactly the roles that layer uses, so
 * no caller holds a port it does not need (SPEC-crypto-agility §8).
 */
public sealed interface Suite permits LinkSuite, OnionSuite, E2eSuite {

  /** The registry id of this row. */
  SuiteId id();

  /** Short registry name, e.g. {@code L-P23}. */
  String name();

  /**
   * The layer this row belongs to. Given by the suite type, not derived from the id: a test-only id
   * ({@code 0xFF00}-{@code 0xFFFF}) names no layer.
   */
  Layer layer();

  /** One line saying what the row is for (the "Purpose" column of the registry). */
  String purpose();
}
