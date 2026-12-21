package im.redpanda.crypto.suite;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import java.util.Objects;
import java.util.Optional;

/** Constructor checks the three suite types share. */
final class SuiteChecks {

  private SuiteChecks() {}

  /**
   * A row must carry an id of its own layer; the test-only range names no layer and is accepted
   * here (whether a registry accepts it is the registry's decision).
   */
  static void idAndName(SuiteId id, String name, String purpose, Layer layer) {
    Objects.requireNonNull(id, "id");
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(purpose, "purpose");
    if (name.isBlank()) {
      throw new IllegalArgumentException("suite " + id + " needs a name");
    }
    if (!id.isTestOnly() && !id.layer().equals(Optional.of(layer))) {
      throw new IllegalArgumentException(
          "suite id " + id + " (" + name + ") does not belong to layer " + layer);
    }
  }
}
