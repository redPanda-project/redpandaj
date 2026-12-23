package im.redpanda.core;

import java.util.List;
import java.util.function.Consumer;

/**
 * Declarations an entry point of protocol 24 could use to hand a suite on without naming one in a
 * signature, for the negative test of the pinned declarations. Never used.
 */
public final class EntryPointSignatureFixture {

  Object anything;

  public record Holder(Object held) {}

  public void callback(Consumer<List<?>> consumer) {
    consumer.accept(List.of());
  }

  static Holder holder() {
    return new Holder(null);
  }

  @SuppressWarnings("unused")
  private Object ownValue() {
    return anything;
  }
}
