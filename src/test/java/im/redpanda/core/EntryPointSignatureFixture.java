package im.redpanda.core;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Declarations an entry point of protocol 24 could use to hand a suite on without naming one in a
 * signature, for the negative test of the pinned declarations. Never used.
 */
public final class EntryPointSignatureFixture {

  Object anything;

  public record Holder(Object held) {}

  /** Hands on what it inherits, without a declaration of its own. */
  @SuppressWarnings("serial")
  public abstract static class Inheriting extends ArrayList<Object> implements Supplier<Object> {}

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
