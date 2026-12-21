package im.redpanda.core;

import java.lang.reflect.Field;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, finding
 * 6): a top-level class named like a nested class of the reflection home {@code WireRegistry} that
 * reads a field by reflection. Test source only, never run.
 */
public final class WireRegistry$DollarFixture {

  private WireRegistry$DollarFixture() {}

  public static Field[] fields(Class<?> type) {
    return type.getDeclaredFields();
  }
}
