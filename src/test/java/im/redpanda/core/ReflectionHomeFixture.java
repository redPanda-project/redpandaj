package im.redpanda.core;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest} (review round 1 pass 2, J7r-1),
 * checked as if it were the reflection home {@code WireRegistry}: reading its own constant fields
 * the way {@code WireRegistry} does is allowed, writing a field, opening one and reaching for
 * methods are not. Test source only, so it never reaches the production class set.
 */
public final class ReflectionHomeFixture {

  public static final byte CONSTANT = 1;

  private ReflectionHomeFixture() {}

  /** Allowed: what WireRegistry does. */
  public static int allowedConstants() throws IllegalAccessException {
    int sum = 0;
    for (Field field : ReflectionHomeFixture.class.getDeclaredFields()) {
      if (Modifier.isStatic(field.getModifiers()) && field.getType() == byte.class) {
        sum += field.getByte(null) + field.getName().length();
      }
    }
    return sum;
  }

  public static void openAndWrite(Field field) throws IllegalAccessException {
    field.setAccessible(true);
    field.setByte(null, (byte) 2);
  }

  public static String methods() {
    Method[] methods = ReflectionHomeFixture.class.getDeclaredMethods();
    return methods.length == 0 ? "" : methods[0].getName();
  }
}
