package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.platform.commons.annotation.Testable;
import org.junit.platform.commons.support.AnnotationSupport;

/**
 * The checked-in golden values of one test class: {@code src/test/resources/golden/<name>.golden},
 * one {@code key = value} per line (byte values as lower-case hex), sorted by key. Register it as a
 * JUnit extension so that it can check itself after the class ran:
 *
 * <pre>
 * &#64;RegisterExtension static final GoldenFile GOLDEN = GoldenFile.open("name");
 * </pre>
 *
 * <p><b>Normal mode</b> (default): {@link #bytes}/{@link #text}/{@link #number} assert that the
 * value the unchanged test computed equals the checked-in one; {@link #input} hands out a
 * checked-in blob. After a run in which <i>every</i> test method of the class ran and passed, every
 * key of the file must have been checked or handed out: a key no test reads any more fails the
 * class (a run of single methods, {@code -Dtest=Class#method}, or a run with a failure skips that
 * check).
 *
 * <p><b>Adding values</b> — only ever from a commit whose production code is known to be the
 * reference (the files of this package were generated from {@code main} at {@code 0bcb045}; check
 * {@code git diff --stat 0bcb045 HEAD -- src/main pom.xml} is empty). It takes two switches, the
 * system property and the environment variable, so that neither a stray {@code -D} nor a forgotten
 * shell variable alone records anything:
 *
 * <pre>
 * REDPANDA_GOLDEN_REGENERATE=yes-i-am-on-unchanged-main \
 *   mvn -o test -Dtest='im/redpanda/golden/**' -Dredpanda.golden.regenerate=true
 * </pre>
 *
 * In that mode existing values are still <b>checked</b>, never rewritten: a value that would change
 * fails the test and nothing is written. Only keys missing from the file are recorded; at the end
 * of the class they are merged into the file (all existing lines are kept) and the class <b>fails
 * on purpose</b> ("golden values regenerated, rerun without the flag"), so that a recording run is
 * never mistaken for a green one. The property alone (without the environment variable) fails every
 * golden class. New values belong in a new file; the existing files are frozen. The file is written
 * below {@code src/test/resources/golden} (override with {@code -Dredpanda.golden.dir=...},
 * relative to the Maven base directory), and in that mode it is also the only file read: the copy
 * on the class path is ignored, so a file deleted from the source tree is recorded anew. A new
 * value must be reviewed like a wire format, because that is what it pins.
 */
final class GoldenFile implements AfterEachCallback, AfterAllCallback {

  static final String REGENERATE_PROPERTY = "redpanda.golden.regenerate";
  static final String REGENERATE_ENVIRONMENT = "REDPANDA_GOLDEN_REGENERATE";
  static final String REGENERATE_CONFIRMATION = "yes-i-am-on-unchanged-main";
  static final String DIRECTORY_PROPERTY = "redpanda.golden.dir";

  private static final HexFormat HEX = HexFormat.of();

  private final String name;
  private final boolean regenerate;

  /** The values of the checked-in file. Never changed. */
  private final Map<String, String> values = new LinkedHashMap<>();

  /** Regeneration only: values of keys the file does not have yet. */
  private final Map<String, String> recorded = new LinkedHashMap<>();

  /** Keys some check of this run asked for. */
  private final Set<String> used = ConcurrentHashMap.newKeySet();

  /** Test methods of the class that ran and passed in this JVM. */
  private final Set<String> passed = ConcurrentHashMap.newKeySet();

  private volatile boolean anyFailed;

  private GoldenFile(String name, boolean regenerate) {
    this.name = name;
    this.regenerate = regenerate;
  }

  static GoldenFile open(String name) {
    boolean property = Boolean.getBoolean(REGENERATE_PROPERTY);
    boolean environment = REGENERATE_CONFIRMATION.equals(System.getenv(REGENERATE_ENVIRONMENT));
    if (property && !environment) {
      throw new IllegalStateException(
          "-D"
              + REGENERATE_PROPERTY
              + " needs the environment variable "
              + REGENERATE_ENVIRONMENT
              + "="
              + REGENERATE_CONFIRMATION
              + " as well (see GoldenFile); refusing to run "
              + name
              + ".golden");
    }
    GoldenFile file = new GoldenFile(name, property);
    file.read();
    return file;
  }

  boolean regenerating() {
    return regenerate;
  }

  /** Asserts (or, for a key the file does not have yet, records) a byte value. */
  void bytes(String key, byte[] actual) {
    text(key, HEX.formatHex(actual));
  }

  /** Asserts (or records) a number. */
  void number(String key, long actual) {
    text(key, Long.toString(actual));
  }

  /** Asserts (or records) a text value; must not contain line breaks. */
  void text(String key, String actual) {
    if (actual.indexOf('\n') >= 0 || actual.indexOf('\r') >= 0) {
      throw new IllegalArgumentException("golden values are single-line: " + key);
    }
    used.add(key);
    String expected = values.get(key);
    if (expected != null) {
      assertThat(actual)
          .as(
              "golden value '%s' of %s.golden%s",
              key,
              name,
              regenerate ? " (existing values are immutable, nothing will be written)" : "")
          .isEqualTo(expected);
      return;
    }
    if (!regenerate) {
      fail("no golden value for '%s' in %s.golden (see GoldenFile for how to add one)", key, name);
    }
    synchronized (recorded) {
      String previous = recorded.put(key, actual);
      if (previous != null && !previous.equals(actual)) {
        fail("golden key recorded twice with different values in %s: %s", name, key);
      }
    }
  }

  /**
   * A checked-in input blob. The checked-in bytes are returned whenever the file has the key; only
   * when regenerating a key the file does not have yet it is produced by {@code generator} and
   * recorded (unless an earlier check of this run already recorded it).
   */
  byte[] input(String key, Supplier<byte[]> generator) {
    used.add(key);
    String expected = values.get(key);
    if (expected != null) {
      return HEX.parseHex(expected);
    }
    if (!regenerate) {
      fail("no golden input '%s' in %s.golden (see GoldenFile for how to add one)", key, name);
    }
    synchronized (recorded) {
      String value = recorded.get(key);
      if (value == null) {
        value = HEX.formatHex(generator.get());
        recorded.put(key, value);
      }
      return HEX.parseHex(value);
    }
  }

  /** A checked-in blob that an earlier check of the same test class pinned. */
  byte[] input(String key) {
    return input(
        key,
        () -> {
          throw new AssertionError(
              "golden input '"
                  + key
                  + "' of "
                  + name
                  + ".golden was not produced before it was needed (regeneration runs the test"
                  + " methods in their declared @Order)");
        });
  }

  @Override
  public void afterEach(ExtensionContext context) {
    if (context.getExecutionException().isPresent()) {
      anyFailed = true;
    } else {
      passed.add(context.getRequiredTestMethod().getName());
    }
  }

  @Override
  public void afterAll(ExtensionContext context) throws IOException {
    if (regenerate) {
      writeRecorded();
    } else if (!anyFailed && passed.containsAll(testMethods(context.getRequiredTestClass()))) {
      Set<String> unused = new TreeSet<>(values.keySet());
      unused.removeAll(used);
      if (!unused.isEmpty()) {
        fail(
            "%s.golden has keys no test of %s checks any more: %s",
            name, context.getRequiredTestClass().getSimpleName(), unused);
      }
    }
  }

  private static Set<String> testMethods(Class<?> testClass) {
    Set<String> methods = new TreeSet<>();
    for (Method method : testClass.getDeclaredMethods()) {
      if (AnnotationSupport.isAnnotated(method, Testable.class)) {
        methods.add(method.getName());
      }
    }
    return methods;
  }

  /** Regeneration: merges the recorded keys into the file and fails on purpose. */
  private void writeRecorded() throws IOException {
    if (anyFailed) {
      // a failing check, possibly an existing value that would change: write nothing
      return;
    }
    Map<String, String> added;
    synchronized (recorded) {
      added = new TreeMap<>(recorded);
    }
    if (added.isEmpty()) {
      return;
    }
    Map<String, String> merged = new TreeMap<>(values);
    for (Map.Entry<String, String> entry : added.entrySet()) {
      if (merged.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
        fail("golden key %s of %s.golden exists already, refusing to change it", entry, name);
      }
    }
    StringBuilder out = new StringBuilder();
    out.append("# Golden values of im.redpanda.golden — do not edit by hand.\n");
    out.append("# How to regenerate, and when that is legitimate: see GoldenFile.java.\n");
    for (Map.Entry<String, String> entry : merged.entrySet()) {
      out.append(entry.getKey()).append(" = ").append(entry.getValue()).append('\n');
    }
    Path file = directory().resolve(name + ".golden");
    Files.createDirectories(file.getParent());
    Files.writeString(file, out, StandardCharsets.UTF_8);
    fail(
        "golden values regenerated: %d new key(s) written to %s (%s), rerun without the flag",
        added.size(), file, added.keySet());
  }

  private static Path directory() {
    return Path.of(System.getProperty(DIRECTORY_PROPERTY, "src/test/resources/golden"));
  }

  private void read() {
    String content;
    String source;
    Path file = directory().resolve(name + ".golden");
    try {
      if (regenerate) {
        // merge into the file that will be written, never into the copy on the class path: a
        // stale copy in target/test-classes of a file deleted from the source tree would make the
        // run read old values, record nothing and pass
        if (!Files.exists(file)) {
          return; // a new file
        }
        content = Files.readString(file, StandardCharsets.UTF_8);
        source = file.toString();
      } else {
        source = "/golden/" + name + ".golden";
        try (InputStream in = GoldenFile.class.getResourceAsStream(source)) {
          if (in == null) {
            fail("golden resource %s is missing (see GoldenFile for how to add one)", source);
            return;
          }
          content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
      }
    } catch (IOException e) {
      throw new IllegalStateException("cannot read " + name + ".golden", e);
    }
    for (String line : content.split("\n")) {
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      int separator = line.indexOf(" = ");
      if (separator < 0) {
        fail("malformed line in %s: %s", source, line);
      }
      String previous =
          values.put(line.substring(0, separator), line.substring(separator + 3).strip());
      if (previous != null) {
        fail("duplicate key in %s: %s", source, line.substring(0, separator));
      }
    }
  }
}
