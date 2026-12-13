package im.redpanda.golden;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * The checked-in golden values of one test class: {@code src/test/resources/golden/<name>.golden},
 * one {@code key = value} per line (byte values as lower-case hex), sorted by key.
 *
 * <p><b>Normal mode</b> (default): {@link #bytes}/{@link #text}/{@link #number} assert that the
 * value the unchanged test computed equals the checked-in one; {@link #input} hands out a
 * checked-in blob.
 *
 * <p><b>Regeneration</b> — only ever from a commit whose bytes are known to be the reference (the
 * files in this branch were generated from {@code main} at {@code 0bcb045}):
 *
 * <pre>
 * mvn -o test -Dtest='im/redpanda/golden/**' -Dredpanda.golden.regenerate=true
 * </pre>
 *
 * Then every check records instead of asserting and {@link #save()} rewrites the file below {@code
 * src/test/resources/golden} (override the directory with {@code -Dredpanda.golden.dir=...}; the
 * path is relative to the Maven base directory). A regenerated file must be reviewed like a wire
 * format change, because that is what a diff in it is.
 */
final class GoldenFile {

  static final String REGENERATE_PROPERTY = "redpanda.golden.regenerate";
  static final String DIRECTORY_PROPERTY = "redpanda.golden.dir";

  private static final HexFormat HEX = HexFormat.of();

  private final String name;
  private final boolean regenerate;
  private final Map<String, String> values = new LinkedHashMap<>();

  private GoldenFile(String name, boolean regenerate) {
    this.name = name;
    this.regenerate = regenerate;
  }

  static GoldenFile open(String name) {
    boolean regenerate = Boolean.getBoolean(REGENERATE_PROPERTY);
    GoldenFile file = new GoldenFile(name, regenerate);
    if (!regenerate) {
      file.read();
    }
    return file;
  }

  boolean regenerating() {
    return regenerate;
  }

  /** Asserts (or, when regenerating, records) a byte value. */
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
    if (regenerate) {
      String previous = values.put(key, actual);
      if (previous != null && !previous.equals(actual)) {
        fail("golden key recorded twice with different values in %s: %s", name, key);
      }
      return;
    }
    String expected = values.get(key);
    if (expected == null) {
      fail(
          "no golden value for '%s' in %s.golden (see GoldenFile for how to regenerate)",
          key, name);
    }
    assertThat(actual).as("golden value '%s' of %s.golden", key, name).isEqualTo(expected);
  }

  /**
   * A checked-in input blob. When regenerating it is produced by {@code generator} and recorded
   * (unless an earlier check of this run already recorded the key); otherwise the checked-in bytes
   * are returned and the generator is not consulted.
   */
  byte[] input(String key, Supplier<byte[]> generator) {
    if (regenerate) {
      String recorded = values.get(key);
      if (recorded == null) {
        recorded = HEX.formatHex(generator.get());
        values.put(key, recorded);
      }
      return HEX.parseHex(recorded);
    }
    String expected = values.get(key);
    if (expected == null) {
      fail("no golden input '%s' in %s.golden (see GoldenFile for how to regenerate)", key, name);
    }
    return HEX.parseHex(expected);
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

  /** Writes the file when regenerating; a no-op otherwise. Call from {@code @AfterAll}. */
  void save() throws IOException {
    if (!regenerate) {
      return;
    }
    StringBuilder out = new StringBuilder();
    out.append("# Golden values of im.redpanda.golden — do not edit by hand.\n");
    out.append("# How to regenerate, and when that is legitimate: see GoldenFile.java.\n");
    for (Map.Entry<String, String> entry : new TreeMap<>(values).entrySet()) {
      out.append(entry.getKey()).append(" = ").append(entry.getValue()).append('\n');
    }
    Path directory = Path.of(System.getProperty(DIRECTORY_PROPERTY, "src/test/resources/golden"));
    Files.createDirectories(directory);
    Files.writeString(directory.resolve(name + ".golden"), out, StandardCharsets.UTF_8);
  }

  private void read() {
    String resource = "/golden/" + name + ".golden";
    try (InputStream in = GoldenFile.class.getResourceAsStream(resource)) {
      if (in == null) {
        fail("golden resource %s is missing (see GoldenFile for how to regenerate)", resource);
        return;
      }
      String content = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      for (String line : content.split("\n")) {
        if (line.isBlank() || line.startsWith("#")) {
          continue;
        }
        int separator = line.indexOf(" = ");
        if (separator < 0) {
          fail("malformed line in %s: %s", resource, line);
        }
        String previous =
            values.put(line.substring(0, separator), line.substring(separator + 3).strip());
        if (previous != null) {
          fail("duplicate key in %s: %s", resource, line.substring(0, separator));
        }
      }
    } catch (IOException e) {
      throw new IllegalStateException("cannot read " + resource, e);
    }
  }
}
