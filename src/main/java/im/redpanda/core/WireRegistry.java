package im.redpanda.core;

import im.redpanda.routing.FlaschenpostV2;
import im.redpanda.transport.v24.CommandV24;
import im.redpanda.transport.v24.FrameTypeV24;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Renders the machine-generated part of the wire registry (see {@code wire-registry.md}).
 *
 * <p>The protocol contract used to live only in the constants themselves: top-level command bytes
 * in {@link Command}, garlic layer commands in {@link FlaschenpostV2}, the protocol-24 handshake
 * types in {@link FrameTypeV24}, the frames after that handshake in {@link CommandV24}, and the
 * protobuf definitions in {@code src/main/proto}. This class derives deterministic Markdown tables
 * from exactly those five sources so that a human-readable registry can be checked against the code
 * instead of being maintained by hand (DDD review 2026-08-31, §6 P0).
 *
 * <p>The rendered text is stored as {@code src/main/resources/wire-registry.md} and verified by
 * {@code WireRegistryTest}; the same block is mirrored into the {@code docs} repository ({@code
 * docs/wire_registry.md}), where redpandaj is documented as the source.
 *
 * <p>Regenerate after changing a command byte or a {@code .proto} file:
 *
 * <pre>{@code
 * mvn -q compile
 * java -cp target/classes im.redpanda.core.WireRegistry
 * }</pre>
 */
public final class WireRegistry {

  /** Path of the generated registry inside the repository, relative to the project directory. */
  public static final String REGISTRY_PATH = "src/main/resources/wire-registry.md";

  /** Classpath location of the same file, for tests and runtime lookups. */
  public static final String REGISTRY_RESOURCE = "/wire-registry.md";

  /** Directory holding the protobuf definitions, relative to the project directory. */
  public static final String PROTO_DIR = "src/main/proto";

  /**
   * Matches a top-level {@code message}/{@code enum}/{@code service} declaration in a .proto file.
   * Anchored at column 0 on purpose: nested declarations are indented and are deliberately not
   * listed, so the registry stays a list of the top-level types the wire actually names.
   */
  private static final Pattern PROTO_DEFINITION =
      Pattern.compile("^(message|enum|service)[ \\t]+([A-Za-z_][A-Za-z0-9_]*)");

  private WireRegistry() {}

  /**
   * Regenerates {@link #REGISTRY_PATH}.
   *
   * @param args optional: {@code [0]} project directory (default: the working directory)
   */
  public static void main(String[] args) throws IOException {
    Path projectDir = Path.of(args.length > 0 ? args[0] : ".");
    Path target = projectDir.resolve(REGISTRY_PATH);
    Files.writeString(target, render(projectDir.resolve(PROTO_DIR)), StandardCharsets.UTF_8);
    System.out.println("wrote " + target.toAbsolutePath().normalize());
  }

  /**
   * Renders the whole registry document.
   *
   * @param protoDir directory containing the {@code .proto} files
   */
  public static String render(Path protoDir) throws IOException {
    StringBuilder sb = new StringBuilder();
    sb.append("<!-- Redpanda wire registry - GENERATED FILE, do not edit by hand.\n");
    sb.append("     Sources: im.redpanda.core.Command, im.redpanda.routing.FlaschenpostV2,\n");
    sb.append(
        "     im.redpanda.transport.v24.FrameTypeV24, im.redpanda.transport.v24.CommandV24,\n");
    sb.append("     ").append(PROTO_DIR).append("/*.proto\n");
    sb.append("     Regenerate: mvn -q compile && java -cp target/classes ")
        .append(WireRegistry.class.getName())
        .append("\n");
    sb.append("     Verified by: im.redpanda.core.WireRegistryTest -->\n\n");

    sb.append("## Top-level commands (`im.redpanda.core.Command`)\n\n");
    sb.append("First byte of every frame on a peer connection.\n\n");
    appendCommandTable(
        sb, byteConstants(Command.class, f -> f.isAnnotationPresent(WireCommand.class)));

    sb.append("\n## Garlic layer commands (`im.redpanda.routing.FlaschenpostV2`)\n\n");
    sb.append(
        "First byte of a decrypted garlic layer, inside a `FLASCHENPOST_V2` (142) packet.\n\n");
    appendCommandTable(
        sb, byteConstants(FlaschenpostV2.class, f -> f.getName().startsWith("CMD_")));

    sb.append("\n## Protocol 24 handshake types (`im.redpanda.transport.v24.FrameTypeV24`)\n\n");
    sb.append(
        "Type byte of a protocol-24 frame `u8(type) || u32(length) || body`; the types share\n");
    sb.append(
        "the u8 space of the top-level commands. `PING` and `PONG` keep their command bytes.\n\n");
    appendCommandTable(
        sb,
        byteConstants(FrameTypeV24.class, f -> true).stream()
            .filter(c -> FrameTypeV24.isHandshake((byte) c.value()))
            .toList());

    sb.append("\n## Protocol 24 commands (`im.redpanda.transport.v24.CommandV24`)\n\n");
    appendCommandV24Table(sb);

    sb.append("\n## Protobuf definitions (`").append(PROTO_DIR).append("`)\n\n");
    appendProtoTable(sb, protoDir);
    return sb.toString();
  }

  private static void appendCommandTable(StringBuilder sb, List<ByteConstant> constants) {
    sb.append("| Constant | Dec | Hex |\n");
    sb.append("| --- | ---: | --- |\n");
    for (ByteConstant c : constants) {
      sb.append("| `")
          .append(c.name())
          .append("` | ")
          .append(c.value())
          .append(" | `")
          .append(String.format(Locale.ROOT, "0x%02X", c.value()))
          .append("` |\n");
    }
  }

  private static void appendCommandV24Table(StringBuilder sb) {
    sb.append("Frames after the handshake. Limit: the largest `length` field, tag included; a\n");
    sb.append(
        "longer frame closes the connection. `N`: node to node, `C>`: light client to node,\n");
    sb.append("`>C`: node to light client. A type from another direction is skipped like an\n");
    sb.append(
        "unknown one and gets the smaller of its limit and the unknown one. Unknown types are\n");
    sb.append("skipped; their limit is ")
        .append(CommandV24.UNKNOWN_MAX_LENGTH)
        .append(". Not on protocol 24: command bytes\n");
    sb.append(
        CommandV24.NOT_ON_PROTOCOL_24.stream()
            .map(String::valueOf)
            .collect(Collectors.joining(", ")));
    sb.append(". They count as unknown types.\n");
    sb.append("A sender does not send a frame above the limit of its type.\n\n");
    sb.append("Types 32 to 39 are the handshake messages: after the handshake they close the\n");
    sb.append(
        "connection and are not skipped (except the one `NEED_BUNDLE` a dialer may still get\n");
    sb.append("before the first traffic frame). `PING`, `PONG`, `REQUEST_PEERLIST` and\n");
    sb.append("`POLICY_REQUEST` have an empty body: a `PING` or `PONG` with a body closes the\n");
    sb.append("connection, the other two are then skipped and counted. Type ")
        .append(CommandV24.NEVER_ASSIGNED)
        .append(String.format(Locale.ROOT, " (`0x%02X`)", CommandV24.NEVER_ASSIGNED))
        .append(" is\n");
    sb.append("never assigned.\n\n");
    sb.append("| Name | Byte | Limit | Directions |\n");
    sb.append("| --- | --- | ---: | --- |\n");
    for (CommandV24 command : CommandV24.values()) {
      sb.append("| `")
          .append(command.name())
          .append("` | ")
          .append(Byte.toUnsignedInt(command.type()))
          .append(String.format(Locale.ROOT, " (`0x%02X`)", Byte.toUnsignedInt(command.type())))
          .append(" | ")
          .append(command.maxLength())
          .append(" | ")
          .append(
              command.directions().stream()
                  .map(WireRegistry::symbol)
                  .collect(Collectors.joining(", ")))
          .append(" |\n");
    }
  }

  private static String symbol(CommandV24.Direction direction) {
    return switch (direction) {
      case NODE -> "N";
      case FROM_CLIENT -> "C>";
      case TO_CLIENT -> ">C";
    };
  }

  private static void appendProtoTable(StringBuilder sb, Path protoDir) throws IOException {
    sb.append("| File | Kind | Name |\n");
    sb.append("| --- | --- | --- |\n");
    for (Path file : protoFiles(protoDir)) {
      for (String[] definition : protoDefinitions(file)) {
        sb.append("| `")
            .append(file.getFileName())
            .append("` | ")
            .append(definition[0])
            .append(" | `")
            .append(definition[1])
            .append("` |\n");
      }
    }
  }

  private static List<Path> protoFiles(Path protoDir) throws IOException {
    try (Stream<Path> files = Files.list(protoDir)) {
      return files
          .filter(p -> p.getFileName().toString().endsWith(".proto"))
          .sorted(Comparator.comparing(p -> p.getFileName().toString()))
          .toList();
    }
  }

  /**
   * Returns the top-level declarations of a .proto file as {@code {kind, name}} pairs, in file
   * order.
   */
  private static List<String[]> protoDefinitions(Path file) throws IOException {
    List<String[]> definitions = new ArrayList<>();
    for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
      Matcher m = PROTO_DEFINITION.matcher(line);
      if (m.find()) {
        definitions.add(new String[] {m.group(1), m.group(2)});
      }
    }
    return definitions;
  }

  /**
   * Reflects the {@code public static final byte} constants of a class, ordered by value (the field
   * order the JVM reports is not specified, the byte values are stable).
   *
   * <p>Throws when two constants share a byte value - that is a protocol bug the registry must not
   * paper over by rendering two innocuous-looking rows.
   *
   * @param isCommand positive selector on top of the modifier/type check. {@link Command} selects
   *     the {@link WireCommand}-marked constants (an unmarked byte there fails {@code
   *     WireRegistryTest}); {@link FlaschenpostV2} selects the {@code CMD_} prefix because it also
   *     carries {@code VERSION} and size constants.
   */
  private static List<ByteConstant> byteConstants(Class<?> owner, Predicate<Field> isCommand) {
    List<ByteConstant> constants = new ArrayList<>();
    for (Field field : owner.getDeclaredFields()) {
      int mods = field.getModifiers();
      if (field.getType() != byte.class
          || !Modifier.isPublic(mods)
          || !Modifier.isStatic(mods)
          || !Modifier.isFinal(mods)
          || !isCommand.test(field)) {
        continue;
      }
      try {
        constants.add(new ByteConstant(field.getName(), Byte.toUnsignedInt(field.getByte(null))));
      } catch (IllegalAccessException e) {
        throw new IllegalStateException(
            "cannot read " + owner.getName() + "." + field.getName(), e);
      }
    }
    constants.sort(Comparator.comparingInt(ByteConstant::value).thenComparing(ByteConstant::name));
    for (int i = 1; i < constants.size(); i++) {
      ByteConstant previous = constants.get(i - 1);
      ByteConstant current = constants.get(i);
      if (previous.value() == current.value()) {
        throw new IllegalStateException(
            "duplicate command byte "
                + current.value()
                + " in "
                + owner.getName()
                + ": "
                + previous.name()
                + " and "
                + current.name());
      }
    }
    return constants;
  }

  /** A single command byte: its constant name and its unsigned value. */
  private record ByteConstant(String name, int value) {}
}
