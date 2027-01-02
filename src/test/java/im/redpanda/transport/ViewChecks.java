package im.redpanda.transport;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.BitSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * What the records of several servers must not show. The checks know no message format: they search
 * bytes. A list of findings is returned, empty if all holds.
 */
final class ViewChecks {

  enum Kind {
    IN,
    OUT,
    OPENED,
    STORED,
    LOG
  }

  /** Something that passed a server; {@code with} is the other end of the connection, if any. */
  record Seen(String server, Kind kind, String with, byte[] bytes) {}

  /** The shortest content or number that counts. */
  private static final int NUMBER = 12;

  /** Fewer different byte values in {@value #NUMBER} bytes are padding or framing. */
  private static final int DIFFERENT = 6;

  private ViewChecks() {}

  /** No server has something of the mailboxes of two persons, over all its records. */
  static List<String> oneSide(List<Seen> records, Map<String, List<byte[]>> mailboxes) {
    Map<String, Map<String, String>> found = new LinkedHashMap<>();
    mailboxes.forEach(
        (person, ids) -> {
          List<byte[]> forms = ids.stream().flatMap(id -> forms(id).stream()).toList();
          for (Seen seen : records) {
            if (forms.stream().anyMatch(form -> indexOf(seen.bytes(), form, 0) >= 0)) {
              found
                  .computeIfAbsent(seen.server(), server -> new LinkedHashMap<>())
                  .putIfAbsent(person, where(seen));
            }
          }
        });
    return found.entrySet().stream()
        .filter(server -> server.getValue().size() > 1)
        .map(server -> server.getKey() + " has mailboxes of " + server.getValue())
        .toList();
  }

  /**
   * No bytes are at two servers which did not hand them to each other, and a server which opens
   * layers sends nothing on to one side that it got from another. {@code allowed} is the same
   * everywhere by nature.
   */
  static List<String> sameBytes(List<Seen> records, List<byte[]> allowed) {
    Map<ByteBuffer, List<Seen>> numbers = new LinkedHashMap<>();
    for (Seen seen : records) {
      byte[] bytes = seen.bytes();
      boolean[] known = new boolean[bytes.length];
      for (byte[] one : allowed) {
        for (int at = indexOf(bytes, one, 0); at >= 0; at = indexOf(bytes, one, at + 1)) {
          Arrays.fill(known, at, at + one.length, true);
        }
      }
      int open = 0;
      for (int i = 0; i < bytes.length; i++) {
        open = known[i] ? 0 : open + 1;
        if (open >= NUMBER && different(bytes, i + 1 - NUMBER) >= DIFFERENT) {
          ByteBuffer number = ByteBuffer.wrap(bytes, i + 1 - NUMBER, NUMBER);
          numbers.computeIfAbsent(number, key -> new ArrayList<>()).add(seen);
        }
      }
    }
    Set<String> openers = new TreeSet<>();
    records.stream().filter(s -> s.kind() == Kind.OPENED).forEach(s -> openers.add(s.server()));
    Map<String, String> findings = new LinkedHashMap<>();
    numbers.forEach(
        (number, holders) -> {
          for (Seen one : holders) {
            for (Seen other : holders) {
              String pair = one.server() + " and " + other.server();
              if (one.server().compareTo(other.server()) < 0
                  && !findings.containsKey(pair)
                  && holders.stream().noneMatch(h -> between(h, one.server(), other.server()))) {
                findings.put(
                    pair,
                    pair
                        + " hold the same bytes: "
                        + where(one)
                        + ", "
                        + where(other)
                        + hex(number));
              }
              if (one.server().equals(other.server())
                  && openers.contains(one.server())
                  && one.kind() == Kind.IN
                  && other.kind() == Kind.OUT
                  && !one.with().equals(other.with())) {
                findings.putIfAbsent(
                    one.server(),
                    one.server() + " sends on: " + where(one) + ", " + where(other) + hex(number));
              }
            }
          }
        });
    return List.copyOf(findings.values());
  }

  /** No mailbox has more items than before. */
  static List<String> secondItem(Map<String, Integer> before, Map<String, Integer> after) {
    return after.entrySet().stream()
        .filter(box -> box.getValue() > before.getOrDefault(box.getKey(), 0))
        .map(box -> "a second item in the mailbox of " + box.getKey())
        .toList();
  }

  private static boolean between(Seen seen, String one, String other) {
    return seen.server().equals(one) && other.equals(seen.with())
        || seen.server().equals(other) && one.equals(seen.with());
  }

  private static String where(Seen seen) {
    return seen.kind() + (seen.with() == null ? "" : " " + seen.with()) + " at " + seen.server();
  }

  private static String hex(ByteBuffer number) {
    byte[] bytes = new byte[number.remaining()];
    number.duplicate().get(bytes);
    return " (" + HexFormat.of().formatHex(bytes) + ")";
  }

  private static int different(byte[] bytes, int from) {
    BitSet values = new BitSet(256);
    for (int i = from; i < from + NUMBER; i++) {
      values.set(bytes[i] & 0xFF);
    }
    return values.cardinality();
  }

  /** The bytes as they are, in hex, and in base64 at each of its three alignments. */
  private static List<byte[]> forms(byte[] id) {
    List<String> texts = new ArrayList<>();
    texts.add(HexFormat.of().formatHex(id));
    texts.add(HexFormat.of().withUpperCase().formatHex(id));
    for (int shift = 0; shift < 3; shift++) {
      byte[] shifted = new byte[shift + id.length];
      System.arraycopy(id, 0, shifted, shift, id.length);
      String text = Base64.getEncoder().encodeToString(shifted);
      texts.add(text.substring((shift * 8 + 5) / 6, shifted.length * 8 / 6));
    }
    List<byte[]> forms = new ArrayList<>();
    forms.add(id);
    texts.forEach(text -> forms.add(text.getBytes(StandardCharsets.US_ASCII)));
    return forms;
  }

  private static int indexOf(byte[] bytes, byte[] part, int from) {
    for (int i = from; i + part.length <= bytes.length; i++) {
      if (Arrays.equals(bytes, i, i + part.length, part, 0, part.length)) {
        return i;
      }
    }
    return -1;
  }
}
