package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.HandshakeVectors.hex;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@code crypto-vectors/handshake-v24.json}: the generator run in memory must reproduce the
 * committed file, a receiving handshake must take its frames and answer with them, and every
 * must-fail case must end as stated. With {@code -Dcrypto.vectors.write=true} the file is rewritten
 * instead of compared.
 */
class HandshakeVectorsTest {

  private static final Path SOURCE =
      Path.of("src", "test", "resources", "crypto-vectors", HandshakeVectors.FILE);

  @Test
  void theCommittedFileMatchesTheGenerator() throws GeneralSecurityException, IOException {
    String generated = HandshakeVectors.generate();

    if (Boolean.getBoolean("crypto.vectors.write")) {
      Files.writeString(SOURCE, generated);
    } else {
      assertThat(HandshakeVectors.resource(HandshakeVectors.FILE))
          .as("drifted from its generator; see crypto-vectors/README.md")
          .isEqualTo(generated);
    }
  }

  @Test
  void eachSideTakesTheStoredFramesAndSendsItsOwn() {
    JsonArray cases = file().getAsJsonArray("cases");
    assertThat(cases).hasSize(6);
    for (var element : cases) {
      JsonObject vector = element.getAsJsonObject();
      for (boolean dialer : new boolean[] {true, false}) {
        // a side cannot replay a case in which its own messages carry a field it does not know
        if (vector.has("unknownFieldsFrom")
            && vector
                .get("unknownFieldsFrom")
                .getAsString()
                .equals(dialer ? "dialer" : "acceptor")) {
          continue;
        }
        Handshakes.End end = started(vector, dialer);
        List<String> received = new ArrayList<>();
        for (var frameElement : vector.getAsJsonArray("frames")) {
          JsonObject frame = frameElement.getAsJsonObject();
          if (incoming(frame, dialer)) {
            end.feed(hex(frame, "wire"));
            assertThat(end.failure).isNull();
            if (frame.has("received")) {
              received.add(frame.get("received").getAsString());
            }
          } else if (frame.has("received")) {
            byte type = hex(frame, "typeByte")[0];
            assertThat(seal(end, type, hex(frame, "body"))).isEqualTo(hex(frame, "wire"));
          } else {
            assertThat(end.outbox.remove(0)).isEqualTo(hex(frame, "wire"));
          }
        }
        assertThat(end.outbox).isEmpty();
        assertThat(end.traffic).extracting(Enum::name).containsExactlyElementsOf(received);
        assertThat(end.link.skipped()).isOne();
        var peer = vector.getAsJsonObject("authenticatedPeer").get(dialer ? "dialer" : "acceptor");
        assertThat(end.link.peer().isPresent()).isEqualTo(!peer.isJsonNull());
        end.link
            .peer()
            .ifPresent(
                fingerprint ->
                    assertThat(fingerprint.bytes())
                        .isEqualTo(HexFormat.of().parseHex(peer.getAsString())));
      }
    }
  }

  @Test
  void everyMustFailCaseEndsAsStated() {
    JsonObject file = file();
    for (var element : file.getAsJsonArray("mustFail")) {
      JsonObject failing = element.getAsJsonObject();
      String name = failing.get("name").getAsString();
      JsonObject vector =
          file.getAsJsonArray("cases").get(failing.get("case").getAsInt()).getAsJsonObject();
      boolean dialer = failing.get("receiver").getAsString().equals("dialer");
      Handshakes.End end = started(vector, dialer);
      JsonArray frames = vector.getAsJsonArray("frames");
      for (int i = 0; i < failing.get("at").getAsInt(); i++) {
        JsonObject frame = frames.get(i).getAsJsonObject();
        if (incoming(frame, dialer)) {
          end.feed(hex(frame, "wire"));
        }
      }
      assertThat(end.failure).as(name).isNull();

      JsonArray replacements = failing.getAsJsonArray("frames");
      boolean needBundleTaken = false;
      for (int i = 0; i < replacements.size() - 1; i++) {
        byte[] wire = HandshakeVectors.replacement(vector, replacements.get(i).getAsJsonObject());
        needBundleTaken |= wire[0] == FrameTypeV24.NEED_BUNDLE;
        end.feed(wire);
        assertThat(end.failure).as(name).isNull();
      }
      assertState(name, end, failing.get("state").getAsString(), needBundleTaken);
      byte[] last =
          HandshakeVectors.replacement(
              vector, replacements.get(replacements.size() - 1).getAsJsonObject());
      assertThat(HandshakeVectors.typeName(last[0]))
          .as(name)
          .isEqualTo(failing.get("message").getAsString());
      List<byte[]> before = List.copyOf(end.outbox);
      end.feed(last);

      assertThat(end.failure)
          .as(name)
          .isEqualTo(HandshakeFailureV24.valueOf(failing.get("expect").getAsString()));
      // nothing more is sent: the failing frame added nothing to what was waiting
      assertThat(end.unsent).as(name).containsExactlyElementsOf(before);
    }
  }

  private static void assertState(
      String name, Handshakes.End end, String state, boolean needBundleTaken) {
    if (state.equals("DONE")) {
      assertThat(end.link).as(name).isNotNull();
      assertThat(end.link.accepts(FrameTypeV24.PING)).as(name).isTrue();
      assertThat(end.link.accepts(FrameTypeV24.CLIENT_HELLO)).as(name).isFalse();
      return;
    }
    assertThat(end.link).as(name).isNull();
    List<Byte> types =
        switch (state) {
          case "WAIT_CLIENT_HELLO" -> List.of(FrameTypeV24.CLIENT_HELLO);
          case "WAIT_SERVER_HELLO" -> List.of(FrameTypeV24.SERVER_HELLO, FrameTypeV24.ALERT);
          case "WAIT_IDENTITY" -> List.of(FrameTypeV24.IDENTITY);
          case "WAIT_VERIFY" -> List.of(FrameTypeV24.VERIFY);
          case "WAIT_FINISHED" -> List.of(FrameTypeV24.FINISHED);
          case "WAIT_CLIENT" -> null;
          default -> throw new AssertionError(state);
        };
    if (types == null) {
      // NeedBundle, and the Identity of a node or the Finished of a light client
      assertThat(end.handshake.accepts(FrameTypeV24.NEED_BUNDLE))
          .as(name)
          .isEqualTo(!needBundleTaken);
      assertThat(
              end.handshake.accepts(FrameTypeV24.IDENTITY)
                  ^ end.handshake.accepts(FrameTypeV24.FINISHED))
          .as(name)
          .isTrue();
      return;
    }
    for (int type = 0; type < 256; type++) {
      assertThat(end.handshake.accepts((byte) type))
          .as("%s: type %s", name, type)
          .isEqualTo(types.contains((byte) type));
    }
  }

  private static byte[] seal(Handshakes.End end, byte type, byte[] body) {
    try {
      return end.link.seal(type, Arrays.copyOf(body, body.length));
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Handshakes.End started(JsonObject vector, boolean dialer) {
    Handshakes.End end =
        new Handshakes.End(dialer ? "dialer" : "acceptor", HandshakeVectors.side(vector, dialer));
    end.start();
    return end;
  }

  private static boolean incoming(JsonObject frame, boolean dialer) {
    return frame.get("direction").getAsString().startsWith("dialer") != dialer;
  }

  private static JsonObject file() {
    return HandshakeVectors.parse(HandshakeVectors.FILE);
  }
}
