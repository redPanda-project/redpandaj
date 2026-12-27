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
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * {@code crypto-vectors/handshake-v24-flows.json}: the generator run in memory must reproduce the
 * committed file, each side alone must take the stored frames and answer with exactly the stored
 * ones, and every must-fail case must end as stated. With {@code -Dcrypto.vectors.write=true} the
 * file is rewritten instead of compared.
 */
class HandshakeFlowVectorsTest {

  private static final Path SOURCE =
      Path.of("src", "test", "resources", "crypto-vectors", HandshakeFlowVectors.FILE);

  @Test
  void theCommittedFileMatchesTheGenerator() throws GeneralSecurityException, IOException {
    String generated = HandshakeFlowVectors.generate();

    if (Boolean.getBoolean("crypto.vectors.write")) {
      Files.writeString(SOURCE, generated);
    } else {
      assertThat(HandshakeVectors.resource(HandshakeFlowVectors.FILE))
          .as("drifted from its generator; see crypto-vectors/README.md")
          .isEqualTo(generated);
    }
  }

  @Test
  void eachSideTakesTheStoredFramesAndSendsItsOwn() {
    JsonArray cases = file().getAsJsonArray("cases");
    assertThat(cases).hasSize(13);
    for (var element : cases) {
      JsonObject vector = element.getAsJsonObject();
      String name = vector.get("name").getAsString();
      for (boolean dialer : new boolean[] {true, false}) {
        String role = dialer ? "dialer" : "acceptor";
        HandshakeFlowVectors.Side side = HandshakeFlowVectors.side(vector, dialer);
        Handshakes.End end = new Handshakes.End(role, side.handshake);
        end.start();
        List<String> received = new ArrayList<>();
        for (var frameElement : vector.getAsJsonArray("frames")) {
          JsonObject frame = frameElement.getAsJsonObject();
          if (incoming(frame, dialer)) {
            end.feed(HandshakeFlowVectors.wireOf(vector, frame));
            if (end.failure != null) {
              // only the failure the case ends with
              assertThat(end.failure.name())
                  .as("%s, %s takes %s", name, role, frame.get("type").getAsString())
                  .isEqualTo(vector.getAsJsonObject("end").get(role).getAsString());
            }
            if (frame.has("received")) {
              received.add(frame.get("received").getAsString());
            }
          } else if (frame.has("received")) {
            byte[] wire = HandshakeFlowVectors.wireOf(vector, frame);
            byte[] body = HandshakeFlowVectors.plaintextOf(frame);
            assertThat(seal(end, wire[0], body)).as(name).isEqualTo(wire);
          } else {
            assertThat(end.outbox).as(name).isNotEmpty();
            assertThat(end.outbox.remove(0))
                .as(name)
                .isEqualTo(HandshakeFlowVectors.wireOf(vector, frame));
          }
        }
        assertThat(end.outbox).as(name).isEmpty();
        assertThat(HandshakeFlowVectors.state(end))
            .as(name)
            .isEqualTo(vector.getAsJsonObject("end").get(role).getAsString());
        assertThat(side.policy.current().epoch())
            .as(name)
            .isEqualTo(vector.getAsJsonObject("policyEpochAfter").get(role).getAsLong());
        assertThat(end.traffic)
            .extracting(Enum::name)
            .filteredOn(kind -> !kind.equals("NEED_BUNDLE"))
            .as(name)
            .containsExactlyElementsOf(received);
        if (vector.has("authenticatedPeer")) {
          var peer = vector.getAsJsonObject("authenticatedPeer").get(role);
          assertThat(end.link.peer().map(f -> HexFormat.of().formatHex(f.bytes())).orElse(null))
              .as(name)
              .isEqualTo(peer.isJsonNull() ? null : peer.getAsString());
        }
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
      Handshakes.End end =
          new Handshakes.End(name, HandshakeFlowVectors.side(vector, dialer).handshake);
      end.start();
      JsonArray frames = vector.getAsJsonArray("frames");
      for (int i = 0; i < failing.get("at").getAsInt(); i++) {
        JsonObject frame = frames.get(i).getAsJsonObject();
        if (incoming(frame, dialer)) {
          end.feed(HandshakeFlowVectors.wireOf(vector, frame));
        }
      }
      assertThat(end.failure).as(name).isNull();

      JsonArray replacements = failing.getAsJsonArray("frames");
      for (int i = 0; i < replacements.size() - 1; i++) {
        end.feed(HandshakeFlowVectors.wireOf(vector, replacements.get(i).getAsJsonObject()));
        assertThat(end.failure).as(name).isNull();
      }
      assertThat(HandshakeFlowVectors.state(end))
          .as(name)
          .isEqualTo(failing.get("state").getAsString());
      List<byte[]> before = List.copyOf(end.outbox);
      end.feed(
          HandshakeFlowVectors.wireOf(
              vector, replacements.get(replacements.size() - 1).getAsJsonObject()));

      assertThat(end.failure)
          .as(name)
          .isEqualTo(HandshakeFailureV24.valueOf(failing.get("expect").getAsString()));
      // nothing more is sent: the failing frame added nothing to what was waiting
      assertThat(end.unsent).as(name).containsExactlyElementsOf(before);
    }
  }

  @Test
  void theReferencedBytesAreNotCopiedIntoTheFile() {
    String text = HandshakeVectors.resource(HandshakeFlowVectors.FILE);
    var policies = HandshakeVectors.parse("policy.json").getAsJsonArray("policies");
    for (var policy : policies) {
      byte[] signed = hex(policy.getAsJsonObject(), "signedPolicy");
      assertThat(text).doesNotContain(HexFormat.of().formatHex(signed, 0, 200));
    }
    assertThat(text.length()).isLessThan(1 << 20);
  }

  private static byte[] seal(Handshakes.End end, byte type, byte[] body) {
    try {
      return end.link.seal(type, body);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
    }
  }

  private static boolean incoming(JsonObject frame, boolean dialer) {
    return frame.get("direction").getAsString().startsWith("dialer") != dialer;
  }

  private static JsonObject file() {
    return HandshakeVectors.parse(HandshakeFlowVectors.FILE);
  }
}
