package im.redpanda.transport.v24;

import static im.redpanda.transport.v24.HandshakeVectors.hex;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.protobuf.InvalidProtocolBufferException;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.policy.NegotiatedSuite;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.proto.ServerHello;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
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
    assertThat(cases).hasSize(15);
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
            int opened = end.traffic.size();
            end.feed(HandshakeFlowVectors.wireOf(vector, frame));
            if (frame.has("received")) {
              // a held frame is taken and not opened yet
              assertThat(end.link == null && end.traffic.size() == opened)
                  .as("%s, %s holds", name, role)
                  .isEqualTo(frame.has("held"));
            }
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
        if (vector.has("suite")) {
          assertKeys(vector, side, end, dialer);
        }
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
      HandshakeFlowVectors.Side side = HandshakeFlowVectors.side(vector, dialer);
      Handshakes.End end = new Handshakes.End(name, side.handshake);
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
      assertThat(side.policy.current().epoch())
          .as(name)
          .isEqualTo(failing.get("policyEpochAfter").getAsLong());
    }
  }

  @Test
  void everyChangedFrameOfGoesOnIsTaken() {
    JsonObject file = file();
    for (var element : file.getAsJsonArray("goesOn")) {
      JsonObject entry = element.getAsJsonObject();
      String name = entry.get("name").getAsString();
      JsonObject vector =
          file.getAsJsonArray("cases").get(entry.get("case").getAsInt()).getAsJsonObject();
      boolean dialer = entry.get("receiver").getAsString().equals("dialer");
      HandshakeFlowVectors.Side side = HandshakeFlowVectors.side(vector, dialer);
      Handshakes.End end = new Handshakes.End(name, side.handshake);
      end.start();
      JsonArray frames = vector.getAsJsonArray("frames");
      for (int i = 0; i < entry.get("at").getAsInt(); i++) {
        JsonObject frame = frames.get(i).getAsJsonObject();
        if (incoming(frame, dialer)) {
          end.feed(HandshakeFlowVectors.wireOf(vector, frame));
        }
      }
      for (var frame : entry.getAsJsonArray("frames")) {
        end.feed(HandshakeFlowVectors.wireOf(vector, frame.getAsJsonObject()));
      }

      assertThat(end.failure).as(name).isNull();
      assertThat(HandshakeFlowVectors.state(end))
          .as(name)
          .isEqualTo(entry.get("state").getAsString());
      assertThat(side.policy.current().epoch())
          .as(name)
          .isEqualTo(entry.get("policyEpoch").getAsLong());
    }
  }

  /**
   * The secret, suite, transcript hashes and keys of the file against those of the side: the hashes
   * and the keys recomputed from the stored frames, and compared with what the side holds.
   */
  private static void assertKeys(
      JsonObject vector, HandshakeFlowVectors.Side side, Handshakes.End end, boolean dialer) {
    String name = vector.get("name").getAsString() + (dialer ? ", dialer" : ", acceptor");
    assertThat(side.secret).as(name).isEqualTo(hex(vector, "kemSharedSecret"));
    NegotiatedSuite suite = (NegotiatedSuite) field(side.handshake, "suite");
    assertThat(String.format("%04x", CryptoProtoCodec.wireValue(suite.suite().id())))
        .as(name)
        .isEqualTo(vector.get("suite").getAsString());

    Kdf kdf = suite.suite().kdf();
    JsonArray frames = vector.getAsJsonArray("frames");
    TranscriptV24 transcript = new TranscriptV24();
    KeyScheduleV24 schedule = null;
    for (var element : vector.getAsJsonArray("transcriptHashes")) {
      JsonObject entry = element.getAsJsonObject();
      JsonObject frame = frames.get(entry.get("through").getAsInt()).getAsJsonObject();
      byte type = HandshakeFlowVectors.wireOf(vector, frame)[0];
      byte[] body = HandshakeFlowVectors.plaintextOf(frame);
      boolean serverHello = type == FrameTypeV24.SERVER_HELLO;
      if (serverHello && isRetry(body)) {
        transcript.retry(kdf);
      }
      transcript.append(type, body);
      assertThat(transcript.hash(kdf)).as(name).isEqualTo(hex(entry, "th"));
      if (serverHello && !isRetry(body)) {
        schedule = new KeyScheduleV24(suite, side.secret.clone(), transcript.hash(kdf));
      }
    }
    // the side's own transcript ends where that of the file ends
    assertThat(((TranscriptV24) field(side.handshake, "transcript")).bytes())
        .as(name)
        .isEqualTo(transcript.bytes());

    JsonObject keys = vector.getAsJsonObject("keys");
    KeyScheduleV24.Traffic traffic = schedule.traffic(transcript.hash(kdf));
    assertKey(name, keys, "clientHandshake", schedule.clientHandshake());
    assertKey(name, keys, "serverHandshake", schedule.serverHandshake());
    assertKey(name, keys, "clientTraffic", traffic.client());
    assertKey(name, keys, "serverTraffic", traffic.server());
    assertKey(name, keys, dialer ? "clientTraffic" : "serverTraffic", field(end.link, "send"));
    assertKey(name, keys, dialer ? "serverTraffic" : "clientTraffic", field(end.link, "receive"));
    byte[] message = kdf.hash(new byte[0]);
    assertThat(hmac(hex(keys, "serverFinishedKey"), message))
        .as(name)
        .isEqualTo(schedule.serverFinished(message));
    assertThat(hmac(hex(keys, "clientFinishedKey"), message))
        .as(name)
        .isEqualTo(schedule.clientFinished(message));
  }

  private static void assertKey(String name, JsonObject keys, String which, Object key) {
    JsonObject entry = keys.getAsJsonObject(which);
    assertThat(((RecordKeyV24) key).key()).as("%s, %s", name, which).isEqualTo(hex(entry, "key"));
    assertThat(((RecordKeyV24) key).iv()).as("%s, %s", name, which).isEqualTo(hex(entry, "iv"));
  }

  private static boolean isRetry(byte[] serverHello) {
    try {
      return ServerHello.parseFrom(serverHello).getRetry();
    } catch (InvalidProtocolBufferException e) {
      throw new IllegalStateException(e);
    }
  }

  private static Object field(Object of, String name) {
    try {
      var field = of.getClass().getDeclaredField(name);
      field.setAccessible(true);
      return field.get(of);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static byte[] hmac(byte[] key, byte[] message) {
    try {
      Mac mac = Mac.getInstance("HmacSHA512");
      mac.init(new SecretKeySpec(key, "HmacSHA512"));
      return mac.doFinal(message);
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException(e);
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
