package im.redpanda.updater;

import static im.redpanda.updater.UpdateV2Rig.NEW_APK;
import static im.redpanda.updater.UpdateV2Rig.NEW_JAR;
import static im.redpanda.updater.UpdateV2Rig.TS;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.Command;
import im.redpanda.core.LocalSettings;
import im.redpanda.crypto.policy.UpdateStatement.Artifact;
import im.redpanda.updater.UpdateV2Rig.Node;
import im.redpanda.updater.UpdateV2Rig.Wire;
import java.io.File;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One node offers, the other one verifies, requests and installs. */
class UpdateV2ExchangeTest {

  @TempDir File directory;

  @Test
  void jarAndApkGoFromOneNodeToTheNext() throws Exception {
    try (UpdateV2Rig rig = new UpdateV2Rig(directory)) {
      Node a = rig.publisher("a");
      Node b = rig.receiver("b");
      Wire wire = Wire.between(a, b);

      // A asks B for its timestamp; the marker behind the answer makes A offer
      b.receive(wire.atRight(), new byte[] {Command.UPDATE_REQUEST_TIMESTAMP});
      wire.toLeft(); // the answer of B with the marker
      assertThat(wire.toRight()).contains(Command.UPDATE_V2_OFFER); // B verifies and asks
      assertThat(wire.toLeft()).startsWith(Command.UPDATE_V2_REQUEST); // A uploads
      assertThat(wire.toRight()).startsWith(Command.UPDATE_V2_ANSWER); // B installs

      assertThat(b.install).hasBinaryContent(NEW_JAR);
      assertThat(b.apk).hasBinaryContent(NEW_APK);
      assertThat(rig.awaitRestart()).isTrue();

      LocalSettings saved = LocalSettings.load(b.context.getPort());
      assertThat(saved.getUpdateV2().getDigest())
          .isEqualTo(UpdateV2Rig.record(Artifact.NODE_JAR, TS, NEW_JAR).getDigest());
      assertThat(saved.getUpdateV2().getTimestamp()).isEqualTo(TS);
      assertThat(saved.getUpdateAndroidV2().getTimestamp()).isEqualTo(TS);
      // the old fields are what they were
      assertThat(saved.getUpdateTimestamp()).isEqualTo(-1);
      assertThat(saved.getUpdateSignature()).isNull();
      assertThat(saved.getUpdateAndroidTimestamp()).isZero();
      assertThat(saved.getUpdateAndroidSignature()).isNull();
    }
  }
}
