package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import im.redpanda.core.PolicyTestSupport.LogCapture;
import im.redpanda.crypto.policy.PolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PolicyFileTest {

  private static final byte[] POLICY = {1, 2, 3, 4};

  @TempDir File directory;

  private PolicyFile store() {
    return new PolicyFile(directory, 4711);
  }

  @Test
  void whatIsSavedIsLoadedAgainAndOnlyTheOwnerMayReadIt() throws Exception {
    assertThat(store().load()).isEmpty();
    assertThat(directory.list()).isEmpty();

    store().save(POLICY);

    assertThat(store().load()).hasValueSatisfying(b -> assertThat(b).isEqualTo(POLICY));
    File file = new File(directory, "cryptoPolicy4711.json");
    assertThat(store().file()).isEqualTo(file);
    assertThat(Files.readString(file.toPath()))
        .contains("\"format\":\"redpanda-crypto-policy\"", "\"version\":1", "\"signedPolicy\"");
    assertThat(PosixFilePermissions.toString(Files.getPosixFilePermissions(file.toPath())))
        .isEqualTo("rw-------");
    assertThat(directory.list()).containsExactly(file.getName());
  }

  @Test
  void aMissingDirectoryIsCreated() throws Exception {
    PolicyFile store = new PolicyFile(new File(directory, "data"), 4711);
    assertThat(store.load()).isEmpty();
    store.save(POLICY);
    assertThat(store.load()).isPresent();
  }

  @Test
  void contentThatCannotBeUnderstoodIsNoBytesAndStays() throws Exception {
    File file = store().file();
    String header = "{\"format\":\"redpanda-crypto-policy\",\"version\":1";
    for (String content :
        List.of(
            "",
            "not json",
            "[]",
            "{}",
            "{\"format\":\"something-else\",\"version\":1,\"signedPolicy\":\"AQ==\"}",
            header + "}",
            header + ",\"signedPolicy\":null}",
            header + ",\"signedPolicy\":{}}",
            header + ",\"signedPolicy\":\"not base64!\"}")) {
      Files.writeString(file.toPath(), content);

      assertThat(store().load()).as(content).hasValueSatisfying(b -> assertThat(b).isEmpty());

      assertThat(Files.readString(file.toPath())).isEqualTo(content);
    }
  }

  @Test
  void thePolicyOfAnotherVersionOfTheFileIsStillHandedOver() throws Exception {
    Files.writeString(
        store().file().toPath(),
        "{\"format\":\"redpanda-crypto-policy\",\"version\":2,\"signedPolicy\":\"AQ==\"}");
    assertThat(store().load()).hasValueSatisfying(b -> assertThat(b).containsExactly(1));
  }

  @Test
  void aPipeInPlaceOfTheFileIsAnErrorAndDoesNotBlock() throws Exception {
    Process mkfifo = new ProcessBuilder("mkfifo", store().file().getPath()).start();
    assumeThat(mkfifo.waitFor()).isZero();
    assertTimeoutPreemptively(
        Duration.ofSeconds(5),
        () -> assertThatThrownBy(() -> store().load()).isInstanceOf(PolicyStoreException.class));
  }

  @Test
  void everyCauseIsWarnedAboutOnceWhileWritingFails() throws Exception {
    Files.writeString(store().file().toPath(), "not json");
    // a directory with a file in it in the place of the temporary file: writing fails
    File tmp = new File(directory, "cryptoPolicy4711.json.tmp");
    assertThat(tmp.mkdir()).isTrue();
    Files.writeString(new File(tmp, "x").toPath(), "x");
    PolicyFile store = store();
    try (LogCapture log = new LogCapture(PolicyFile.class)) {
      for (int i = 0; i < 20; i++) {
        assertThat(store.load()).isPresent();
        assertThatThrownBy(() -> store.save(POLICY)).isInstanceOf(PolicyStoreException.class);
      }
      assertThat(log.at(Level.WARN)).hasSize(2);
    }
  }

  @Test
  void aPolicyBeyondTheLimitsOfThisBuildIsStillHandedOver() throws Exception {
    byte[] large = new byte[PolicyStore.MAX_STORED_BYTES];
    store().save(large);
    assertThat(store().load()).hasValueSatisfying(b -> assertThat(b).isEqualTo(large));

    store().save(new byte[2 * PolicyStore.MAX_STORED_BYTES]);
    assertThat(store().load()).hasValueSatisfying(b -> assertThat(b).isEmpty());
    assertThat(store().file()).exists();
  }

  @Test
  void theCauseOfAFailureIsLoggedOnceUntilItIsGone() throws Exception {
    PolicyFile store = store();
    assertThat(store.file().mkdir()).isTrue();
    try (LogCapture log = new LogCapture(PolicyFile.class)) {
      assertThatThrownBy(store::load).isInstanceOf(PolicyStoreException.class);
      assertThatThrownBy(() -> store.save(POLICY)).isInstanceOf(PolicyStoreException.class);
      assertThat(log.at(Level.WARN)).hasSize(2);
      assertThat(log.at(Level.WARN).get(0)).contains("not a regular file");
      assertThat(log.at(Level.WARN).get(1)).contains("cannot write", "Exception");

      assertThat(store.file().delete()).isTrue();
      store.save(POLICY);
      store.load();
      log.lines.clear();
      assertThat(store.file().delete()).isTrue();
      assertThat(store.file().mkdir()).isTrue();
      assertThatThrownBy(store::load).isInstanceOf(PolicyStoreException.class);
      assertThat(log.at(Level.WARN)).hasSize(1);
    }
  }

  @Test
  void aFailureThatComesBackAfterARecoveryIsLoggedAgain() throws Exception {
    PolicyFile store = store();
    File file = store.file();
    try (LogCapture log = new LogCapture(PolicyFile.class)) {
      Files.writeString(file.toPath(), "not json");
      store.load();
      // recovered by a save that is read back
      store.save(POLICY);
      store.load();
      Files.writeString(file.toPath(), "not json");
      store.load();
      assertThat(log.at(Level.WARN)).hasSize(2);
      // recovered by the file being gone
      assertThat(file.delete()).isTrue();
      store.load();
      Files.writeString(file.toPath(), "not json");
      store.load();
      assertThat(log.at(Level.WARN)).hasSize(3);

      log.lines.clear();
      assertThat(file.delete()).isTrue();
      assertThat(file.mkdir()).isTrue();
      assertThatThrownBy(() -> store.save(POLICY)).isInstanceOf(PolicyStoreException.class);
      assertThat(file.delete()).isTrue();
      store.save(POLICY);
      assertThat(file.delete()).isTrue();
      assertThat(file.mkdir()).isTrue();
      assertThatThrownBy(() -> store.save(POLICY)).isInstanceOf(PolicyStoreException.class);
      assertThat(log.at(Level.WARN)).hasSize(2);
    }
  }

  @Test
  void aLeftOverTemporaryFileIsNeitherReadNorInTheWay() throws Exception {
    File tmp = new File(directory, "cryptoPolicy4711.json.tmp");
    Files.writeString(tmp.toPath(), "half written");
    assertThat(store().load()).isEmpty();

    store().save(POLICY);

    assertThat(store().load()).isPresent();
    assertThat(tmp).doesNotExist();
  }

  @Test
  void aSymbolicLinkIsAnErrorWhetherOrNotItsTargetExists() throws Exception {
    File target = new File(directory, "target");
    File file = store().file();
    Files.createSymbolicLink(file.toPath(), target.toPath());
    assertThatThrownBy(() -> store().load()).isInstanceOf(PolicyStoreException.class);
    assertThatThrownBy(() -> store().save(POLICY)).isInstanceOf(PolicyStoreException.class);

    Files.writeString(target.toPath(), "content");
    assertThatThrownBy(() -> store().load()).isInstanceOf(PolicyStoreException.class);
    assertThatThrownBy(() -> store().save(POLICY)).isInstanceOf(PolicyStoreException.class);
    assertThat(Files.readString(target.toPath())).isEqualTo("content");
    assertThat(Files.isSymbolicLink(file.toPath())).isTrue();
  }

  @Test
  void aReadErrorIsNotAnEmptyStore() {
    assertThat(store().file().mkdir()).isTrue();
    assertThatThrownBy(() -> store().load()).isInstanceOf(PolicyStoreException.class);
  }

  @Test
  void aDirectoryThatCannotBeLookedIntoIsNotAnEmptyStore() throws IOException {
    File locked = new File(directory, "locked");
    assertThat(locked.mkdir()).isTrue();
    Files.writeString(
        new File(locked, "cryptoPolicy4711.json").toPath(), "x", StandardCharsets.UTF_8);
    Files.setPosixFilePermissions(locked.toPath(), PosixFilePermissions.fromString("---------"));
    try {
      // root ignores the permissions
      assumeThat(locked.canExecute()).isFalse();
      PolicyFile store = new PolicyFile(locked, 4711);
      assertThatThrownBy(store::load).isInstanceOf(PolicyStoreException.class);
      assertThatThrownBy(() -> store.save(POLICY)).isInstanceOf(PolicyStoreException.class);
    } finally {
      Files.setPosixFilePermissions(locked.toPath(), PosixFilePermissions.fromString("rwx------"));
    }
  }
}
