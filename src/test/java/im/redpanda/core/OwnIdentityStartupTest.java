package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.core.importer.ClassFileImporter;
import im.redpanda.App;
import im.redpanda.crypto.identity.BundleCacheSnapshot;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.StoreException;
import im.redpanda.ops.Job;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The identity files and their wiring into the start of the node. */
class OwnIdentityStartupTest {

  private static final long NOW = 1_800_000_000L;
  private static final int PORT = 4711;

  @TempDir File directory;

  private static ServerContext context(boolean protocol24) {
    ServerContext context = new ServerContext();
    context.setPort(PORT);
    context.setProtocol24(protocol24);
    return context;
  }

  private static IdentityState state() {
    return new IdentityState(
        List.of(new byte[] {1, 2, 3}),
        new byte[] {4},
        7,
        List.of(new byte[] {5, 6, 7}),
        List.of(new byte[] {8, 9, 10}),
        null);
  }

  private static String permissions(File file) throws IOException {
    return PosixFilePermissions.toString(Files.getPosixFilePermissions(file.toPath()));
  }

  @Test
  void withTheSwitchOffNothingHappens() {
    ServerContext context = context(false);
    List<Job> jobs = new ArrayList<>();

    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);

    assertThat(jobs).isEmpty();
    assertThat(context.getOwnIdentity()).isNull();
    assertThat(directory.list()).isEmpty();
  }

  @Test
  void anUnreadableFileIsLeftByteForByte() throws Exception {
    File file = new IdentityAnchorFile(directory, PORT).file();
    byte[] garbage =
        "{\"format\":\"redpanda-identity-anchor\",\"version\":2}".getBytes(StandardCharsets.UTF_8);
    Files.write(file.toPath(), garbage);
    ServerContext context = context(true);
    List<Job> jobs = new ArrayList<>();

    OwnIdentityStartup.start(context, directory, () -> NOW, jobs::add);
    // no signing and no new identity: the run only logs, and the next one tries again
    jobs.get(0).run();
    jobs.get(0).run();

    assertThat(context.getOwnIdentity().current()).isEmpty();
    assertThat(Files.readAllBytes(file.toPath())).isEqualTo(garbage);
    assertThat(directory.list()).containsExactly(file.getName());
  }

  @Test
  void theStartOfTheNodeAndOfTheTestNodeUseTheWiring() throws Exception {
    for (Class<?> launcher : new Class<?>[] {App.class, testNodeLauncher()}) {
      assertThat(new ClassFileImporter().importClass(launcher).getMethodCallsFromSelf())
          .as(launcher.getSimpleName())
          .anyMatch(
              call ->
                  call.getTargetOwner().isEquivalentTo(OwnIdentityStartup.class)
                      && call.getName().equals("start"));
    }
  }

  private static Class<?> testNodeLauncher() throws ClassNotFoundException {
    return Class.forName("im.redpanda.testutil.TestNodeLauncher");
  }

  @Test
  void theIdentityFileKeepsTheStateAndIsForItsOwnerOnly() throws Exception {
    IdentityAnchorFile file = new IdentityAnchorFile(directory, PORT);
    assertThat(file.load()).isEmpty();
    // left over from a crash, and wider open than it may be
    File tmp = new File(directory, file.file().getName() + ".tmp");
    Files.writeString(tmp.toPath(), "left over");
    Files.setPosixFilePermissions(tmp.toPath(), PosixFilePermissions.fromString("rw-rw-rw-"));

    file.save(state());

    IdentityState loaded = file.load().orElseThrow();
    assertThat(loaded.seq()).isEqualTo(7);
    assertThat(loaded.powNonce()).containsExactly(4);
    assertThat(loaded.anchorKeys()).containsExactly(new byte[] {1, 2, 3});
    assertThat(loaded.sigKeys()).containsExactly(new byte[] {5, 6, 7});
    assertThat(loaded.kemKeys()).containsExactly(new byte[] {8, 9, 10});
    assertThat(loaded.signedBundle()).isNull();
    assertThat(permissions(file.file())).isEqualTo("rw-------");
    assertThat(directory.list()).containsExactly(file.file().getName());
    assertThat(Files.readString(file.file().toPath()))
        .startsWith("{\"format\":\"redpanda-identity-anchor\",\"version\":1,");
  }

  @Test
  void aDamagedIdentityFileIsAnErrorThatNamesItAndNoContent() throws Exception {
    IdentityAnchorFile file = new IdentityAnchorFile(directory, PORT);
    for (String damaged :
        List.of(
            "",
            "secretsecret",
            "{\"format\":\"redpanda-identity-anchor\",\"version\":1,\"seq\":1}",
            "{\"format\":\"redpanda-identity-anchor\",\"version\":1,\"anchorKeys\":[{}]}")) {
      Files.writeString(file.file().toPath(), damaged);

      assertThatThrownBy(file::load)
          .isInstanceOf(StoreException.class)
          .hasMessageContaining(file.file().getName())
          .hasMessageNotContaining("secretsecret")
          .hasNoCause();
    }
  }

  @Test
  void theCacheFileKeepsItsEntriesAndStartsEmptyIfUnreadable() throws Exception {
    KeyBundleCacheFile file = new KeyBundleCacheFile(directory, PORT);
    assertThat(file.load().entries()).isEmpty();

    file.save(
        new BundleCacheSnapshot(
            List.of(
                new BundleCacheSnapshot.Entry(new byte[] {1}, 2, new byte[] {3}, 4, null),
                new BundleCacheSnapshot.Entry(
                    new byte[] {5}, 6, new byte[] {7}, 8, new byte[] {9}))));

    List<BundleCacheSnapshot.Entry> loaded = file.load().entries();
    assertThat(loaded).extracting(BundleCacheSnapshot.Entry::seq).containsExactly(2L, 6L);
    assertThat(loaded.get(0).signedBundle()).isNull();
    assertThat(loaded.get(1).fingerprint()).containsExactly(5);
    assertThat(loaded.get(1).bundleHash()).containsExactly(7);
    assertThat(loaded.get(1).keepUntil()).isEqualTo(8);
    assertThat(loaded.get(1).signedBundle()).containsExactly(9);
    assertThat(permissions(file.file())).isEqualTo("rw-------");

    Files.writeString(
        file.file().toPath(),
        "{\"format\":\"redpanda-key-bundle-cache\",\"version\":1,\"entries\":[{}]}");
    assertThat(file.load().entries()).isEmpty();
    Files.writeString(file.file().toPath(), "not json");
    assertThat(file.load().entries()).isEmpty();
  }
}
