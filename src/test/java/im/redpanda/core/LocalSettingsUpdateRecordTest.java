package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.ops.Settings;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.GroupPrincipal;
import java.nio.file.attribute.UserPrincipal;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Writing a signature record into the settings file keeps whose the file is. */
class LocalSettingsUpdateRecordTest {

  /** Names the settings file of this class; nothing listens on it. */
  private static final int PORT = 29_117;

  private static final UpdateRecord RECORD = new UpdateRecord(1, 2, new byte[64], new byte[] {3});

  private final Path settings = LocalSettings.settingsFile(PORT).toPath();
  private final Path tmp = Path.of(settings + ".tool.tmp");
  private byte[] before;

  @BeforeEach
  void setUp() throws IOException {
    Assumptions.assumeTrue(
        settings.getFileSystem().supportedFileAttributeViews().contains("posix"));
    new File(Settings.SAVE_DIR).mkdirs();
    new LocalSettings().save(PORT);
    before = Files.readAllBytes(settings);
  }

  @AfterEach
  void tearDown() throws IOException {
    Files.deleteIfExists(settings);
  }

  @Test
  void aFileOfAnotherUserIsNotReplaced() throws IOException {
    UserPrincipal other = users("nobody");

    assertThatThrownBy(
            () ->
                LocalSettings.writeRecord(
                    PORT,
                    false,
                    RECORD,
                    new LocalSettings.Ownership() {
                      @Override
                      public UserPrincipal owner(Path file) throws IOException {
                        return file.equals(settings)
                            ? other
                            : LocalSettings.Ownership.super.owner(file);
                      }
                    }))
        .hasMessageContaining("belongs to another user");

    assertThat(settings).hasBinaryContent(before);
    assertThat(tmp).doesNotExist();
  }

  @Test
  void theNewFileGetsTheGroupOfTheOldOne() throws IOException {
    GroupPrincipal other = group("root");
    List<String> given = new ArrayList<>();

    LocalSettings.writeRecord(
        PORT,
        false,
        RECORD,
        new OfGroup(other) {
          @Override
          public void setGroup(Path file, GroupPrincipal group) {
            given.add(file.getFileName() + " " + group.getName());
          }
        });

    assertThat(given).containsExactly(tmp.getFileName() + " root");
    assertThat(LocalSettings.read(PORT).getUpdateV2()).isNotNull();
  }

  /** The real change of the group, to one this user is not a member of. */
  @Test
  void aGroupThatCannotBeKeptLeavesTheFileAsItIs() throws IOException {
    Assumptions.assumeFalse("root".equals(System.getProperty("user.name")));
    GroupPrincipal other = group("root");

    assertThatThrownBy(() -> LocalSettings.writeRecord(PORT, false, RECORD, new OfGroup(other)))
        .hasMessage("the group of the settings file cannot be kept");

    assertThat(settings).hasBinaryContent(before);
    assertThat(tmp).doesNotExist();
  }

  /** Reports {@code group} as the group of the settings file. */
  private class OfGroup implements LocalSettings.Ownership {
    private final GroupPrincipal group;

    OfGroup(GroupPrincipal group) {
      this.group = group;
    }

    @Override
    public GroupPrincipal group(Path file) throws IOException {
      return file.equals(settings) ? group : LocalSettings.Ownership.super.group(file);
    }
  }

  private UserPrincipal users(String name) throws IOException {
    return settings.getFileSystem().getUserPrincipalLookupService().lookupPrincipalByName(name);
  }

  private GroupPrincipal group(String name) throws IOException {
    return settings
        .getFileSystem()
        .getUserPrincipalLookupService()
        .lookupPrincipalByGroupName(name);
  }
}
