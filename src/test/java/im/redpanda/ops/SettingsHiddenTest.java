package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class SettingsHiddenTest {

  @Test
  void onlyOneAndTrueHideTheNode() {
    assertThat(Settings.parseHidden("1")).isTrue();
    assertThat(Settings.parseHidden(" TRUE ")).isTrue();
    for (String off : new String[] {null, "", " ", "0", "false", "yes", "2"}) {
      assertThat(Settings.parseHidden(off)).as("%s", off).isFalse();
    }
  }
}
