package im.redpanda.ops;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class SettingsProtocol24Test {

  @Test
  void isOffWhenNotConfigured() {
    assertFalse(Settings.parseProtocol24(null));
    assertFalse(Settings.parseProtocol24(""));
    assertFalse(Settings.parseProtocol24("   "));
  }

  @Test
  void acceptsTrueAndFalseIgnoringCaseAndWhitespace() {
    assertTrue(Settings.parseProtocol24("true"));
    assertTrue(Settings.parseProtocol24(" TRUE \n"));
    assertFalse(Settings.parseProtocol24("false"));
    assertFalse(Settings.parseProtocol24(" False "));
  }

  @Test
  void isOffForAnythingElse() {
    assertFalse(Settings.parseProtocol24("1"));
    assertFalse(Settings.parseProtocol24("yes"));
    assertFalse(Settings.parseProtocol24("on"));
    assertFalse(Settings.parseProtocol24("24"));
    assertFalse(Settings.parseProtocol24("truee"));
  }

  @Test
  void aBlankTestRootIsNotSet() {
    assertEquals(null, Settings.parseTestRoot(null));
    assertEquals(null, Settings.parseTestRoot(""));
    assertEquals(null, Settings.parseTestRoot("  "));
    assertEquals("root.json", Settings.parseTestRoot(" root.json "));
  }
}
