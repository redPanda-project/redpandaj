package im.redpanda.core;

import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

class ServerContextProtocol24Test {

  @Test
  void protocol24IsOffUnlessSet() {
    assertFalse(new ServerContext().isProtocol24());
    assertFalse(ServerContext.buildDefaultServerContext().isProtocol24());
  }
}
