package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** When DHT searches and stores may use a connection. */
class PeerIntegrationTest {

  @Test
  void theFirstCallAfterTwoSecondsAlreadyReportsIntegrated() {
    Peer peer = connectedFor(3_000);

    assertThat(peer.isIntegrated()).isTrue();
    assertThat(peer.isIntegrated()).isTrue();
  }

  @Test
  void aFreshConnectionIsNotYetIntegrated() {
    assertThat(connectedFor(500).isIntegrated()).isFalse();
  }

  @Test
  void aPeerWithoutAConnectionIsNotIntegrated() {
    assertThat(new Peer("127.0.0.1", 0).isIntegrated()).isFalse();
  }

  @Test
  void aLightClientIsNeverIntegrated() {
    Peer peer = connectedFor(60_000);
    peer.setLightClient(true);

    assertThat(peer.isIntegrated()).isFalse();
  }

  @Test
  void theDelayStartsAgainAfterAReconnect() {
    Peer peer = connectedFor(3_000);
    assertThat(peer.isIntegrated()).isTrue();

    peer.disconnect("test");
    assertThat(peer.isIntegrated()).isFalse();

    peer.connectedSince = System.currentTimeMillis();
    assertThat(peer.isIntegrated()).isFalse();
  }

  private static Peer connectedFor(long millis) {
    Peer peer = new Peer("127.0.0.1", 0);
    peer.connectedSince = System.currentTimeMillis() - millis;
    return peer;
  }
}
