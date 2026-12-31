package im.redpanda.routing.way;

import static im.redpanda.routing.way.TestIds.id;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import org.junit.jupiter.api.Test;

class TransitWeightsTest {

  private final TransitWeights weights = new TransitWeights();
  private final KademliaId a = id(1);

  @Test
  void failuresWeighMoreThanArrivalsAndBothAreBounded() {
    weights.failed(a);
    assertThat(weights.get(a)).isEqualTo(5);
    weights.arrived(a);
    assertThat(weights.get(a)).isEqualTo(4);
    for (int i = 0; i < 20; i++) {
      weights.failed(a);
    }
    assertThat(weights.get(a)).isEqualTo(TransitWeights.WORST);
    for (int i = 0; i < 20; i++) {
      weights.arrived(a);
    }
    assertThat(weights.get(a)).isEqualTo(TransitWeights.BEST);
    weights.forget(a);
    assertThat(weights.get(a)).isEqualTo(TransitWeights.START);
  }
}
