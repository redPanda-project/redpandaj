package im.redpanda.routing.way;

import static im.redpanda.routing.way.TestIds.id;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import java.util.List;
import org.junit.jupiter.api.Test;

class NextStepTest {

  private final TransitWeights weights = new TransitWeights();
  private final KademliaId own = id(64);
  private final KademliaId target = id(0);
  private final KademliaId near = id(1);
  private final KademliaId farther = id(32);
  private final KademliaId away = id(128);

  private List<KademliaId> candidates(KademliaId from, boolean first) {
    return NextStep.candidates(
        own, target, from, List.of(away, farther, near, target), weights, n -> false, first);
  }

  @Test
  void targetThenNearer() {
    assertThat(candidates(null, true)).containsExactly(target, near, farther);
  }

  @Test
  void theRestOnlyOnTheSecondTryAndNeverTheSender() {
    assertThat(candidates(near, false)).containsExactly(target, farther, away);
  }

  @Test
  void provenOnesComeFirstAmongTheNearer() {
    assertThat(
            NextStep.candidates(
                own, target, null, List.of(near, farther), weights, farther::equals, true))
        .containsExactly(farther, near);
  }

  @Test
  void theRestOnTheFirstTryOnlyWhenThereIsNothingElse() {
    assertThat(NextStep.candidates(own, target, null, List.of(away), weights, n -> false, true))
        .containsExactly(away);
  }

  @Test
  void weightDecidesWithinOneHalving() {
    KademliaId twin = id(33);
    weights.failed(farther);
    assertThat(
            NextStep.candidates(
                own, target, null, List.of(farther, twin), weights, n -> false, true))
        .containsExactly(twin, farther);
  }
}
