package im.redpanda.routing.way;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.routing.way.WaySim.Shot;
import java.util.List;
import org.junit.jupiter.api.Test;

class WaySimTest {

  @Test
  void packetsArriveInASmallNetWithHiddenNodesAndChurn() {
    WaySim.Config config = new WaySim.Config();
    config.n = 50;
    config.hidden = 0.5;
    WaySim sim = new WaySim(config);
    sim.start();
    sim.run(20 * 60_000);

    List<Shot> shots = sim.load(600, 30 * 60_000);

    assertThat(shots.stream().filter(s -> s.delivered >= 0).count())
        .isGreaterThanOrEqualTo(shots.size() * 99L / 100);
  }
}
