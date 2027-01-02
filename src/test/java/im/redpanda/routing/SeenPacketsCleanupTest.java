package im.redpanda.routing;

import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.core.ServerContext;
import java.lang.reflect.Field;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SeenPacketsCleanupTest {

  @Test
  void theCleanJobRemovesExpiredEntriesOfTheNodesOwnMemory() throws Exception {
    ServerContext context = ServerContext.buildDefaultServerContext();
    SeenPackets seen = context.getSeenPackets();
    seen.putPacket(1);
    seen.putLayer(new byte[] {1});
    age(seen, "packets");
    age(seen, "layers");

    new GMManagerCleanJobs(context).work();

    assertThat(seen.packetCount()).isZero();
    assertThat(seen.layerCount()).isZero();
  }

  /** Makes every entry of this map one of long ago. */
  @SuppressWarnings("unchecked")
  private static void age(SeenPackets seen, String map) throws ReflectiveOperationException {
    Field field = SeenPackets.class.getDeclaredField(map);
    field.setAccessible(true);
    ((Map<Object, Long>) field.get(seen)).replaceAll((key, time) -> 0L);
  }
}
