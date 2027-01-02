package im.redpanda.transport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.pool2.impl.GenericKeyedObjectPool;
import org.junit.jupiter.api.Test;

/** Size classes, the bounded wait and the room there is for every connection. */
class ByteBufferPoolLimitTest {

  static {
    ByteBufferPool.init();
  }

  @Test
  void sizeClasses() {
    int kib = 1024;
    assertThat(ByteBufferPool.keyToKey(1)).isEqualTo(64 * kib);
    assertThat(ByteBufferPool.keyToKey(64 * kib)).isEqualTo(64 * kib);
    assertThat(ByteBufferPool.keyToKey(64 * kib + 1)).isEqualTo(kib * kib);
    assertThat(ByteBufferPool.keyToKey(kib * kib + 1)).isEqualTo(10 * kib * kib);
    assertThat(ByteBufferPool.keyToKey(10 * kib * kib + 1)).isEqualTo(40 * kib * kib);
  }

  @Test
  void anExhaustedClassGivesNullAfterTheWait() {
    GenericKeyedObjectPool<Integer, ByteBuffer> pool = ByteBufferPool.getPool();
    int maxTotalBefore = pool.getMaxTotalPerKey();
    pool.setMaxTotalPerKey(0);
    pool.clear();
    try {
      assertThat(pool.getMaxWaitDuration()).isEqualTo(Duration.ofSeconds(2));
      long start = System.nanoTime();
      ByteBuffer buffer =
          assertTimeoutPreemptively(Duration.ofSeconds(10), () -> ByteBufferPool.borrowObject(100));
      assertThat(buffer).isNull();
      assertThat(Duration.ofNanos(System.nanoTime() - start))
          .isGreaterThanOrEqualTo(Duration.ofMillis(1900));
    } finally {
      pool.setMaxTotalPerKey(maxTotalBefore);
    }
  }

  /** 200 incoming and 50 outgoing connections, each holding the buffer of a half received one. */
  @Test
  void everyConnectionCanHoldABuffer() {
    assertThat(ByteBufferPool.MIN_BUFFERS_PER_CLASS).isEqualTo(300);
    List<ByteBuffer> held = new ArrayList<>();
    try {
      assertTimeoutPreemptively(
          Duration.ofSeconds(20),
          () -> {
            for (int i = 0; i < 250; i++) {
              held.add(ByteBufferPool.borrowObject(1 + i * 200));
            }
          });
      assertThat(held).hasSize(250).doesNotContainNull();
    } finally {
      held.forEach(ByteBufferPool::returnObject);
    }
  }

  /** The pool is one for the process; each of its nodes brings its own room. */
  @Test
  void theLimitPerClassCountsForEachNode() throws Exception {
    Field field = ByteBufferPool.class.getDeclaredField("pool");
    field.setAccessible(true);
    Object before = field.get(null);
    field.set(null, null);
    try {
      ByteBufferPool.init(3);
      ByteBuffer buffer = ByteBufferPool.borrowObject(1);
      assertThat(ByteBufferPool.getPool().getMaxTotalPerKey()).isIn(900, 1200);
      ByteBufferPool.returnObject(buffer);
      ByteBufferPool.getPool().close();
    } finally {
      field.set(null, before);
    }
  }
}
