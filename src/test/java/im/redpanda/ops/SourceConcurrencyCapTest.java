package im.redpanda.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class SourceConcurrencyCapTest {

  /** A handle without equals/hashCode of its own, like a handshake. */
  private static final class Handle {
    final String name;

    Handle(String name) {
      this.name = name;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  private static InetAddress ip(String literal) throws Exception {
    return InetAddress.getByName(literal);
  }

  private static List<Handle> fill(SourceConcurrencyCap<Handle> cap, InetAddress address, int n) {
    List<Handle> handles = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      Handle handle = new Handle(address.getHostAddress() + "#" + i);
      assertThat(cap.acquire(address, handle)).as("handle %d", i).isEmpty();
      handles.add(handle);
    }
    return handles;
  }

  @Test
  void anIpv4AddressHoldsUpToItsCap() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(3, 5);
    InetAddress source = ip("192.0.2.1");

    fill(cap, source, 3);

    assertThat(cap.openHandles(source)).isEqualTo(3);
    assertThat(cap.openHandles()).isEqualTo(3);
    assertThat(cap.evictedTotal()).isZero();
  }

  @Test
  void aFullKeyEvictsItsOldestHandleAndKeepsTheNewOne() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(3, 5);
    InetAddress source = ip("192.0.2.1");
    List<Handle> handles = fill(cap, source, 3);

    Handle fourth = new Handle("fourth");
    assertThat(cap.acquire(source, fourth)).containsSame(handles.get(0));
    Handle fifth = new Handle("fifth");
    assertThat(cap.acquire(source, fifth)).containsSame(handles.get(1));

    assertThat(cap.openHandles(source)).isEqualTo(3);
    assertThat(cap.evictedTotal()).isEqualTo(2);
    // the evicted handles are no longer held: releasing them changes nothing
    assertThat(cap.release(handles.get(0))).isFalse();
    assertThat(cap.openHandles(source)).isEqualTo(3);
    // the ones kept are held
    assertThat(cap.release(handles.get(2))).isTrue();
    assertThat(cap.release(fourth)).isTrue();
    assertThat(cap.release(fifth)).isTrue();
    assertThat(cap.openHandles()).isZero();
  }

  @Test
  void aReleasedSlotIsFreeAgainWithoutEviction() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 5);
    InetAddress source = ip("192.0.2.1");
    List<Handle> handles = fill(cap, source, 2);

    assertThat(cap.release(handles.get(1))).isTrue();

    assertThat(cap.acquire(source, new Handle("next"))).isEmpty();
    assertThat(cap.evictedTotal()).isZero();
  }

  @Test
  void theOldestIsTheOldestStillHeldNotTheOldestEverAcquired() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(3, 5);
    InetAddress source = ip("192.0.2.1");
    List<Handle> handles = fill(cap, source, 3);
    cap.release(handles.get(0));
    Handle late = new Handle("late");
    cap.acquire(source, late);

    assertThat(cap.acquire(source, new Handle("over"))).containsSame(handles.get(1));
  }

  @Test
  void otherKeysAreNotAffectedByAFullKey() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 3);
    InetAddress full = ip("192.0.2.1");
    List<Handle> fullHandles = fill(cap, full, 2);
    for (int i = 0; i < 10; i++) {
      cap.acquire(full, new Handle("over" + i));
    }

    fill(cap, ip("192.0.2.2"), 2);
    fill(cap, ip("2001:db8:2::1"), 3);

    assertThat(cap.openHandles(full)).isEqualTo(2);
    assertThat(cap.openHandles()).isEqualTo(7);
    assertThat(cap.release(fullHandles.get(0))).isFalse();
  }

  @Test
  void nativeIpv6IsCappedPerSlash48AcrossItsSlash64s() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 3);
    Handle first = new Handle("first");
    assertThat(cap.acquire(ip("2001:db8:1:1::1"), first)).isEmpty();
    assertThat(cap.acquire(ip("2001:db8:1:2::1"), new Handle("b"))).isEmpty();
    assertThat(cap.acquire(ip("2001:db8:1:ffff::7"), new Handle("c"))).isEmpty();

    // a fourth /64 of the same /48 evicts the oldest of the /48, whichever /64 it came from
    assertThat(cap.acquire(ip("2001:db8:1:abcd::1"), new Handle("d"))).containsSame(first);
    assertThat(cap.openHandles(ip("2001:db8:1::"))).isEqualTo(3);

    // the neighbouring /48 has its own cap
    fill(cap, ip("2001:db8:2:1::1"), 3);
    assertThat(cap.openHandles()).isEqualTo(6);
  }

  @Test
  void anIpv4AddressGetsTheIpv4CapNotTheSlash48Cap() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 5);
    InetAddress source = ip("192.0.2.1");
    fill(cap, source, 2);
    assertThat(cap.acquire(source, new Handle("third"))).isPresent();
    assertThat(cap.capOf(source)).isEqualTo(2);
    assertThat(cap.capOf(ip("2001:db8::1"))).isEqualTo(5);
  }

  @Test
  void ipv4MappedSixToFourAndTeredoFormsShareTheIpv4Cap() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(4, 48);
    InetAddress v4 = ip("192.0.2.1");
    assertThat(cap.acquire(v4, new Handle("v4"))).isEmpty();
    assertThat(cap.acquire(ip("::ffff:192.0.2.1"), new Handle("mapped"))).isEmpty();
    // 6to4: 2002:c000:0201::/48 carries 192.0.2.1
    assertThat(cap.acquire(ip("2002:c000:201:1::1"), new Handle("6to4"))).isEmpty();
    // Teredo: the client address 192.0.2.1 inverted in the last 32 bits
    assertThat(cap.acquire(ip("2001:0:4136:e378:8000:63bf:3fff:fdfe"), new Handle("teredo")))
        .isEmpty();

    assertThat(cap.openHandles(v4)).isEqualTo(4);
    assertThat(cap.capOf(ip("::ffff:192.0.2.1"))).isEqualTo(4);
    assertThat(cap.acquire(ip("::ffff:192.0.2.1"), new Handle("over"))).isPresent();
  }

  @Test
  void releaseIsIdempotentAndCountsNeverGoNegative() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 3);
    InetAddress source = ip("192.0.2.1");
    Handle handle = fill(cap, source, 1).get(0);

    assertThat(cap.release(handle)).isTrue();
    assertThat(cap.release(handle)).isFalse();
    assertThat(cap.release(new Handle("never acquired"))).isFalse();

    assertThat(cap.openHandles(source)).isZero();
    assertThat(cap.openHandles()).isZero();
    assertThat(cap.trackedKeys()).isZero();
    // the full cap is still there, no slot was lost or gained
    fill(cap, source, 2);
    assertThat(cap.acquire(source, new Handle("third"))).isPresent();
  }

  @Test
  void aHandleThatIsAlreadyHeldCannotBeAcquiredAgain() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 3);
    Handle handle = new Handle("once");
    cap.acquire(ip("192.0.2.1"), handle);

    assertThatThrownBy(() -> cap.acquire(ip("192.0.2.2"), handle))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(cap.openHandles()).isEqualTo(1);
  }

  @Test
  void handlesAreTrackedByIdentityNotByEquals() throws Exception {
    SourceConcurrencyCap<String> cap = new SourceConcurrencyCap<>(2, 3);
    String a = new String("same");
    String b = new String("same");
    cap.acquire(ip("192.0.2.1"), a);
    cap.acquire(ip("192.0.2.1"), b);

    assertThat(cap.release(new String("same"))).isFalse();
    assertThat(cap.release(b)).isTrue();
    assertThat(cap.release(a)).isTrue();
  }

  @Test
  void bookkeepingIsBoundedByTheOpenHandles() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 3);
    List<Handle> open = new ArrayList<>();
    for (int i = 0; i < 1000; i++) {
      Handle handle = new Handle("h" + i);
      Optional<Handle> evicted = cap.acquire(ip("10.0." + (i % 50) + ".1"), handle);
      evicted.ifPresent(open::remove);
      open.add(handle);
      assertThat(cap.openHandles()).isEqualTo(open.size());
      assertThat(cap.trackedKeys()).isLessThanOrEqualTo(cap.openHandles());
    }
    assertThat(cap.openHandles()).isEqualTo(100); // 50 keys at their cap of 2
    for (Handle handle : open) {
      assertThat(cap.release(handle)).isTrue();
    }
    assertThat(cap.openHandles()).isZero();
    assertThat(cap.trackedKeys()).isZero();
  }

  // ---------------------------------------------------------------------------------------------
  // the oldest handle overall

  @Test
  void evictOldestGivesUpTheOldestHandleOfAllKeys() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(3, 3);
    Handle a = new Handle("a");
    Handle b = new Handle("b");
    Handle c = new Handle("c");
    cap.acquire(ip("192.0.2.1"), a);
    cap.acquire(ip("2001:db8:1::1"), b);
    cap.acquire(ip("192.0.2.2"), c);

    assertThat(cap.evictOldest()).containsSame(a);
    assertThat(cap.openHandles()).isEqualTo(2);
    assertThat(cap.openHandles(ip("192.0.2.1"))).isZero();
    assertThat(cap.trackedKeys()).isEqualTo(2);
    assertThat(cap.evictedTotal()).isEqualTo(1);
    assertThat(cap.evictedOldestOverallTotal()).isEqualTo(1);
    // an evicted handle is not held any more: releasing it changes nothing
    assertThat(cap.release(a)).isFalse();
    assertThat(cap.openHandles()).isEqualTo(2);

    assertThat(cap.evictOldest()).containsSame(b);
    assertThat(cap.evictOldest()).containsSame(c);
    assertThat(cap.evictOldest()).isEmpty();
    assertThat(cap.trackedKeys()).isZero();
  }

  @Test
  void aReleasedHandleLeavesTheOverallOrder() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(3, 3);
    Handle a = new Handle("a");
    Handle b = new Handle("b");
    cap.acquire(ip("192.0.2.1"), a);
    cap.acquire(ip("192.0.2.2"), b);

    assertThat(cap.release(a)).isTrue();

    assertThat(cap.evictOldest()).containsSame(b);
    assertThat(cap.evictOldest()).isEmpty();
  }

  @Test
  void aKeyEvictionLeavesTheOverallOrderToo() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(1, 1);
    Handle a = new Handle("a");
    Handle b = new Handle("b");
    Handle c = new Handle("c");
    cap.acquire(ip("192.0.2.1"), a);
    cap.acquire(ip("192.0.2.2"), b);
    assertThat(cap.acquire(ip("192.0.2.1"), c)).containsSame(a);

    assertThat(cap.evictOldest()).containsSame(b);
    assertThat(cap.evictOldest()).containsSame(c);
  }

  @Test
  void acquireInPlaceOfOldestEvictsTheOldestOfAllKeysWhenTheKeyHasRoom() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 2);
    Handle a = new Handle("a");
    Handle b = new Handle("b");
    Handle c = new Handle("c");
    cap.acquire(ip("192.0.2.1"), a);
    cap.acquire(ip("192.0.2.2"), b);

    Optional<SourceConcurrencyCap.Eviction<Handle>> eviction =
        cap.acquireInPlaceOfOldest(ip("192.0.2.3"), c);

    assertThat(eviction)
        .contains(
            new SourceConcurrencyCap.Eviction<>(
                a, SourceConcurrencyCap.EvictionReason.OLDEST_OVERALL));
    assertThat(cap.openHandles()).isEqualTo(2);
    assertThat(cap.openHandles(ip("192.0.2.3"))).isEqualTo(1);
    assertThat(cap.evictedOldestOverallTotal()).isEqualTo(1);
  }

  @Test
  void acquireInPlaceOfOldestEvictsOnlyTheKeysOldestWhenTheKeyIsFull() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 2);
    Handle other = new Handle("other");
    Handle own1 = new Handle("own1");
    Handle own2 = new Handle("own2");
    Handle own3 = new Handle("own3");
    cap.acquire(ip("192.0.2.9"), other);
    cap.acquire(ip("192.0.2.1"), own1);
    cap.acquire(ip("192.0.2.1"), own2);

    Optional<SourceConcurrencyCap.Eviction<Handle>> eviction =
        cap.acquireInPlaceOfOldest(ip("192.0.2.1"), own3);

    // exactly one handle gives way, and it is the source's own oldest, not the oldest overall
    assertThat(eviction)
        .contains(
            new SourceConcurrencyCap.Eviction<>(own1, SourceConcurrencyCap.EvictionReason.KEY_CAP));
    assertThat(cap.openHandles()).isEqualTo(3);
    assertThat(cap.evictedTotal()).isEqualTo(1);
    assertThat(cap.evictedOldestOverallTotal()).isZero();
    assertThat(cap.release(other)).isTrue();
  }

  @Test
  void acquireInPlaceOfOldestNeverEvictsTheNewHandleItself() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(2, 2);
    Handle only = new Handle("only");

    assertThat(cap.acquireInPlaceOfOldest(ip("192.0.2.1"), only)).isEmpty();

    assertThat(cap.openHandles()).isEqualTo(1);
    assertThat(cap.release(only)).isTrue();
  }

  @Test
  void rejectsCapsBelowOne() {
    assertThatThrownBy(() -> new SourceConcurrencyCap<Handle>(0, 3))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SourceConcurrencyCap<Handle>(3, 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void concurrentAcquireAndReleaseKeepTheCountsConsistent() throws Exception {
    SourceConcurrencyCap<Handle> cap = new SourceConcurrencyCap<>(4, 6);
    InetAddress[] sources = {
      ip("192.0.2.1"), ip("192.0.2.2"), ip("2001:db8:1:1::1"), ip("2001:db8:1:2::1")
    };
    ConcurrentLinkedQueue<Handle> held = new ConcurrentLinkedQueue<>();
    int threads = 8;
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        int id = t;
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  for (int i = 0; i < 5000; i++) {
                    if (id % 2 == 0) {
                      Handle handle = new Handle(id + "/" + i);
                      cap.acquire(sources[i % sources.length], handle);
                      held.add(handle);
                    } else {
                      Handle handle = held.poll();
                      if (handle != null) {
                        cap.release(handle);
                        cap.release(handle);
                      }
                    }
                    assertThat(cap.openHandles()).isBetween(0, 4 + 4 + 6);
                  }
                  return null;
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
    }

    assertThat(cap.openHandles()).isLessThanOrEqualTo(4 + 4 + 6);
    Handle handle;
    while ((handle = held.poll()) != null) {
      cap.release(handle);
    }
    assertThat(cap.openHandles()).isZero();
    assertThat(cap.trackedKeys()).isZero();
  }
}
