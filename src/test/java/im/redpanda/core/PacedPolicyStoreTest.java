package im.redpanda.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.policy.MemoryPolicyStore;
import im.redpanda.crypto.policy.PolicyStoreException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class PacedPolicyStoreTest {

  private final MemoryPolicyStore disk = new MemoryPolicyStore();
  private final AtomicLong nanos = new AtomicLong(-7);
  private final PacedPolicyStore store = new PacedPolicyStore(disk, nanos::get);

  @Test
  void afterAFailedWriteTheDiskIsLeftAloneForFiveSeconds() throws PolicyStoreException {
    AtomicLong attempts = new AtomicLong();
    disk.duringSave = attempts::incrementAndGet;
    disk.failSave = true;
    assertThatThrownBy(() -> store.save(new byte[] {1})).isInstanceOf(PolicyStoreException.class);

    disk.failSave = false;
    nanos.addAndGet(PacedPolicyStore.PAUSE.toNanos() - 1);
    assertThatThrownBy(() -> store.save(new byte[] {2})).isInstanceOf(PolicyStoreException.class);
    assertThat(attempts).hasValue(1);

    nanos.addAndGet(1);
    store.save(new byte[] {3});
    assertThat(attempts).hasValue(2);
    assertThat(store.load()).hasValue(new byte[] {3});
    // a write that succeeded ends the pause
    store.save(new byte[] {4});
    assertThat(attempts).hasValue(3);
  }

  @Test
  void thePauseStartsWhenTheFailedWriteEnds() {
    disk.duringSave = () -> nanos.addAndGet(PacedPolicyStore.PAUSE.toNanos());
    disk.failSave = true;
    assertThatThrownBy(() -> store.save(new byte[] {1})).isInstanceOf(PolicyStoreException.class);

    disk.duringSave = () -> {};
    disk.failSave = false;
    assertThatThrownBy(() -> store.save(new byte[] {2})).isInstanceOf(PolicyStoreException.class);
  }

  @Test
  void aWriteThatThrowsAnythingElseIsAFailedOneToo() {
    disk.duringSave =
        () -> {
          throw new IllegalStateException("broken");
        };
    assertThatThrownBy(() -> store.save(new byte[] {1})).isInstanceOf(IllegalStateException.class);

    disk.duringSave = () -> {};
    assertThatThrownBy(() -> store.save(new byte[] {1})).isInstanceOf(PolicyStoreException.class);
  }

  @Test
  void writesThatSucceedFollowEachOtherAtOnce() throws PolicyStoreException {
    store.save(new byte[] {1});
    store.save(new byte[] {2});

    assertThat(disk.saves).hasSize(2);
  }
}
