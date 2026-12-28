package im.redpanda.mailbox;

import im.redpanda.mailbox.OutboundHandleStore.HandleRecord;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** A store whose disk hangs, for tests of other packages. */
public final class HeldUpStore {

  private HeldUpStore() {}

  /** A store with one change pending whose commit waits for {@code release}. */
  public static OutboundStore withPendingChange(Path file, CountDownLatch release) {
    CountDownLatch opened = new CountDownLatch(1);
    OutboundStore store =
        OutboundStore.fileBacked(
            file.toString(),
            commit -> {
              opened.countDown();
              try {
                release.await(20, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              commit.run();
            });
    store.txLater(
        () -> {
          store
              .handles()
              .put(
                  OhId.fromHex("aa".repeat(OhId.GARLIC_BYTES)),
                  new HandleRecord(new byte[32], 1L, Long.MAX_VALUE));
          return null;
        });
    return store;
  }
}
