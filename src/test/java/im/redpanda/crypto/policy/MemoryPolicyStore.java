package im.redpanda.crypto.policy;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** A store in memory that can be told to fail. */
public final class MemoryPolicyStore implements PolicyStore {

  public final List<byte[]> saves = new ArrayList<>();
  public byte[] content;

  /** What the last save that did not fail wrote. */
  public byte[] confirmed;

  public boolean failLoad;
  public boolean failSave;
  public boolean writeBeforeFailing;
  public int loads;

  /** Run inside every save, before anything is written. */
  public Runnable duringSave = () -> {};

  @Override
  public Optional<byte[]> load() throws PolicyStoreException {
    loads++;
    if (failLoad) {
      throw new PolicyStoreException("load fails");
    }
    return Optional.ofNullable(content).map(byte[]::clone);
  }

  @Override
  public void save(byte[] signedPolicy) throws PolicyStoreException {
    duringSave.run();
    if (!failSave || writeBeforeFailing) {
      content = signedPolicy.clone();
      saves.add(content);
    }
    if (failSave) {
      throw new PolicyStoreException("save fails");
    }
    confirmed = content;
  }
}
