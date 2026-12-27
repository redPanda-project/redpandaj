package im.redpanda.routing;

import im.redpanda.core.IdentityAnchorFile;
import im.redpanda.core.KeyBundleCacheFile;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.StoreException;
import im.redpanda.crypto.identity.UnixClock;
import java.io.File;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.function.Function;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a protocol class that reads the
 * seeds of the node's identity and signs with it. Test source only.
 */
public final class OwnIdentityAccessFixture {

  private OwnIdentityAccessFixture() {}

  public static void overwrite(IdentityState state) throws StoreException {
    new IdentityAnchorFile(new File("data"), 1).save(state);
  }

  public static Function<File, KeyBundleCacheFile> cache() {
    return directory -> new KeyBundleCacheFile(directory, 1);
  }

  public static List<byte[]> anchorKeys(IdentityState state) {
    return state.anchorKeys();
  }

  public static Function<IdentityState, List<byte[]>> sigKeys() {
    return IdentityState::sigKeys;
  }

  public static OwnIdentity create(UnixClock clock, IdentityStore store) {
    return OwnIdentity.forNode(clock, store, null);
  }

  public static void sign(OwnIdentity identity) throws GeneralSecurityException {
    identity.refresh();
  }
}
