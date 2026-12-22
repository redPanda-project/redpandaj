package im.redpanda.routing;

import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.identity.UnixClock;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.function.Function;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a protocol class that reads the
 * seeds of the node's identity and signs with it. Test source only.
 */
public final class OwnIdentityAccessFixture {

  private OwnIdentityAccessFixture() {}

  public static List<byte[]> anchorKeys(IdentityState state) {
    return state.anchorKeys();
  }

  public static Function<IdentityState, List<byte[]>> sigKeys() {
    return IdentityState::sigKeys;
  }

  public static OwnIdentity create(UnixClock clock, IdentityStore store) {
    return OwnIdentity.forNode(clock, store);
  }

  public static void sign(OwnIdentity identity) throws GeneralSecurityException {
    identity.refresh();
  }
}
