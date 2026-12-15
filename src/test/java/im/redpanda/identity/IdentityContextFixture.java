package im.redpanda.identity;

import im.redpanda.transport.Peer;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: an {@code identity} class that
 * reaches into another context ({@code transport}). Test source only, so it never reaches the
 * production class set the real rule checks.
 */
public final class IdentityContextFixture {

  private IdentityContextFixture() {}

  public static String describe() {
    return Peer.class.getName();
  }
}
