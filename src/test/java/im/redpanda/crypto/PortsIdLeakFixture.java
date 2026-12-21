package im.redpanda.crypto;

import java.nio.ByteBuffer;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class of the ports package that
 * hands an id out under a static type no id rule knows — an {@code Object} that is an {@code AlgId}
 * (the caller makes it text with {@code String.valueOf}) and the id's encoding as a {@code byte[]}.
 * {@code TransportIdLeakFixture} takes both. Test source only, so it never reaches the production
 * class set the real rules check.
 */
public final class PortsIdLeakFixture {

  private static final AlgId X25519 = AlgId.of(0x0181);

  private PortsIdLeakFixture() {}

  public static Object idObject() {
    return X25519;
  }

  public static byte[] idBytes() {
    ByteBuffer buffer = ByteBuffer.allocate(AlgId.ENCODED_LENGTH);
    X25519.writeTo(buffer);
    return buffer.array();
  }
}
