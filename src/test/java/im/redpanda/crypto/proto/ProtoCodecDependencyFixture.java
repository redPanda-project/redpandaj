package im.redpanda.crypto.proto;

import im.redpanda.transport.Peer;
import java.io.InputStream;
import org.bouncycastle.crypto.digests.SHA256Digest;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a hand-written class in {@code
 * im.redpanda.crypto.proto} that reaches into a context and into BouncyCastle, and takes a JDK
 * class that only the generated code may use. Test source only.
 */
public final class ProtoCodecDependencyFixture {

  private ProtoCodecDependencyFixture() {}

  public static String describe() {
    return Peer.class.getName() + SHA256Digest.class.getName() + InputStream.class.getName();
  }
}
