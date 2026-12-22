package im.redpanda.crypto.identity;

import com.google.protobuf.CodedInputStream;
import im.redpanda.crypto.provider.bc.BcProviderRegistration;
import im.redpanda.transport.Peer;
import org.bouncycastle.crypto.digests.SHA256Digest;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a class in {@code
 * im.redpanda.crypto.identity} that reaches into a context, an adapter and BouncyCastle and takes a
 * protobuf class other than {@code ByteString}. Test source only.
 */
public final class IdentityLibraryFixture {

  private IdentityLibraryFixture() {}

  public static String describe() {
    BcProviderRegistration.ensureRegistered();
    return Peer.class.getName() + SHA256Digest.class.getName() + CodedInputStream.class.getName();
  }
}
