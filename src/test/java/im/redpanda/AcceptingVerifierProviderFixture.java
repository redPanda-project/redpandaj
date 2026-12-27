package im.redpanda;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Verifier;
import java.security.InvalidKeyException;
import java.util.Optional;

/**
 * Provider for {@code AppCryptoStartCheckTest}: the BouncyCastle provider, except that the verifier
 * accepts every signature. Every positive vector passes; only the negative one notices. Public with
 * a public constructor because {@link java.util.ServiceLoader} instantiates it.
 */
public final class AcceptingVerifierProviderFixture extends BcDelegatingProviderFixture {

  @Override
  public Optional<Verifier> verifier(AlgId algId) {
    return super.verifier(algId).map(AcceptingVerifierProviderFixture::acceptingEverything);
  }

  private static Verifier acceptingEverything(Verifier verifier) {
    return new Verifier() {
      @Override
      public AlgId algId() {
        return verifier.algId();
      }

      @Override
      public int publicKeyLength() {
        return verifier.publicKeyLength();
      }

      @Override
      public int signatureLength() {
        return verifier.signatureLength();
      }

      @Override
      public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
        return verifier.publicKey(encoded);
      }

      @Override
      public boolean verify(PublicKey publicKey, byte[] message, byte[] signature) {
        return true;
      }
    };
  }
}
