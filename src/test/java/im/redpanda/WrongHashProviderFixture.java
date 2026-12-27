package im.redpanda;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.provider.bc.BcAlgorithmProvider;
import java.util.Optional;

/**
 * Provider for {@code AppCryptoStartCheckTest}: the BouncyCastle provider, except that the KDF's
 * hash answers wrongly (last byte flipped). The registry builds; only a known-answer test notices.
 * Public with a public constructor because {@link java.util.ServiceLoader} instantiates it.
 */
public final class WrongHashProviderFixture implements AlgorithmProvider {

  private final AlgorithmProvider delegate = new BcAlgorithmProvider();

  @Override
  public Optional<Kem> kem(AlgId algId) {
    return delegate.kem(algId);
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    return delegate.diffieHellman(algId);
  }

  @Override
  public Optional<Signer> signer(AlgId algId) {
    return delegate.signer(algId);
  }

  @Override
  public Optional<Verifier> verifier(AlgId algId) {
    return delegate.verifier(algId);
  }

  @Override
  public Optional<Aead> aead(AlgId algId) {
    return delegate.aead(algId);
  }

  @Override
  public Optional<Kdf> kdf(AlgId algId) {
    return delegate.kdf(algId).map(WrongHashProviderFixture::wrongHash);
  }

  private static Kdf wrongHash(Kdf kdf) {
    return new Kdf() {
      @Override
      public AlgId algId() {
        return kdf.algId();
      }

      @Override
      public int hashLength() {
        return kdf.hashLength();
      }

      @Override
      public int maxExpandLength() {
        return kdf.maxExpandLength();
      }

      @Override
      public byte[] extract(byte[] salt, byte[] ikm) {
        return kdf.extract(salt, ikm);
      }

      @Override
      public byte[] expand(byte[] prk, byte[] info, int length) {
        return kdf.expand(prk, info, length);
      }

      @Override
      public byte[] hash(byte[] data) {
        byte[] hash = kdf.hash(data);
        hash[hash.length - 1] ^= 1;
        return hash;
      }
    };
  }

  @Override
  public Optional<Digest> digest(AlgId algId) {
    return delegate.digest(algId);
  }
}
