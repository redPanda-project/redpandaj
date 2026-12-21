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
 * Base of the providers for {@code AppCryptoStartCheckTest} that break one port of the BouncyCastle
 * provider: every lookup goes to {@link BcAlgorithmProvider}, and a subclass wraps the one port it
 * breaks.
 */
abstract class BcDelegatingProviderFixture implements AlgorithmProvider {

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
    return delegate.kdf(algId);
  }

  @Override
  public Optional<Digest> digest(AlgId algId) {
    return delegate.digest(algId);
  }
}
