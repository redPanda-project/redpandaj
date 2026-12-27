package im.redpanda.crypto.suite;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.util.Optional;

/**
 * Deliberately broken provider for {@code Protocol23SuitesFailureTest}: its first lookup fails the
 * way an adapter fails whose library is not on the class path. Public with a public constructor
 * because {@link java.util.ServiceLoader} instantiates it.
 */
public final class MissingLibraryProviderFixture implements AlgorithmProvider {

  static final String MISSING_CLASS = "org/example/MissingCryptoLibrary";

  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    throw new NoClassDefFoundError(MISSING_CLASS);
  }

  @Override
  public Optional<Signer> signer(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<Verifier> verifier(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<Aead> aead(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<Kdf> kdf(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<Digest> digest(AlgId algId) {
    return Optional.empty();
  }
}
