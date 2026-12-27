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
 * Deliberately broken provider for {@code Protocol23SuitesFailureTest}: its first lookup asks
 * {@link Protocol23Suites} for a suite while {@code Protocol23Suites} is building the registry from
 * this very provider. Public with a public constructor because {@link java.util.ServiceLoader}
 * instantiates it.
 */
public final class ReentrantProviderFixture implements AlgorithmProvider {

  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    return Optional.of(Protocol23Suites.link().keyAgreement());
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
