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
 * Deliberately broken provider for {@code Protocol23SuitesFailureTest}: its constructor throws, the
 * way a provider fails whose start-up self-test fails. Public with a public constructor because
 * {@link java.util.ServiceLoader} instantiates it.
 */
public final class ThrowingProviderFixture implements AlgorithmProvider {

  static final String MESSAGE = "provider self-test failed";

  public ThrowingProviderFixture() {
    throw new IllegalStateException(MESSAGE);
  }

  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    return Optional.empty();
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
