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
 * Deliberately broken provider for {@code Protocol23SuitesFailureTest}: its first lookup throws an
 * {@link Error} that is neither a {@link LinkageError} nor a {@link VirtualMachineError}, the way a
 * provider fails whose internal assertion trips. {@link InConstructor} throws the same from its
 * constructor. Public with public constructors because {@link java.util.ServiceLoader} instantiates
 * them.
 */
public final class ErrorProviderFixture implements AlgorithmProvider {

  static final String MESSAGE = "provider invariant broken";

  /** A provider's own error type. */
  public static final class FixtureError extends Error {
    FixtureError(String message) {
      super(message);
    }
  }

  /** Throws {@link FixtureError} from its constructor. */
  public static final class InConstructor implements AlgorithmProvider {

    public InConstructor() {
      throw new FixtureError(MESSAGE);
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

  @Override
  public Optional<Kem> kem(AlgId algId) {
    return Optional.empty();
  }

  @Override
  public Optional<DiffieHellman> diffieHellman(AlgId algId) {
    throw new FixtureError(MESSAGE);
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
