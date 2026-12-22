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
 * Deliberately broken provider for {@code Protocol23SuitesFailureTest}: its constructor throws a
 * {@link VirtualMachineError} ({@link StackOverflowError}), which {@link java.util.ServiceLoader}
 * wraps, so it is kept as the configuration failure like any other constructor failure. {@link
 * InLookup} throws the same from its first lookup, unwrapped, so it propagates. Public with public
 * constructors because {@link java.util.ServiceLoader} instantiates them.
 */
public final class FatalErrorProviderFixture implements AlgorithmProvider {

  static final String MESSAGE = "simulated stack overflow";

  public FatalErrorProviderFixture() {
    throw new StackOverflowError(MESSAGE);
  }

  /** Throws {@link StackOverflowError} from a lookup, where nothing wraps it. */
  public static final class InLookup implements AlgorithmProvider {

    @Override
    public Optional<Kem> kem(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
    }

    @Override
    public Optional<DiffieHellman> diffieHellman(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
    }

    @Override
    public Optional<Signer> signer(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
    }

    @Override
    public Optional<Verifier> verifier(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
    }

    @Override
    public Optional<Aead> aead(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
    }

    @Override
    public Optional<Kdf> kdf(AlgId algId) {
      throw new StackOverflowError(MESSAGE);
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
