package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** A {@link DirectIdentity} together with its private keys. */
public final class DirectSigner {

  /** Length of the seed of {@link #fromSeed}, in bytes. */
  public static final int SEED_LENGTH = 32;

  private final DirectIdentity identity;
  private final SignatureSet signatureSet;
  private final Map<AlgId, PrivateKey> privateKeys;

  private DirectSigner(
      DirectIdentity identity, SignatureSet signatureSet, Map<AlgId, PrivateKey> privateKeys) {
    this.identity = identity;
    this.signatureSet = signatureSet;
    this.privateKeys = privateKeys;
  }

  /**
   * The same keys for the same seed: each algorithm of the set derives its pair from the seed with
   * the empty label.
   *
   * @param seed {@value #SEED_LENGTH} bytes, secret
   * @throws IllegalArgumentException if the seed has another length
   */
  public static DirectSigner fromSeed(SuiteRegistry registry, byte[] seed) {
    if (seed.length != SEED_LENGTH) {
      throw new IllegalArgumentException("the seed of a direct identity has 32 bytes");
    }
    return create(registry, signer -> signer.deriveKeyPair(seed, new byte[0]));
  }

  /** Fresh random keys. */
  public static DirectSigner generate(SuiteRegistry registry) {
    return create(registry, Signer::generateKeyPair);
  }

  private static DirectSigner create(SuiteRegistry registry, Function<Signer, KeyPair> keys) {
    SignatureSet set = DirectIdentity.signatureSetOf(registry);
    List<PublicKey> publicKeys = new ArrayList<>();
    Map<AlgId, PrivateKey> privateKeys = new LinkedHashMap<>();
    for (SignatureSet.Member member : set.members()) {
      KeyPair pair = keys.apply(member.signer());
      publicKeys.add(pair.publicKey());
      privateKeys.put(member.algId(), pair.privateKey());
    }
    try {
      return new DirectSigner(DirectIdentity.of(registry, publicKeys), set, privateKeys);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("a generated key was rejected by its own algorithm", e);
    }
  }

  public DirectIdentity identity() {
    return identity;
  }

  /**
   * One signature of every key, see {@link SignatureSet#sign}.
   *
   * @param context the caller's fixed domain separation
   */
  public SignatureBlock sign(byte[] context, byte[] message) {
    try {
      return signatureSet.sign(privateKeys, context, message);
    } catch (InvalidKeyException e) {
      throw new IllegalStateException("a derived key was rejected by its own algorithm", e);
    }
  }

  @Override
  public String toString() {
    return "DirectSigner[" + identity + "]";
  }
}
