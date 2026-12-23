package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import im.redpanda.crypto.suite.BundleLimits;
import im.redpanda.crypto.suite.Protocol23Suites;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A registry whose verifiers record every call, with a fast fake in the place of SLH-DSA (same id
 * and lengths), so that logic tests can sign as often as they like.
 */
final class CountingRegistry {

  private static final SuiteRegistry REAL = Protocol24Suites.registry();

  /** The algorithm of every executed {@code Verifier.verify}, in order. */
  final List<AlgId> verified = new ArrayList<>();

  /** Run once, inside the next verification. */
  Runnable duringNextVerify;

  final SuiteRegistry registry;

  CountingRegistry(BundleLimits limits) {
    List<SignatureSet.Member> anchor =
        Protocol24Suites.nodeAnchorSet().members().stream().map(this::counting).toList();
    var builder =
        SuiteRegistry.builder()
            .signature(REAL.signature())
            .onion(Protocol23Suites.onion())
            .signatureSet(Protocol24Suites.nodeOperationalSet())
            .anchorSet(new SignatureSet("anchor-node-v1", anchor))
            .bundleLimits(limits);
    var onion = Protocol23Suites.onion();
    List<AlgId> used = new ArrayList<>(Protocol24Suites.nodeAnchorSet().algIds());
    used.add(onion.keyAgreement().algId());
    used.add(onion.aead().algId());
    used.add(onion.kdf().algId());
    for (String purpose : List.of("fingerprint", "proofOfWork", "negativeCache")) {
      var digest = REAL.fixedPurposeDigest(purpose).orElseThrow();
      builder.fixedPurpose(purpose, digest);
      used.add(digest.algId());
    }
    used.forEach(id -> builder.algorithm(id, REAL.algorithmName(id).orElseThrow()));
    this.registry = builder.build();
  }

  private SignatureSet.Member counting(SignatureSet.Member member) {
    boolean fake = member.algId().equals(AlgId.of(0x0210));
    Signer signer = fake ? new FakeSigner(member.signer()) : member.signer();
    Verifier real = member.verifier();
    Verifier verifier =
        new Verifier() {
          @Override
          public AlgId algId() {
            return real.algId();
          }

          @Override
          public int publicKeyLength() {
            return real.publicKeyLength();
          }

          @Override
          public int signatureLength() {
            return real.signatureLength();
          }

          @Override
          public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
            return real.publicKey(encoded);
          }

          @Override
          public boolean verify(PublicKey key, byte[] message, byte[] signature) {
            verified.add(algId());
            Runnable hook = duringNextVerify;
            duringNextVerify = null;
            if (hook != null) {
              hook.run();
            }
            return fake
                ? Arrays.equals(signature, fakeSignature(key.bytes(), message, signature.length))
                : real.verify(key, message, signature);
          }
        };
    return new SignatureSet.Member(signer, verifier);
  }

  private static byte[] fakeSignature(byte[] publicKey, byte[] message, int length) {
    try {
      MessageDigest sha = MessageDigest.getInstance("SHA-256");
      sha.update(publicKey);
      return Arrays.copyOf(sha.digest(message), length);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Public and private key are the same bytes. */
  private record FakeSigner(Signer real) implements Signer {
    @Override
    public AlgId algId() {
      return real.algId();
    }

    @Override
    public int publicKeyLength() {
      return real.publicKeyLength();
    }

    @Override
    public int privateKeyLength() {
      return real.publicKeyLength();
    }

    @Override
    public int seedLength() {
      return real.seedLength();
    }

    @Override
    public int signatureLength() {
      return real.signatureLength();
    }

    @Override
    public KeyPair generateKeyPair() {
      throw new UnsupportedOperationException();
    }

    @Override
    public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
      byte[] key = Arrays.copyOf(seed, publicKeyLength());
      return new KeyPair(new PrivateKey(algId(), key), new PublicKey(algId(), key));
    }

    @Override
    public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) {
      throw new UnsupportedOperationException();
    }

    @Override
    public byte[] sign(PrivateKey privateKey, byte[] message) {
      return fakeSignature(privateKey.bytes(), message, signatureLength());
    }
  }
}
