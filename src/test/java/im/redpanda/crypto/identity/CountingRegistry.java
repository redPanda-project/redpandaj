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
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A registry whose verifiers record every call. For logic tests a fast fake takes the place of
 * SLH-DSA (same id and lengths), so that they can sign as often as they like; {@link #real} keeps
 * the real algorithms.
 */
public final class CountingRegistry {

  private static final SuiteRegistry REAL = Protocol24Suites.registry();

  /** The algorithm of every executed {@code Verifier.verify}, in order. */
  public final List<AlgId> verified = Collections.synchronizedList(new ArrayList<>());

  /** The bytes of every signature the fake member made. */
  final List<byte[]> signedByFake = Collections.synchronizedList(new ArrayList<>());

  /** The number of times the fake member rebuilt a key pair from its private key. */
  final AtomicInteger rebuiltByFake = new AtomicInteger();

  /** Run once, inside the next verification. */
  Runnable duringNextVerify;

  public final SuiteRegistry registry;

  /** The algorithm of every signature an operational member made. */
  public final List<AlgId> signedOperational = Collections.synchronizedList(new ArrayList<>());

  private final boolean fakeSlhDsa;

  CountingRegistry(BundleLimits limits) {
    this(limits, true);
  }

  /** Limits of this build, SLH-DSA faked. */
  static CountingRegistry faked() {
    return new CountingRegistry(REAL.bundleLimits(), true);
  }

  /** Every member is the real algorithm, for signatures that were made outside this registry. */
  public static CountingRegistry real(BundleLimits limits) {
    return new CountingRegistry(limits, false);
  }

  private CountingRegistry(BundleLimits limits, boolean fakeSlhDsa) {
    this.fakeSlhDsa = fakeSlhDsa;
    List<SignatureSet.Member> anchor =
        Protocol24Suites.nodeAnchorSet().members().stream().map(this::counting).toList();
    List<SignatureSet.Member> operational =
        Protocol24Suites.nodeOperationalSet().members().stream()
            .map(this::countingSignatures)
            .map(this::counting)
            .toList();
    var builder =
        SuiteRegistry.builder()
            .signature(REAL.signature())
            .onion(Protocol23Suites.onion())
            // as in the build, a set of the first algorithm alone is registered as well
            .signatureSet(new SignatureSet("S-C", List.of(operational.get(0))))
            .signatureSet(
                new SignatureSet(Protocol24Suites.nodeOperationalSet().name(), operational))
            .anchorSet(new SignatureSet("anchor-node-v1", anchor))
            .bundleLimits(limits)
            .maxReturnPathLifetimeSeconds(REAL.maxReturnPathLifetimeSeconds());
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

  private SignatureSet.Member countingSignatures(SignatureSet.Member member) {
    Signer real = member.signer();
    Signer signer =
        new ForwardingSigner(real) {
          @Override
          public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
            signedOperational.add(algId());
            return real.sign(privateKey, message);
          }
        };
    return new SignatureSet.Member(signer, member.verifier());
  }

  private SignatureSet.Member counting(SignatureSet.Member member) {
    boolean fake = fakeSlhDsa && member.algId().equals(AlgId.of(0x0210));
    Signer signer =
        fake ? new FakeSigner(member.signer(), signedByFake, rebuiltByFake) : member.signer();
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

  /** The private key is the seed, the public key its start. */
  private record FakeSigner(Signer real, List<byte[]> signed, AtomicInteger rebuilt)
      implements Signer {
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
      return real.seedLength();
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
      byte[] seed = new byte[seedLength()];
      new SecureRandom().nextBytes(seed);
      return deriveKeyPair(seed, new byte[0]);
    }

    @Override
    public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
      return new KeyPair(
          new PrivateKey(algId(), seed),
          new PublicKey(algId(), Arrays.copyOf(seed, publicKeyLength())));
    }

    @Override
    public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) {
      rebuilt.incrementAndGet();
      return deriveKeyPair(encodedPrivateKey, new byte[0]);
    }

    @Override
    public byte[] sign(PrivateKey privateKey, byte[] message) {
      signed.add(message);
      return fakeSignature(
          Arrays.copyOf(privateKey.bytes(), publicKeyLength()), message, signatureLength());
    }
  }
}
