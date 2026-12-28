package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A registry of the standard root profiles whose verifiers record every call. With {@code
 * fakeSlhDsa} a fast fake (same id and lengths) takes the place of SLH-DSA, so that logic tests can
 * sign as often as they like.
 */
public final class CountingRootRegistry {

  private static final AlgId SLH_DSA = AlgId.of(0x0210);

  private static final Map<String, KeyPair> KEY_PAIRS = new ConcurrentHashMap<>();

  /** The algorithm of every executed {@code Verifier.verify}, in order. */
  public final List<AlgId> verified = new ArrayList<>();

  /** The bytes every member was asked to sign, in order. */
  public final List<byte[]> signed = new ArrayList<>();

  /** Run once, inside the next verification. */
  public Runnable duringNextVerify;

  /** Run once, inside the next signing. */
  public Runnable duringNextSign;

  /** Makes every signer return a signature that does not verify. */
  public boolean wrongSignatures;

  /** Like {@link #wrongSignatures}, for the signer of this algorithm only. */
  public AlgId wrongSignaturesOf;

  /** Thrown by every signer if set. */
  public RuntimeException signFailure;

  public final SuiteRegistry registry;

  public CountingRootRegistry(boolean fakeSlhDsa) {
    SuiteRegistry real = Protocol24Suites.registry();
    Digest updateDigest = real.fixedPurposeDigest("updateDigest").orElseThrow();
    var builder =
        SuiteRegistry.builder()
            .signature(real.signature())
            .policyLimits(real.policyLimits())
            .fixedPurpose("updateDigest", updateDigest)
            .algorithm(
                updateDigest.algId(), real.algorithmName(updateDigest.algId()).orElseThrow());
    for (RootSignatureSet profile : real.rootProfiles().values()) {
      builder.rootProfile(
          new RootSignatureSet(
              profile.profileId(),
              profile.name(),
              profile.members().stream().map(member -> counting(member, fakeSlhDsa)).toList()));
      profile.algIds().forEach(id -> builder.algorithm(id, real.algorithmName(id).orElseThrow()));
    }
    this.registry = builder.build();
  }

  public RootSignatureSet profile(int id) {
    return registry.rootProfile(id).orElseThrow();
  }

  private SignatureSet.Member counting(SignatureSet.Member member, boolean fakeSlhDsa) {
    boolean fake = fakeSlhDsa && member.algId().equals(SLH_DSA);
    Signer real = member.signer();
    Verifier check = member.verifier();
    Signer signer =
        new Signer() {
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
            return real.privateKeyLength();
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
            return real.generateKeyPair();
          }

          @Override
          public KeyPair deriveKeyPair(byte[] seed, byte[] label) {
            return real.deriveKeyPair(seed, label);
          }

          @Override
          public KeyPair keyPairFromPrivate(byte[] encodedPrivateKey) throws InvalidKeyException {
            return fake && encodedPrivateKey != null
                ? derivedOnce(real, encodedPrivateKey)
                : real.keyPairFromPrivate(encodedPrivateKey);
          }

          @Override
          public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
            signed.add(message.clone());
            Runnable hook = duringNextSign;
            duringNextSign = null;
            if (hook != null) {
              hook.run();
            }
            if (signFailure != null) {
              throw signFailure;
            }
            if (wrongSignatures || algId().equals(wrongSignaturesOf)) {
              return new byte[signatureLength()];
            }
            if (!fake) {
              return real.sign(privateKey, message);
            }
            byte[] publicKey = derivedOnce(real, privateKey.bytes()).publicKey().bytes();
            return fakeSignature(publicKey, message, signatureLength());
          }
        };
    Verifier verifier =
        new Verifier() {
          @Override
          public AlgId algId() {
            return check.algId();
          }

          @Override
          public int publicKeyLength() {
            return check.publicKeyLength();
          }

          @Override
          public int signatureLength() {
            return check.signatureLength();
          }

          @Override
          public PublicKey publicKey(byte[] encoded) throws InvalidKeyException {
            return check.publicKey(encoded);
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
                : check.verify(key, message, signature);
          }
        };
    return new SignatureSet.Member(signer, verifier);
  }

  /** The private key is a seed; deriving its key pair is slow, so each is derived once. */
  private static KeyPair derivedOnce(Signer signer, byte[] privateKey) throws InvalidKeyException {
    String seed = HexFormat.of().formatHex(privateKey);
    KeyPair known = KEY_PAIRS.get(seed);
    if (known == null) {
      known = signer.keyPairFromPrivate(privateKey);
      KEY_PAIRS.put(seed, known);
    }
    return known;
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
}
