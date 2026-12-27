package im.redpanda.crypto.provider.bc;

import com.google.protobuf.ByteString;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.proto.Signature;
import im.redpanda.crypto.proto.SignedPolicy;
import im.redpanda.crypto.suite.SignatureSet;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.List;

/** The adapters with fixed draws, for vectors that tests of other packages generate. */
public final class DeterministicCrypto {

  private DeterministicCrypto() {}

  /**
   * RP-MLKEM1024-X25519 whose next encapsulation draws {@code m} and then {@code skE}; good for one
   * encapsulation.
   */
  public static Kem encapsulatingKem(byte[] m, byte[] skE) {
    return new BcMlKem1024X25519(new FixedDraws(m, skE));
  }

  /** The set S-H with deterministic signatures: ML-DSA-87 with {@code rnd} = 32 zero bytes. */
  public static SignatureSet signatureSetSh() {
    BcEd25519 ed25519 = new BcEd25519();
    return new SignatureSet(
        "S-H",
        List.of(
            new SignatureSet.Member(ed25519, ed25519),
            new SignatureSet.Member(new BcMlDsa87(new ZeroRandom()), new BcMlDsa87())));
  }

  /**
   * A {@code SignedPolicy} of a test root from the seeds of its two keys, the hedged SLH-DSA
   * signature drawing {@code optRand}.
   */
  public static byte[] signedPolicy(
      byte[] ed25519Seed, byte[] slhDsaSeed, byte[] optRand, byte[] policy)
      throws GeneralSecurityException {
    BcEd25519 ed25519 = new BcEd25519();
    BcSlhDsaSha2256s slhDsa = new BcSlhDsaSha2256s(new FixedDraws(optRand));
    byte[] edSigned =
        ed25519.sign(
            ed25519.deriveKeyPair(ed25519Seed, new byte[0]).privateKey(), policyBytes(policy));
    byte[] slhSigned =
        slhDsa.sign(
            slhDsa.deriveKeyPair(slhDsaSeed, new byte[0]).privateKey(), policyBytes(policy));
    return SignedPolicy.newBuilder()
        .setPolicy(ByteString.copyFrom(policy))
        .addRootSigs(rootSignature(0x0201, edSigned))
        .addRootSigs(rootSignature(0x0210, slhSigned))
        .build()
        .toByteArray();
  }

  private static byte[] policyBytes(byte[] policy) {
    byte[] prefix = "rp-policy-v1".getBytes(StandardCharsets.US_ASCII);
    byte[] bytes = Arrays.copyOf(prefix, prefix.length + policy.length);
    System.arraycopy(policy, 0, bytes, prefix.length, policy.length);
    return bytes;
  }

  private static Signature rootSignature(int algId, byte[] signature) {
    return Signature.newBuilder().setAlgId(algId).setSig(ByteString.copyFrom(signature)).build();
  }

  private static final class ZeroRandom extends SecureRandom {
    private static final long serialVersionUID = 1L;

    @Override
    public void nextBytes(byte[] bytes) {
      Arrays.fill(bytes, (byte) 0);
    }
  }
}
