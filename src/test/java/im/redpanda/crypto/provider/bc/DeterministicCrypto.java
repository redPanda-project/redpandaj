package im.redpanda.crypto.provider.bc;

import im.redpanda.crypto.Kem;
import im.redpanda.crypto.suite.SignatureSet;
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

  private static final class ZeroRandom extends SecureRandom {
    private static final long serialVersionUID = 1L;

    @Override
    public void nextBytes(byte[] bytes) {
      Arrays.fill(bytes, (byte) 0);
    }
  }
}
