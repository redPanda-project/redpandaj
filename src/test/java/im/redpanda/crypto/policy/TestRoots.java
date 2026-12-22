package im.redpanda.crypto.policy;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.KeyPair;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.RootMembers;
import im.redpanda.crypto.suite.SignatureSet;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bouncycastle.crypto.digests.SHAKEDigest;

/**
 * <b>TEST KEYS ONLY, NOT A SECRET.</b> Two roots whose private keys anybody can derive from the
 * visible text {@code "redpanda TEST ROOT, not a secret/<name>/<alg>"}. No build may ever trust
 * them outside tests and the lab.
 */
public final class TestRoots {

  private static final List<String> ALGORITHMS = List.of("ed25519", "slh-dsa-sha2-256s");

  /** Testnet profile {@code 0x8001}. */
  public static final TestRoot TESTNET = new TestRoot("testnet", 0x8001);

  /** A stand-in for a production root, profile 1. */
  public static final TestRoot PRODUCTION = new TestRoot("production", 1);

  private TestRoots() {}

  /** One test root. */
  public static final class TestRoot {

    private final int profileId;
    private final Map<AlgId, KeyPair> keys = new LinkedHashMap<>();

    private TestRoot(String name, int profileId) {
      this.profileId = profileId;
      List<SignatureSet.Member> members =
          RootMembers.of(Protocol24Suites.registry().rootProfile(profileId).orElseThrow());
      for (int i = 0; i < members.size(); i++) {
        var signer = members.get(i).signer();
        byte[] seed =
            seed(
                "redpanda TEST ROOT, not a secret/" + name + "/" + ALGORITHMS.get(i),
                signer.seedLength());
        keys.put(signer.algId(), signer.deriveKeyPair(seed, new byte[0]));
      }
    }

    public int profileId() {
      return profileId;
    }

    public Map<AlgId, PrivateKey> privateKeys() {
      Map<AlgId, PrivateKey> result = new LinkedHashMap<>();
      keys.forEach((id, pair) -> result.put(id, pair.privateKey()));
      return result;
    }

    public Map<AlgId, PublicKey> publicKeys() {
      Map<AlgId, PublicKey> result = new LinkedHashMap<>();
      keys.forEach((id, pair) -> result.put(id, pair.publicKey()));
      return result;
    }

    /** The encoded public keys, ascending by algorithm. */
    public List<byte[]> encodedPublicKeys() {
      return publicKeys().values().stream().map(PublicKey::bytes).toList();
    }

    /** The root profile of these keys over the standard registry. */
    public RootProfile profile() {
      try {
        return RootProfile.of(Protocol24Suites.registry(), profileId, encodedPublicKeys());
      } catch (InvalidKeyException e) {
        throw new IllegalStateException(e);
      }
    }
  }

  private static byte[] seed(String text, int length) {
    SHAKEDigest shake = new SHAKEDigest(256);
    byte[] input = text.getBytes(StandardCharsets.US_ASCII);
    shake.update(input, 0, input.length);
    byte[] seed = new byte[length];
    shake.doFinal(seed, 0, length);
    return seed;
  }
}
