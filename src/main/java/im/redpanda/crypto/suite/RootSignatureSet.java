package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import java.security.InvalidKeyException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The algorithms of a root profile (spec section 7). Every member signs, every signature must
 * verify.
 *
 * <p><b>Signed bytes</b>: the ASCII prefix of the {@link RootPurpose} followed by the message, with
 * no algorithm id list and no context, because the profile id is part of the signed message. They
 * differ from those of a {@link SignatureSet}; this class offers no way to sign or verify those.
 *
 * <p>Members are verified in ascending {@code AlgId} order, Ed25519 before SLH-DSA, stopping at the
 * first failure. Immutable and safe for concurrent use.
 */
public final class RootSignatureSet {

  /** Highest id of the profile rotation; ids above it are testnet profiles. */
  private static final int MAX_ROTATION_ID = 0x7FFF;

  private static final int MAX_ID = 0xFFFF;

  private final int profileId;

  /** Member order and signature mechanics only; never handed out. */
  private final SignatureSet set;

  /**
   * @param profileId 1..0xFFFF; above 0x7FFF for a testnet profile
   * @param name registry name, stable
   * @param members the algorithms, in any order
   * @throws IllegalArgumentException if the id is out of range, or as for {@link SignatureSet}
   */
  public RootSignatureSet(int profileId, String name, List<SignatureSet.Member> members) {
    if (profileId <= 0 || profileId > MAX_ID) {
      throw new IllegalArgumentException("root profile id out of range: " + profileId);
    }
    this.profileId = profileId;
    this.set = new SignatureSet(name, members);
  }

  public int profileId() {
    return profileId;
  }

  public String name() {
    return set.name();
  }

  /** Whether this is a testnet profile. */
  public boolean testnet() {
    return profileId > MAX_ROTATION_ID;
  }

  /** The algorithms, ascending. */
  public List<AlgId> algIds() {
    return set.algIds();
  }

  /** The members, ascending by {@code AlgId}. */
  public List<SignatureSet.Member> members() {
    return set.members();
  }

  /**
   * Signs a message with every member.
   *
   * @param keys exactly one private key per member, keyed by its algorithm
   * @throws IllegalArgumentException as for {@link SignatureSet#sign}
   * @throws InvalidKeyException if a member's port rejects its key
   */
  public SignatureBlock sign(Map<AlgId, PrivateKey> keys, RootPurpose purpose, byte[] message)
      throws InvalidKeyException {
    Objects.requireNonNull(keys, "keys");
    Objects.requireNonNull(purpose, "purpose");
    Objects.requireNonNull(message, "message");
    return set.signBytes(keys, purpose.signedBytes(message));
  }

  /**
   * Whether the block has exactly one entry per member, each of the member's signature length. No
   * signature is verified.
   */
  public boolean hasShape(SignatureBlock block) {
    if (block == null || !set.algIds().equals(block.algIds())) {
      return false;
    }
    for (int i = 0; i < set.members().size(); i++) {
      if (block.entries().get(i).signature().length
          != set.members().get(i).verifier().signatureLength()) {
        return false;
      }
    }
    return true;
  }

  /**
   * Checks that every member's signature verifies. A block without {@link #hasShape the shape} of
   * this profile or a wrong key set yields {@code false} before any verifier runs, and so does a
   * {@code null} message.
   */
  public boolean verify(
      Map<AlgId, PublicKey> publicKeys, RootPurpose purpose, byte[] message, SignatureBlock block) {
    return verifyFirst(publicKeys, purpose, message, block, set.members().size());
  }

  /**
   * Like {@link #verify}, but runs the first member only (the lowest {@code AlgId}, Ed25519 in
   * every registered profile). A {@code true} is not an acceptance.
   */
  public boolean verifyCheapest(
      Map<AlgId, PublicKey> publicKeys, RootPurpose purpose, byte[] message, SignatureBlock block) {
    return verifyFirst(publicKeys, purpose, message, block, 1);
  }

  private boolean verifyFirst(
      Map<AlgId, PublicKey> publicKeys,
      RootPurpose purpose,
      byte[] message,
      SignatureBlock block,
      int count) {
    Objects.requireNonNull(purpose, "purpose");
    if (message == null || !hasShape(block)) {
      return false;
    }
    return set.verifyBytes(publicKeys, purpose.signedBytes(message), block, count);
  }

  @Override
  public String toString() {
    return "RootSignatureSet[" + set.name() + " " + profileId + " " + set.algIds() + "]";
  }
}
