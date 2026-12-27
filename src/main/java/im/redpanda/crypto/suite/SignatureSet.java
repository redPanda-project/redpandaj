package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.PublicKey;
import im.redpanda.crypto.SignatureBlock;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.Verifier;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A named signature set of SPEC-crypto-agility §2.3 (S-C, S-H, ...) or an anchor set of §3.1: a
 * fixed list of signature algorithms, each with its {@link Signer} and {@link Verifier}, ascending
 * by {@code AlgId}. A message is signed by every member; the result is a {@link SignatureBlock}
 * with one entry per member (§2.4, "Composite signature").
 *
 * <p><b>Signed bytes</b> ({@code rp-sig-v1}), the same for every member:
 *
 * <pre>
 * "rp-sig-v1" || u8(len(context)) || context || u16(n) || u16(alg_id_1) ... u16(alg_id_n) || message
 * </pre>
 *
 * with the ASCII prefix, big-endian {@code u16}, and the complete id list of this set in ascending
 * order. Because the id list is signed, a component signature taken from a block of another set
 * with the same member does not verify here.
 *
 * <p><b>The required set comes from this set</b> (the signer's identity), never from the block:
 * {@link #verify} rejects a block with an entry for an algorithm outside the set, two entries for
 * one algorithm, or a missing entry before any verifier runs; then every member must verify. The
 * members are verified in ascending {@code AlgId} order (not cheapest first), stopping at the first
 * failure.
 *
 * <p>Immutable and safe for concurrent use (the ports are). Registered, not yet used by protocol
 * code (T216); protocol 23 signs with the raw {@link SignatureScheme}.
 */
public final class SignatureSet {

  /** Encoding name of the composite signature, also the ASCII prefix of the signed bytes. */
  public static final String ENCODING = "rp-sig-v1";

  /** Largest context, in bytes: its length is written as one byte. */
  public static final int MAX_CONTEXT_LENGTH = 0xFF;

  private static final byte[] PREFIX = ENCODING.getBytes(StandardCharsets.US_ASCII);

  /**
   * One algorithm of a set: both halves of the same algorithm with the same lengths.
   *
   * @param signer the signing half
   * @param verifier the verifying half
   */
  public record Member(Signer signer, Verifier verifier) {

    public Member {
      Objects.requireNonNull(signer, "signer");
      Objects.requireNonNull(verifier, "verifier");
      if (!signer.algId().equals(verifier.algId())) {
        throw new IllegalArgumentException(
            "signer and verifier belong to different algorithms: "
                + signer.algId()
                + " / "
                + verifier.algId());
      }
      if (signer.publicKeyLength() != verifier.publicKeyLength()
          || signer.signatureLength() != verifier.signatureLength()) {
        throw new IllegalArgumentException(
            "signer and verifier of " + signer.algId() + " declare different lengths");
      }
    }

    public AlgId algId() {
      return signer.algId();
    }
  }

  private final String name;
  private final List<Member> members;
  private final List<AlgId> algIds;

  /**
   * @param name registry name of the set, stable
   * @param members the algorithms, in any order; kept ascending by {@code AlgId}
   * @throws IllegalArgumentException if the name is blank, there is no member, or two members are
   *     of one algorithm
   */
  public SignatureSet(String name, List<Member> members) {
    this.name = Objects.requireNonNull(name, "name");
    Objects.requireNonNull(members, "members");
    if (name.isBlank()) {
      throw new IllegalArgumentException("a signature set needs a name");
    }
    if (members.isEmpty()) {
      throw new IllegalArgumentException("signature set " + name + " has no member");
    }
    List<Member> sorted = new ArrayList<>(members);
    sorted.forEach(member -> Objects.requireNonNull(member, "member"));
    sorted.sort(Comparator.comparingInt(member -> RegistryAlgorithms.u16(member.algId())));
    for (int i = 1; i < sorted.size(); i++) {
      if (sorted.get(i).algId().equals(sorted.get(i - 1).algId())) {
        throw new IllegalArgumentException(
            "signature set " + name + " names " + sorted.get(i).algId() + " twice");
      }
    }
    this.members = List.copyOf(sorted);
    this.algIds = this.members.stream().map(Member::algId).toList();
  }

  public String name() {
    return name;
  }

  /** The members, ascending by {@code AlgId}. */
  public List<Member> members() {
    return members;
  }

  /** The algorithms of the set, ascending: the id list every member signs. */
  public List<AlgId> algIds() {
    return algIds;
  }

  /**
   * Signs a message with every member.
   *
   * @param keys exactly one private key per member, keyed by its algorithm
   * @param context domain separation of the caller, at most {@value #MAX_CONTEXT_LENGTH} bytes
   * @param message the message as given
   * @return one entry per member, ascending
   * @throws IllegalArgumentException if a key is missing, a key is for an algorithm outside the
   *     set, a key handle belongs to another algorithm than its map key, or the context is too long
   * @throws InvalidKeyException if a member's port rejects its (malformed) key
   */
  public SignatureBlock sign(Map<AlgId, PrivateKey> keys, byte[] context, byte[] message)
      throws InvalidKeyException {
    Objects.requireNonNull(keys, "keys");
    return signBytes(keys, signedBytes(context, message));
  }

  /**
   * Signs finished signed bytes with every member: the mechanics of {@link #sign}, shared with
   * {@link RootSignatureSet}, which frames the message its own way. Same key checks as {@link
   * #sign}.
   */
  SignatureBlock signBytes(Map<AlgId, PrivateKey> keys, byte[] signed) throws InvalidKeyException {
    if (!keys.keySet().equals(Set.copyOf(algIds))) {
      throw new IllegalArgumentException(
          "signature set "
              + name
              + " needs exactly one key for each of "
              + algIds
              + ", got "
              + keys.keySet());
    }
    List<SignatureBlock.Entry> entries = new ArrayList<>(members.size());
    for (Member member : members) {
      PrivateKey key = Objects.requireNonNull(keys.get(member.algId()), "key");
      if (!member.algId().equals(key.algId())) {
        throw new IllegalArgumentException(
            "signature set "
                + name
                + ": the key for "
                + member.algId()
                + " is a key of "
                + key.algId());
      }
      entries.add(new SignatureBlock.Entry(member.algId(), member.signer().sign(key, signed)));
    }
    return new SignatureBlock(entries);
  }

  /**
   * Checks a composite signature: the block must hold exactly one entry for every member and no
   * other, and every entry must verify.
   *
   * <p>Never throws for anything a peer controls: a {@code null} message, a {@code null} block, a
   * block with a foreign or a missing entry, a wrong-length or forged signature all yield {@code
   * false}, as {@link Verifier#verify} does for a {@code null} message. A wrong public-key set
   * (missing, extra, {@code null} or another algorithm's key) also yields {@code false}, as {@link
   * Verifier#verify} does for a key of another algorithm.
   *
   * <p>The context is not peer input: it is the caller's fixed domain separation, so a {@code null}
   * or too long context is a programming error and throws.
   *
   * @param publicKeys exactly one public key per member, keyed by its algorithm
   * @param context the caller's context, at most {@value #MAX_CONTEXT_LENGTH} bytes
   * @param message the message as given
   * @param block the received block
   * @throws NullPointerException if the context is {@code null} (a caller error, not peer input)
   * @throws IllegalArgumentException if the context is too long (a caller error, not peer input)
   */
  public boolean verify(
      Map<AlgId, PublicKey> publicKeys, byte[] context, byte[] message, SignatureBlock block) {
    checkContext(context);
    if (message == null) {
      return false;
    }
    return verifyBytes(publicKeys, signedBytes(context, message), block, members.size());
  }

  /**
   * Verifies the first {@code count} members over finished signed bytes; the block and the keys
   * must still be those of the whole set. The mechanics of {@link #verify}, shared with {@link
   * RootSignatureSet}.
   */
  boolean verifyBytes(
      Map<AlgId, PublicKey> publicKeys, byte[] signed, SignatureBlock block, int count) {
    if (block == null || !algIds.equals(block.algIds())) {
      // A foreign or a missing entry: rejected before any verifier runs. Both lists are strictly
      // ascending (SignatureBlock rejects duplicates), so equality is "exactly the members".
      return false;
    }
    if (publicKeys == null || publicKeys.size() != members.size()) {
      return false;
    }
    for (AlgId algId : algIds) {
      PublicKey key = publicKeys.get(algId);
      if (key == null || !algId.equals(key.algId())) {
        return false;
      }
    }
    for (int i = 0; i < count; i++) {
      Member member = members.get(i);
      byte[] signature = block.entries().get(i).signature();
      if (!member.verifier().verify(publicKeys.get(member.algId()), signed, signature)) {
        return false;
      }
    }
    return true;
  }

  /**
   * The bytes every member signs ({@code rp-sig-v1}); built here and nowhere else.
   *
   * @throws IllegalArgumentException if the context is longer than {@value #MAX_CONTEXT_LENGTH}
   */
  byte[] signedBytes(byte[] context, byte[] message) {
    checkContext(context);
    Objects.requireNonNull(message, "message");
    ByteBuffer buffer =
        ByteBuffer.allocate(
            PREFIX.length
                + 1
                + context.length
                + 2
                + algIds.size() * AlgId.ENCODED_LENGTH
                + message.length);
    buffer.put(PREFIX).put((byte) context.length).put(context);
    buffer.putShort((short) algIds.size());
    algIds.forEach(algId -> algId.writeTo(buffer));
    buffer.put(message);
    return buffer.array();
  }

  /**
   * @throws NullPointerException if the context is {@code null}
   * @throws IllegalArgumentException if the context is longer than {@value #MAX_CONTEXT_LENGTH}
   */
  private static void checkContext(byte[] context) {
    Objects.requireNonNull(context, "context");
    if (context.length > MAX_CONTEXT_LENGTH) {
      throw new IllegalArgumentException(
          "signature context is "
              + context.length
              + " bytes, at most "
              + MAX_CONTEXT_LENGTH
              + " are allowed");
    }
  }

  @Override
  public String toString() {
    return "SignatureSet[" + name + " " + algIds + "]";
  }
}
