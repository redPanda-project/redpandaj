package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Node identities for tests of other packages, over a {@link CountingRegistry} (SLH-DSA faked), and
 * speakers that no {@link OwnIdentity} would hand out.
 */
public final class TestSpeakers {

  public static final long START = 1_800_000_000L;

  public final CountingRegistry counting = CountingRegistry.faked();

  /** The time of every identity and verifier of this instance. */
  public long now = START;

  /** A node with an identity of its own. */
  public final class Node {
    private final OwnIdentity identity;

    private Node() {
      identity =
          new OwnIdentity(
              counting.registry,
              counting.registry.anchorSet("anchor-node-v1").orElseThrow(),
              counting.registry.signatureSet(operationalSetName()).orElseThrow(),
              () -> now,
              new Store());
      renew();
    }

    public void renew() {
      try {
        identity.refresh();
      } catch (GeneralSecurityException e) {
        throw new IllegalStateException(e);
      }
    }

    public IdentitySpeaker speaker() {
      return identity.speaker().orElseThrow();
    }
  }

  public Node node() {
    return new Node();
  }

  /** A verifier of its own, which knows nothing yet. */
  public BundleVerifier verifier(SigSetPolicy policy) {
    return new BundleVerifier(counting.registry, () -> now, policy);
  }

  public BundleVerifier verifier() {
    return verifier(algIds -> true);
  }

  private static String operationalSetName() {
    return Protocol24Suites.nodeOperationalSet().name();
  }

  /** The same bundle, signed with only the first member of the operational set. */
  public IdentitySpeaker withOneSignature(IdentitySpeaker speaker) {
    SignatureSet.Member first =
        counting.registry.signatureSet(operationalSetName()).orElseThrow().members().get(0);
    PrivateKey key =
        first
            .signer()
            .deriveKeyPair(new byte[first.signer().seedLength()], new byte[0])
            .privateKey();
    return new IdentitySpeaker(
        speaker.bundle(), new SignatureSet("one", List.of(first)), Map.of(first.algId(), key));
  }

  /** The bundle of {@code speaker} with the operational keys of {@code other}. */
  public IdentitySpeaker withForeignKeys(IdentitySpeaker speaker, Node other) {
    Map<AlgId, PrivateKey> keys = keysOf(other.speaker());
    return new IdentitySpeaker(speaker.bundle(), operationalSet(), keys);
  }

  /** The speaker of {@code node}, calling {@code onSign} on the thread of every signature. */
  public IdentitySpeaker observed(Node node, Runnable onSign) {
    IdentitySpeaker speaker = node.speaker();
    List<SignatureSet.Member> members =
        operationalSet().members().stream()
            .map(member -> new SignatureSet.Member(observing(member, onSign), member.verifier()))
            .toList();
    return new IdentitySpeaker(
        speaker.bundle(), new SignatureSet("observed", members), keysOf(speaker));
  }

  private static im.redpanda.crypto.Signer observing(SignatureSet.Member member, Runnable onSign) {
    im.redpanda.crypto.Signer real = member.signer();
    return new ForwardingSigner(real) {
      @Override
      public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
        onSign.run();
        return real.sign(privateKey, message);
      }
    };
  }

  /** Signs something else than it is asked to: the message with one bit flipped. */
  public IdentitySpeaker signingAnotherMessage(Node node) {
    IdentitySpeaker speaker = node.speaker();
    SignatureSet real = operationalSet();
    List<SignatureSet.Member> members =
        real.members().stream()
            .map(member -> new SignatureSet.Member(flipping(member), member.verifier()))
            .toList();
    return new IdentitySpeaker(
        speaker.bundle(), new SignatureSet("flipping", members), keysOf(speaker));
  }

  /**
   * A speaker whose ref names the bundle of {@code speaker} and whose bytes, the answer to a
   * NeedBundle, are those of {@code other}.
   */
  public IdentitySpeaker deliveringAnotherBundle(IdentitySpeaker speaker, IdentitySpeaker other) {
    VerifiedBundle mixed =
        new VerifiedBundle(speaker.bundle().content(), other.bundle().signedBundle());
    return new IdentitySpeaker(mixed, operationalSet(), keysOf(speaker));
  }

  private SignatureSet operationalSet() {
    return counting.registry.signatureSet(operationalSetName()).orElseThrow();
  }

  private static Map<AlgId, PrivateKey> keysOf(IdentitySpeaker speaker) {
    try {
      var field = IdentitySpeaker.class.getDeclaredField("operationalKeys");
      field.setAccessible(true);
      @SuppressWarnings("unchecked")
      Map<AlgId, PrivateKey> keys = (Map<AlgId, PrivateKey>) field.get(speaker);
      return keys;
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  private static im.redpanda.crypto.Signer flipping(SignatureSet.Member member) {
    im.redpanda.crypto.Signer real = member.signer();
    return new ForwardingSigner(real) {
      @Override
      public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
        byte[] other = message.clone();
        other[other.length - 1] ^= 1;
        return real.sign(privateKey, other);
      }
    };
  }

  private static final class Store implements IdentityStore {
    private IdentityState state;

    @Override
    public Optional<IdentityState> load() {
      return Optional.ofNullable(state);
    }

    @Override
    public void save(IdentityState next) {
      state = next;
    }
  }
}
