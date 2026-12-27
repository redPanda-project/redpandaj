package im.redpanda.crypto.identity;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PrivateKey;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.crypto.suite.SignatureSet;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.GeneralSecurityException;
import java.security.InvalidKeyException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;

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

    public OwnIdentity identity() {
      return identity;
    }

    public IdentitySpeaker speaker() {
      return identity.speaker().orElseThrow();
    }
  }

  public Node node() {
    return new Node();
  }

  /** Drops the cached bytes of an identity, as a full cache does. */
  public static void evict(BundleVerifier verifier, Fingerprint fingerprint) {
    try {
      var evict = BundleVerifier.class.getDeclaredMethod("evict", Fingerprint.class);
      evict.setAccessible(true);
      evict.invoke(verifier, fingerprint);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A verifier of its own, which knows nothing yet. */
  public BundleVerifier verifier(SigSetPolicy policy) {
    return new BundleVerifier(counting.registry, () -> now, policy);
  }

  public BundleVerifier verifier() {
    return verifier(algIds -> true);
  }

  /**
   * The registry of these identities with the link suites of the build added, for a node that is
   * one of them.
   */
  public SuiteRegistry linkRegistry() {
    SuiteRegistry build = Protocol24Suites.registry();
    SuiteRegistry.Builder registry = SuiteRegistry.builder().from(counting.registry);
    for (int id : new int[] {0x0111, 0x0112}) {
      LinkSuite suite = build.link(SuiteId.of(id)).orElseThrow();
      for (AlgId algId :
          new AlgId[] {
            suite.kem().algId(), suite.aead().algId(), suite.kdf().algId(),
          }) {
        registry.algorithm(algId, build.algorithmName(algId).orElseThrow());
      }
      registry.link(suite);
    }
    return registry.build();
  }

  private static String operationalSetName() {
    return Protocol24Suites.nodeOperationalSet().name();
  }

  /**
   * The same bundle, signed with the genuine key of only one member of the operational set.
   *
   * @param member the position of that member, 0 or 1
   */
  public IdentitySpeaker withOneSignature(IdentitySpeaker speaker, int member) {
    SignatureSet.Member one = operationalSet().members().get(member);
    return new IdentitySpeaker(
        speaker.bundle(),
        new SignatureSet("one", List.of(one)),
        Map.of(one.algId(), keysOf(speaker).get(one.algId())));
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

  private static Signer observing(SignatureSet.Member member, Runnable onSign) {
    Signer real = member.signer();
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

  /** A speaker over a bundle and keys that were made elsewhere, such as those of the vectors. */
  public static IdentitySpeaker speaker(
      VerifiedBundle bundle, SignatureSet operationalSet, Map<AlgId, PrivateKey> operationalKeys) {
    return new IdentitySpeaker(bundle, operationalSet, operationalKeys);
  }

  /**
   * The ref and the keys of {@code speaker}, signing with {@code set}, but other bytes as the
   * answer to a NeedBundle.
   */
  public static IdentitySpeaker delivering(
      IdentitySpeaker speaker, SignatureSet set, byte[] signedBundle) {
    return new IdentitySpeaker(
        new VerifiedBundle(speaker.bundle().content(), signedBundle), set, keysOf(speaker));
  }

  /** The same identity, whose signature of the member at {@code member} is changed. */
  public static IdentitySpeaker tampering(
      IdentitySpeaker speaker, SignatureSet set, int member, UnaryOperator<byte[]> change) {
    List<SignatureSet.Member> members = new ArrayList<>(set.members());
    SignatureSet.Member one = members.get(member);
    Signer real = one.signer();
    members.set(
        member,
        new SignatureSet.Member(
            new ForwardingSigner(real) {
              @Override
              public byte[] sign(PrivateKey privateKey, byte[] message) throws InvalidKeyException {
                return change.apply(real.sign(privateKey, message));
              }
            },
            one.verifier()));
    return new IdentitySpeaker(
        speaker.bundle(), new SignatureSet("tampering", members), keysOf(speaker));
  }

  /** A member that signs with random bytes of the right length, and so costs its side nothing. */
  public static SignatureSet.Member randomSignatures(SignatureSet.Member member) {
    return new SignatureSet.Member(
        new ForwardingSigner(member.signer()) {
          @Override
          public byte[] sign(PrivateKey privateKey, byte[] message) {
            byte[] signature = new byte[member.signer().signatureLength()];
            new SecureRandom().nextBytes(signature);
            return signature;
          }
        },
        member.verifier());
  }

  /**
   * A speaker whose signature has, besides the members of {@code set}, one entry of {@code length}
   * bytes per further algorithm, and whose answer to a NeedBundle is {@code signedBundle}.
   */
  public static IdentitySpeaker padded(
      IdentitySpeaker speaker,
      SignatureSet set,
      List<SignatureSet.Member> further,
      byte[] signedBundle) {
    List<SignatureSet.Member> members = new ArrayList<>(set.members());
    Map<AlgId, PrivateKey> keys = new LinkedHashMap<>(keysOf(speaker));
    for (SignatureSet.Member member : further) {
      members.add(member);
      keys.put(member.algId(), member.signer().generateKeyPair().privateKey());
    }
    return new IdentitySpeaker(
        new VerifiedBundle(speaker.bundle().content(), signedBundle),
        new SignatureSet("padded", members),
        keys);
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

  private static Signer flipping(SignatureSet.Member member) {
    Signer real = member.signer();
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
