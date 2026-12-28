package im.redpanda.crypto.suite;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * The registry rows a build ships: suites per layer, the signature scheme, the named signature
 * sets, anchor sets and root profiles, and the names of the algorithms they use. Immutable and safe
 * for concurrent use.
 *
 * <p><b>Unknown ids.</b> The lookups return an empty {@link Optional} instead of throwing. A suite
 * id that reaches a lookup comes from the wire — a peer's offer, a suite-tagged object — so "this
 * build does not ship it" is an ordinary outcome, not a programming error: the suite selector of
 * phase 2 skips such ids, a codec drops the object. An {@code Optional} makes every caller decide,
 * and nothing unchecked can escape on a reader thread.
 *
 * <p><b>Test-only ids.</b> {@code 0xFF00}-{@code 0xFFFF} are rejected by {@link Builder#build()}
 * unless the builder was explicitly opened for them with {@code Builder.allowTestOnlySuites()},
 * which is package-private: only this package (and its test twin, {@code TestSuites}) can do that.
 * {@code StandardSuites}, the production path, never does.
 */
public final class SuiteRegistry {

  private final Map<SuiteId, LinkSuite> link;
  private final Map<SuiteId, OnionSuite> onion;
  private final Map<SuiteId, E2eSuite> e2e;
  private final SignatureScheme signature;
  private final Map<String, SignatureSet> signatureSets;
  private final Map<String, SignatureSet> anchorSets;
  private final Map<AlgId, String> algorithmNames;
  private final Map<String, Digest> fixedPurpose;
  private final BundleLimits bundleLimits;
  private final Map<Integer, RootSignatureSet> rootProfiles;
  private final PolicyLimits policyLimits;
  private final long maxReturnPathLifetimeSeconds;
  private final List<Suite> suites;

  private SuiteRegistry(Builder builder) {
    this.link = Collections.unmodifiableMap(new LinkedHashMap<>(builder.link));
    this.onion = Collections.unmodifiableMap(new LinkedHashMap<>(builder.onion));
    this.e2e = Collections.unmodifiableMap(new LinkedHashMap<>(builder.e2e));
    this.signature = builder.signature;
    this.signatureSets = Collections.unmodifiableMap(new LinkedHashMap<>(builder.signatureSets));
    this.anchorSets = Collections.unmodifiableMap(new LinkedHashMap<>(builder.anchorSets));
    this.algorithmNames = Collections.unmodifiableMap(new LinkedHashMap<>(builder.algorithmNames));
    this.fixedPurpose = Collections.unmodifiableMap(new LinkedHashMap<>(builder.fixedPurpose));
    this.bundleLimits = builder.bundleLimits;
    this.rootProfiles = Collections.unmodifiableMap(new LinkedHashMap<>(builder.rootProfiles));
    this.policyLimits = builder.policyLimits;
    this.maxReturnPathLifetimeSeconds = builder.maxReturnPathLifetimeSeconds;
    List<Suite> all = new ArrayList<>();
    all.addAll(link.values());
    all.addAll(onion.values());
    all.addAll(e2e.values());
    this.suites = List.copyOf(all);
  }

  /** The LINK suite with this id, or empty if this registry does not ship it. */
  public Optional<LinkSuite> link(SuiteId id) {
    return Optional.ofNullable(link.get(id));
  }

  /** The ONION suite with this id, or empty if this registry does not ship it. */
  public Optional<OnionSuite> onion(SuiteId id) {
    return Optional.ofNullable(onion.get(id));
  }

  /**
   * Reads a suite id ({@link SuiteId#ENCODED_LENGTH} bytes, the caller checks that they are there)
   * and returns the ONION suite it names, or empty if this registry does not ship it. The reading
   * half of {@link OnionSuite#writeId}.
   */
  public Optional<OnionSuite> readOnion(ByteBuffer buffer) {
    return onion(SuiteId.readFrom(buffer));
  }

  /** The E2E suite with this id, or empty if this registry does not ship it. */
  public Optional<E2eSuite> e2e(SuiteId id) {
    return Optional.ofNullable(e2e.get(id));
  }

  /** The ids of all suites of a layer, in registry order. */
  public List<SuiteId> shipped(Layer layer) {
    Objects.requireNonNull(layer, "layer");
    return suites.stream().filter(suite -> suite.layer() == layer).map(Suite::id).toList();
  }

  /** Every row: LINK, then ONION, then E2E, each in registry order. */
  public List<Suite> suites() {
    return suites;
  }

  /** The signature scheme (phase 1: exactly one, see {@link SignatureScheme}). */
  public SignatureScheme signature() {
    return signature;
  }

  /**
   * The signature set of SPEC-crypto-agility §2.3 with this name ({@code S-C}, {@code S-H}), or
   * empty if this registry does not ship it.
   */
  public Optional<SignatureSet> signatureSet(String name) {
    return Optional.ofNullable(signatureSets.get(Objects.requireNonNull(name, "name")));
  }

  /** Every signature set, in registry order. */
  public List<SignatureSet> signatureSetsInOrder() {
    return List.copyOf(signatureSets.values());
  }

  /**
   * The anchor set of SPEC-crypto-agility §3.1 with this name, or empty if this registry does not
   * ship it.
   */
  public Optional<SignatureSet> anchorSet(String name) {
    return Optional.ofNullable(anchorSets.get(Objects.requireNonNull(name, "name")));
  }

  /**
   * The anchor set whose algorithms are exactly these, given in ascending order, or empty if there
   * is none (SPEC-crypto-agility §3.1 rule (b)).
   */
  public Optional<SignatureSet> anchorSetOf(List<AlgId> ascendingAlgIds) {
    return anchorSets.values().stream()
        .filter(set -> set.algIds().equals(ascendingAlgIds))
        .findFirst();
  }

  /**
   * The signature set whose algorithms are exactly these, given in ascending order, or empty if
   * there is none: what a key bundle's {@code sig_keys} form.
   */
  public Optional<SignatureSet> signatureSetOf(List<AlgId> ascendingAlgIds) {
    return signatureSets.values().stream()
        .filter(set -> set.algIds().equals(ascendingAlgIds))
        .findFirst();
  }

  /**
   * The verifying half of a signature algorithm that a signature or anchor set of this registry
   * uses, or empty.
   */
  public Optional<Verifier> verifier(AlgId algId) {
    return Stream.concat(signatureSets.values().stream(), anchorSets.values().stream())
        .flatMap(set -> set.members().stream())
        .filter(member -> member.algId().equals(algId))
        .map(SignatureSet.Member::verifier)
        .findFirst();
  }

  /** The key agreement of an ONION row with this algorithm (a static hop key), or empty. */
  public Optional<DiffieHellman> onionKeyAgreement(AlgId algId) {
    return onion.values().stream()
        .map(OnionSuite::keyAgreement)
        .filter(port -> port.algId().equals(algId))
        .findFirst();
  }

  /**
   * The limits and lifetimes of key bundles.
   *
   * @throws IllegalStateException if this registry was built without them
   */
  public BundleLimits bundleLimits() {
    if (bundleLimits == null) {
      throw new IllegalStateException("crypto registry: no bundle limits registered");
    }
    return bundleLimits;
  }

  /**
   * The longest time, in seconds, a return path may live after it was built. A hop keeps a replaced
   * onion key that long beyond the last bundle that carried it.
   *
   * @throws IllegalStateException if this registry was built without it
   */
  public long maxReturnPathLifetimeSeconds() {
    if (maxReturnPathLifetimeSeconds <= 0) {
      throw new IllegalStateException("crypto registry: no return path lifetime registered");
    }
    return maxReturnPathLifetimeSeconds;
  }

  /**
   * The algorithms of the root profile with this id, or empty if this registry does not ship it
   * (the id comes from a policy, so this is an ordinary outcome).
   */
  public Optional<RootSignatureSet> rootProfile(int id) {
    return Optional.ofNullable(rootProfiles.get(id));
  }

  /**
   * The limits of signed policies.
   *
   * @throws IllegalStateException if this registry was built without them
   */
  public PolicyLimits policyLimits() {
    if (policyLimits == null) {
      throw new IllegalStateException("crypto registry: no policy limits registered");
    }
    return policyLimits;
  }

  /** Every root profile, in registry order. */
  Map<Integer, RootSignatureSet> rootProfiles() {
    return rootProfiles;
  }

  /** Every signature set, in registry order; for the generated registry files. */
  Map<String, SignatureSet> signatureSets() {
    return signatureSets;
  }

  /** Every anchor set, in registry order; for the generated registry files. */
  Map<String, SignatureSet> anchorSets() {
    return anchorSets;
  }

  /**
   * The digest of a fixed purpose (SPEC-crypto-agility §8.2: {@code fingerprint}, {@code
   * proofOfWork}, {@code negativeCache}, {@code updateDigest}; §3.3: {@code nodeSeedExpansion}), or
   * empty for a purpose this registry does not define.
   */
  public Optional<Digest> fixedPurposeDigest(String purpose) {
    return Optional.ofNullable(fixedPurpose.get(Objects.requireNonNull(purpose, "purpose")));
  }

  /** Every fixed purpose with its digest, in registry order; for the generated registry files. */
  Map<String, Digest> fixedPurposeDigests() {
    return fixedPurpose;
  }

  /**
   * The name this registry was given for an algorithm; empty for an id nobody named. Every
   * algorithm a row of this registry uses has a name ({@link Builder#build()} checks that); an
   * algorithm that was named without being used by a row is answered as well. Meant for the
   * generated registry files and for log and error texts, never for decisions.
   */
  public Optional<String> algorithmName(AlgId algId) {
    return Optional.ofNullable(algorithmNames.get(algId));
  }

  /** Starts an empty registry. */
  public static Builder builder() {
    return new Builder();
  }

  /** Collects rows; not thread-safe, used once. */
  public static final class Builder {

    private final Map<SuiteId, LinkSuite> link = new LinkedHashMap<>();
    private final Map<SuiteId, OnionSuite> onion = new LinkedHashMap<>();
    private final Map<SuiteId, E2eSuite> e2e = new LinkedHashMap<>();
    private final Map<AlgId, String> algorithmNames = new LinkedHashMap<>();
    private final Map<String, Digest> fixedPurpose = new LinkedHashMap<>();
    private final Map<String, SignatureSet> signatureSets = new LinkedHashMap<>();
    private final Map<String, SignatureSet> anchorSets = new LinkedHashMap<>();
    private SignatureScheme signature;
    private BundleLimits bundleLimits;
    private final Map<Integer, RootSignatureSet> rootProfiles = new LinkedHashMap<>();
    private PolicyLimits policyLimits;
    private long maxReturnPathLifetimeSeconds;
    private boolean testOnlySuitesAllowed;

    private Builder() {}

    /**
     * Takes over every row, the signature scheme, the signature and anchor sets, the fixed-purpose
     * digests, the algorithm names, the bundle and policy limits, the return path lifetime and the
     * root profiles of another registry.
     */
    public Builder from(SuiteRegistry registry) {
      registry.signatureSets.values().forEach(this::signatureSet);
      registry.anchorSets.values().forEach(this::anchorSet);
      registry.link.values().forEach(this::link);
      registry.onion.values().forEach(this::onion);
      registry.e2e.values().forEach(this::e2e);
      registry.algorithmNames.forEach(this::algorithm);
      registry.fixedPurpose.forEach(this::fixedPurpose);
      this.bundleLimits = registry.bundleLimits;
      registry.rootProfiles.values().forEach(this::rootProfile);
      this.policyLimits = registry.policyLimits;
      this.maxReturnPathLifetimeSeconds = registry.maxReturnPathLifetimeSeconds;
      return signature(registry.signature);
    }

    /**
     * Adds a LINK row.
     *
     * @throws IllegalArgumentException if the layer already has a row with this id
     */
    public Builder link(LinkSuite suite) {
      return add(link, suite);
    }

    /**
     * Adds an ONION row.
     *
     * @throws IllegalArgumentException if the layer already has a row with this id
     */
    public Builder onion(OnionSuite suite) {
      return add(onion, suite);
    }

    /**
     * Adds an E2E row.
     *
     * @throws IllegalArgumentException if the layer already has a row with this id
     */
    public Builder e2e(E2eSuite suite) {
      return add(e2e, suite);
    }

    /** Sets the limits and lifetimes of key bundles. */
    public Builder bundleLimits(BundleLimits limits) {
      this.bundleLimits = Objects.requireNonNull(limits, "limits");
      return this;
    }

    /** Sets the longest lifetime of a return path, in seconds; positive. */
    public Builder maxReturnPathLifetimeSeconds(long seconds) {
      if (seconds <= 0) {
        throw new IllegalArgumentException("the return path lifetime must be positive: " + seconds);
      }
      this.maxReturnPathLifetimeSeconds = seconds;
      return this;
    }

    /** Sets the limits of signed policies. */
    public Builder policyLimits(PolicyLimits limits) {
      this.policyLimits = Objects.requireNonNull(limits, "limits");
      return this;
    }

    /**
     * Adds a root profile.
     *
     * @throws IllegalArgumentException if a root profile of this id or name already exists
     */
    public Builder rootProfile(RootSignatureSet profile) {
      Objects.requireNonNull(profile, "profile");
      if (rootProfiles.containsKey(profile.profileId())
          || rootProfiles.values().stream().anyMatch(p -> p.name().equals(profile.name()))) {
        throw new IllegalArgumentException(
            "crypto registry: a root profile with id "
                + profile.profileId()
                + " or name "
                + profile.name()
                + " already exists");
      }
      rootProfiles.put(profile.profileId(), profile);
      return this;
    }

    /** Sets the signature scheme; a registry has exactly one in phase 1. */
    public Builder signature(SignatureScheme scheme) {
      this.signature = Objects.requireNonNull(scheme, "scheme");
      return this;
    }

    /**
     * Adds a signature set (SPEC-crypto-agility §2.3); sets keep the order in which they were
     * added.
     *
     * @throws IllegalArgumentException if a signature or anchor set of this name already exists
     */
    public Builder signatureSet(SignatureSet set) {
      return addSet(signatureSets, set);
    }

    /**
     * Adds an anchor set (SPEC-crypto-agility §3.1 rule (b)): an algorithm set a node anchor may
     * have.
     *
     * @throws IllegalArgumentException if a signature or anchor set of this name already exists
     */
    public Builder anchorSet(SignatureSet set) {
      return addSet(anchorSets, set);
    }

    private Builder addSet(Map<String, SignatureSet> sets, SignatureSet set) {
      Objects.requireNonNull(set, "set");
      if (signatureSets.containsKey(set.name()) || anchorSets.containsKey(set.name())) {
        throw new IllegalArgumentException(
            "crypto registry: a signature or anchor set named " + set.name() + " already exists");
      }
      sets.put(set.name(), set);
      return this;
    }

    /**
     * Sets the digest of a fixed purpose (SPEC-crypto-agility §8.2); purposes keep the order in
     * which they were first set.
     *
     * @throws IllegalArgumentException if the purpose already has a digest of another algorithm
     */
    public Builder fixedPurpose(String purpose, Digest digest) {
      Objects.requireNonNull(purpose, "purpose");
      Objects.requireNonNull(digest, "digest");
      Digest previous = fixedPurpose.putIfAbsent(purpose, digest);
      if (previous != null && !previous.algId().equals(digest.algId())) {
        throw new IllegalArgumentException(
            "crypto registry: fixed purpose "
                + purpose
                + " already uses "
                + previous.algId()
                + ", not "
                + digest.algId());
      }
      return this;
    }

    /**
     * Names an algorithm. Every algorithm a row uses must be named, so that the generated registry
     * never shows a bare number.
     *
     * @throws IllegalArgumentException if the id already has a different name
     */
    public Builder algorithm(AlgId algId, String name) {
      Objects.requireNonNull(algId, "algId");
      Objects.requireNonNull(name, "name");
      String previous = algorithmNames.putIfAbsent(algId, name);
      if (previous != null && !previous.equals(name)) {
        throw new IllegalArgumentException(
            "algorithm " + algId + " is already named '" + previous + "', not '" + name + "'");
      }
      return this;
    }

    /**
     * Opens this builder for suite ids of the test-only range {@code 0xFF00}-{@code 0xFFFF}.
     * <b>Tests only</b>: a registry built this way must never be the one a node runs with.
     * Package-private on purpose, so that no code outside this package can open a builder; tests of
     * other packages get their registry from {@code TestSuites} in the test tree.
     */
    Builder allowTestOnlySuites() {
      this.testOnlySuitesAllowed = true;
      return this;
    }

    /**
     * Builds the immutable registry.
     *
     * @throws IllegalStateException if the signature scheme is missing, an algorithm has no name,
     *     or a test-only suite id was added to a builder that was not opened for the test-only
     *     range
     */
    public SuiteRegistry build() {
      if (signature == null) {
        throw new IllegalStateException("crypto registry: no signature scheme registered");
      }
      SuiteRegistry registry = new SuiteRegistry(this);
      for (Suite suite : registry.suites) {
        if (suite.id().isTestOnly() && !testOnlySuitesAllowed) {
          throw new IllegalStateException(
              "crypto registry: suite id "
                  + suite.id()
                  + " ("
                  + suite.name()
                  + ") is in the test-only range 0xFF00-0xFFFF and is rejected by production"
                  + " registries");
        }
      }
      for (AlgId algId : RegistryAlgorithms.idsOf(registry)) {
        if (!algorithmNames.containsKey(algId)) {
          throw new IllegalStateException(
              "crypto registry: algorithm " + algId + " is used by a row but has no name");
        }
      }
      return registry;
    }

    private <S extends Suite> Builder add(Map<SuiteId, S> rows, S suite) {
      Objects.requireNonNull(suite, "suite");
      S previous = rows.putIfAbsent(suite.id(), suite);
      if (previous != null) {
        throw new IllegalArgumentException(
            "crypto registry: layer "
                + suite.layer()
                + " already has a suite "
                + suite.id()
                + " ("
                + previous.name()
                + ")");
      }
      return this;
    }
  }
}
