package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import im.redpanda.crypto.Aead;
import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.AlgorithmProvider;
import im.redpanda.crypto.DiffieHellman;
import im.redpanda.crypto.Digest;
import im.redpanda.crypto.Kdf;
import im.redpanda.crypto.Kem;
import im.redpanda.crypto.Layer;
import im.redpanda.crypto.Signer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.Verifier;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** {@link Protocol23Suites}: one suite per layer from the one registered provider. */
class Protocol23SuitesTest {

  @Test
  void eachAccessorReturnsTheProtocol23SuiteOfItsLayer() {
    SuiteRegistry registry = Protocol23Suites.registry();

    assertThat(registry.shipped(Layer.LINK))
        .containsExactly(Protocol23Suites.link().id(), StandardSuites.L_H1, StandardSuites.L_H2);
    assertThat(registry.shipped(Layer.ONION))
        .containsExactly(Protocol23Suites.onion().id(), StandardSuites.O_C2);
    assertThat(registry.shipped(Layer.E2E)).containsExactly(Protocol23Suites.e2e().id());
    assertThat(registry.link(Protocol23Suites.link().id())).containsSame(Protocol23Suites.link());
    assertThat(registry.onion(Protocol23Suites.onion().id()))
        .containsSame(Protocol23Suites.onion());
    assertThat(registry.e2e(Protocol23Suites.e2e().id())).containsSame(Protocol23Suites.e2e());
    assertThat(Protocol23Suites.signature()).isSameAs(registry.signature());
    assertThat(Protocol23Suites.link().name()).isEqualTo("L-P23");
    assertThat(Protocol23Suites.onion().name()).isEqualTo("O-C1");
    assertThat(Protocol23Suites.e2e().name()).isEqualTo("E-C1");
    assertThat(Protocol23Suites.signature().name()).isEqualTo("S-C");
  }

  /**
   * The protocol-24 rows L-H1, L-H2 and O-C2 are registered but must not change what protocol 23
   * gets: the accessors pick their rows by id, not as "the first row of the layer". Pinned to the
   * numbers and the algorithm ids protocol 23 runs on the wire.
   */
  @Test
  void theProtocol24RowsDoNotChangeTheProtocol23Answers() {
    LinkSuite link = Protocol23Suites.link();
    OnionSuite onion = Protocol23Suites.onion();
    E2eSuite e2e = Protocol23Suites.e2e();

    assertThat(link.id()).isEqualTo(SuiteId.of(0x0100));
    assertThat(link.usesKem()).isFalse();
    assertThat(link.keyAgreement().algId()).isEqualTo(AlgId.of(0x0181));
    assertThat(link.aead().algId()).isEqualTo(AlgId.of(0x0301));
    assertThat(link.kdf().algId()).isEqualTo(AlgId.of(0x0401));
    assertThat(onion.id()).isEqualTo(SuiteId.of(0x0201));
    assertThat(onion.keyAgreement().algId()).isEqualTo(AlgId.of(0x0181));
    assertThat(onion.aead().algId()).isEqualTo(AlgId.of(0x0301));
    assertThat(onion.kdf().algId()).isEqualTo(AlgId.of(0x0401));
    assertThat(onion.cellSize()).isEqualTo(2048);
    assertThat(e2e.id()).isEqualTo(SuiteId.of(0x0301));
    assertThat(e2e.keyAgreement().algId()).isEqualTo(AlgId.of(0x0181));
    assertThat(e2e.aead().algId()).isEqualTo(AlgId.of(0x0301));
    assertThat(e2e.kdf().algId()).isEqualTo(AlgId.of(0x0401));
    assertThat(Protocol23Suites.signature().algId()).isEqualTo(AlgId.of(0x0201));
    assertThat(StandardSuites.PROTOCOL_23_ROWS)
        .containsExactlyInAnyOrder(link.id(), onion.id(), e2e.id());
  }

  /** §3.3: the node seed expansion is the registry's fixed purpose, SHA-256 under protocol 23. */
  @Test
  void theNodeSeedExpansionIsTheRegistryValue() {
    Digest expansion = Protocol23Suites.nodeSeedExpansion();

    assertThat(Protocol23Suites.registry().fixedPurposeDigest(StandardSuites.NODE_SEED_EXPANSION))
        .containsSame(expansion);
    assertThat(expansion.algId()).isEqualTo(AlgId.of(0x0501));
    assertThat(expansion.length()).isEqualTo(32);
  }

  @Test
  void everyThreadSeesTheSameInstances() {
    Set<Integer> identities =
        IntStream.range(0, 64)
            .parallel()
            .map(
                i ->
                    System.identityHashCode(Protocol23Suites.link())
                        ^ System.identityHashCode(Protocol23Suites.signature()))
            .boxed()
            .collect(Collectors.toSet());

    assertThat(identities).hasSize(1);
  }

  /** J2-6: the one-line report names every cause down to the root, with its class. */
  @Test
  void aFailureIsDescribedWithItsWholeCauseChain() {
    Exception root = new java.io.IOException("root");
    Exception failure =
        new IllegalStateException("outer", new IllegalArgumentException("middle", root));

    assertThat(Protocol23Suites.describe(failure))
        .isEqualTo(
            "java.lang.IllegalStateException: outer; caused by"
                + " java.lang.IllegalArgumentException: middle; caused by java.io.IOException:"
                + " root");
  }

  @Test
  void aCyclicCauseChainIsDescribedOnce() {
    RuntimeException first = new RuntimeException("first");
    RuntimeException second = new RuntimeException("second", first);
    first.initCause(second);

    assertThat(Protocol23Suites.describe(first))
        .isEqualTo(
            "java.lang.RuntimeException: first; caused by java.lang.RuntimeException: second");
  }

  @Test
  void exactlyOneProviderIsAccepted() {
    AlgorithmProvider only = new FirstProvider();

    assertThat(Protocol23Suites.sole(List.of(only))).isSameAs(only);
  }

  @Test
  void noProviderIsAClearError() {
    assertThatThrownBy(() -> Protocol23Suites.sole(List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no AlgorithmProvider registered")
        .hasMessageContaining("META-INF/services/im.redpanda.crypto.AlgorithmProvider");
  }

  @Test
  void severalProvidersAreAClearErrorThatNamesThem() {
    assertThatThrownBy(
            () -> Protocol23Suites.sole(List.of(new FirstProvider(), new SecondProvider())))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("exactly one AlgorithmProvider expected, found 2")
        .hasMessageContaining(FirstProvider.class.getName())
        .hasMessageContaining(SecondProvider.class.getName());
  }

  private static class FirstProvider implements AlgorithmProvider {

    @Override
    public Optional<Kem> kem(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<DiffieHellman> diffieHellman(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<Signer> signer(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<Verifier> verifier(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<Aead> aead(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<Kdf> kdf(AlgId algId) {
      return Optional.empty();
    }

    @Override
    public Optional<Digest> digest(AlgId algId) {
      return Optional.empty();
    }
  }

  private static final class SecondProvider extends FirstProvider {}
}
