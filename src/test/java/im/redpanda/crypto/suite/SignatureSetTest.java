package im.redpanda.crypto.suite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import im.redpanda.crypto.AlgId;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * {@link SignatureSet} itself: the signed bytes {@code rp-sig-v1} (known answers, so the Dart
 * client can match them byte for byte) and what the constructor accepts.
 */
class SignatureSetTest {

  private final SuiteRegistry standard = TestSuites.standardRegistry();

  /** "rp-sig-v1" || u8(3) || "ctx" || u16(2) || u16(0x0201) || u16(0x0203) || "msg" for S-H. */
  @Test
  void signedBytesKnownAnswerForSH() {
    SignatureSet sh = standard.signatureSet("S-H").orElseThrow();
    byte[] signed =
        sh.signedBytes(
            "ctx".getBytes(StandardCharsets.US_ASCII), "msg".getBytes(StandardCharsets.US_ASCII));

    assertThat(HexFormat.of().formatHex(signed))
        .isEqualTo("72702d7369672d7631" + "03" + "637478" + "0002" + "0201" + "0203" + "6d7367");
  }

  @Test
  void signedBytesKnownAnswersForSCAndTheAnchorSet() {
    SignatureSet sc = standard.signatureSet("S-C").orElseThrow();
    SignatureSet anchor = standard.anchorSet("anchor-node-v1").orElseThrow();

    assertThat(HexFormat.of().formatHex(sc.signedBytes(new byte[] {0x00}, new byte[0])))
        .isEqualTo("72702d7369672d7631" + "01" + "00" + "0001" + "0201");
    assertThat(HexFormat.of().formatHex(anchor.signedBytes(new byte[0], new byte[] {(byte) 0xFF})))
        .isEqualTo("72702d7369672d7631" + "00" + "0003" + "0201" + "0203" + "0210" + "ff");
  }

  @Test
  void membersAreKeptAscendingWhateverTheyAreGivenIn() {
    SignatureSet anchor = standard.anchorSet("anchor-node-v1").orElseThrow();
    List<SignatureSet.Member> members = anchor.members();

    SignatureSet reversed = new SignatureSet("x", members.reversed());

    assertThat(reversed.algIds()).isEqualTo(anchor.algIds());
    assertThat(reversed.algIds())
        .containsExactly(AlgId.of(0x0201), AlgId.of(0x0203), AlgId.of(0x0210));
  }

  @Test
  void theConstructorRejectsDuplicatesEmptySetsBlankNamesAndMismatchedHalves() {
    List<SignatureSet.Member> members =
        standard.anchorSet("anchor-node-v1").orElseThrow().members();

    assertThatThrownBy(() -> new SignatureSet("x", List.of(members.get(0), members.get(0))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("twice");
    assertThatThrownBy(() -> new SignatureSet("x", List.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new SignatureSet(" ", members))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> new SignatureSet.Member(members.get(0).signer(), members.get(1).verifier()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("different algorithms");
  }

  @Test
  void theRegistryRejectsTwoSetsOfOneName() {
    SignatureSet sc = standard.signatureSet("S-C").orElseThrow();

    assertThatThrownBy(() -> SuiteRegistry.builder().signatureSet(sc).anchorSet(sc))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("S-C");
    assertThatThrownBy(() -> SuiteRegistry.builder().signatureSet(sc).signatureSet(sc))
        .isInstanceOf(IllegalArgumentException.class);
  }

  /**
   * Review 08 finding 4: every signature set and every anchor set of the production registry runs
   * {@link SignatureSetContract} (SPEC-crypto-agility §8.2, round trips over every registry row).
   * The contract classes are found on the test classpath, not listed here, so a new set without a
   * contract class turns this red.
   */
  @Test
  void everyRegisteredSetHasAContractTest() throws ReflectiveOperationException {
    Set<String> registered = new TreeSet<>();
    standard.signatureSets().keySet().forEach(name -> registered.add("signature set " + name));
    standard.anchorSets().keySet().forEach(name -> registered.add("anchor set " + name));

    Set<String> covered = new TreeSet<>();
    for (JavaClass javaClass :
        new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.ONLY_INCLUDE_TESTS)
            .importPackagesOf(SignatureSetContract.class)) {
      if (!javaClass.isAssignableTo(SignatureSetContract.class)
          || javaClass.getModifiers().contains(JavaModifier.ABSTRACT)) {
        continue;
      }
      SignatureSetContract contract =
          (SignatureSetContract) javaClass.reflect().getDeclaredConstructor().newInstance();
      SignatureSet set = contract.set();
      String kind;
      SignatureSet registeredSet;
      if (standard.signatureSets().containsKey(set.name())) {
        kind = "signature set ";
        registeredSet = standard.signatureSets().get(set.name());
      } else {
        kind = "anchor set ";
        registeredSet = standard.anchorSets().get(set.name());
      }
      assertThat(registeredSet)
          .as("%s tests %s, which is not a set of the production registry", javaClass, set)
          .isNotNull();
      assertThat(set.algIds()).as("%s", javaClass).isEqualTo(registeredSet.algIds());
      assertThat(covered.add(kind + set.name()))
          .as("two contract classes for %s", set.name())
          .isTrue();
    }

    assertThat(covered)
        .as("add a SignatureSetContract subclass for every registered set")
        .isEqualTo(registered)
        .isNotEmpty();
  }
}
