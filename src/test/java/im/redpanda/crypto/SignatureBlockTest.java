package im.redpanda.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

/** {@link SignatureBlock}: strictly ascending, no duplicates, defensive copies. */
class SignatureBlockTest {

  private static final AlgId LOW = AlgId.of(0x0201);
  private static final AlgId MID = AlgId.of(0x0203);
  private static final AlgId HIGH = AlgId.of(0x8000);

  @Test
  void acceptsStrictlyAscendingEntriesComparedAsUnsigned() {
    SignatureBlock block =
        new SignatureBlock(
            List.of(
                new SignatureBlock.Entry(LOW, new byte[] {1}),
                new SignatureBlock.Entry(MID, new byte[] {2}),
                new SignatureBlock.Entry(HIGH, new byte[] {3})));

    assertThat(block.algIds()).containsExactly(LOW, MID, HIGH);
    assertThat(block.size()).isEqualTo(3);
    assertThat(new SignatureBlock(List.of())).extracting(SignatureBlock::size).isEqualTo(0);
  }

  @Test
  void rejectsUnsortedAndDuplicateEntries() {
    SignatureBlock.Entry low = new SignatureBlock.Entry(LOW, new byte[] {1});
    SignatureBlock.Entry high = new SignatureBlock.Entry(HIGH, new byte[] {2});

    assertThatThrownBy(() -> new SignatureBlock(List.of(high, low)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("ascending");
    assertThatThrownBy(() -> new SignatureBlock(List.of(low, low)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(
            () -> new SignatureBlock(List.of(low, new SignatureBlock.Entry(LOW, new byte[] {9}))))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void copiesSignatureBytesInAndOut() {
    byte[] signature = {1, 2, 3};
    SignatureBlock.Entry entry = new SignatureBlock.Entry(LOW, signature);
    signature[0] = 9;
    entry.signature()[1] = 9;

    assertThat(entry.signature()).containsExactly(1, 2, 3);
    SignatureBlock block = new SignatureBlock(List.of(entry));
    assertThatThrownBy(() -> block.entries().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThat(block)
        .isEqualTo(
            new SignatureBlock(List.of(new SignatureBlock.Entry(LOW, new byte[] {1, 2, 3}))));
  }
}
