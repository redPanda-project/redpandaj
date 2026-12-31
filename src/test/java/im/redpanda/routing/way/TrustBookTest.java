package im.redpanda.routing.way;

import static im.redpanda.routing.way.TestIds.id;
import static org.assertj.core.api.Assertions.assertThat;

import im.redpanda.identity.KademliaId;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TrustBookTest {

  private final TrustBook book = new TrustBook();
  private final KademliaId a = id(1);

  private void hours(long from, long to, Set<KademliaId> linked) {
    for (long hour = from; hour < to; hour++) {
      book.hourTick(hour, linked, List.of());
    }
  }

  @Test
  void provenAfterFourteenDays() {
    hours(0, TrustBook.PROVEN_HOURS, Set.of(a));
    assertThat(book.proven(a, TrustBook.PROVEN_HOURS - 1)).isFalse();
    assertThat(book.proven(a, TrustBook.PROVEN_HOURS)).isTrue();
  }

  @Test
  void recordedOnlyAfterAnHourLinked() {
    hours(0, 1, Set.of(a));
    assertThat(book.export()).isEmpty();
    hours(1, 2, Set.of(a));
    assertThat(book.export()).hasSize(1);
  }

  @Test
  void missingAnswersCostFastAndNotBeingThereSlowly() {
    hours(0, 2, Set.of(a));
    book.unanswered(a, 2, 0);
    book.unanswered(a, 2, TrustBook.UNANSWERED_GAP_MS);
    assertThat(book.reliable(a)).isTrue();
    book.unanswered(a, 2, 2 * TrustBook.UNANSWERED_GAP_MS);
    assertThat(book.reliable(a)).isFalse();
    hours(2, 40, Set.of(a));
    book.hourTick(40, Set.of(id(2)), List.of(a));
    assertThat(book.export().stream().filter(e -> e.id().equals(a)).findFirst())
        .get()
        .extracting(TrustBook.Entry::points)
        .isEqualTo(TrustBook.START - 15 + 38 - 1);
  }

  @Test
  void aMissingAnswerCostsOnceInTenMinutes() {
    hours(0, 2, Set.of(a));
    book.unanswered(a, 2, 0);
    book.unanswered(a, 2, TrustBook.UNANSWERED_GAP_MS - 1);
    assertThat(book.export().get(0).points()).isEqualTo(TrustBook.START - 5);
    book.unanswered(a, 2, TrustBook.UNANSWERED_GAP_MS);
    assertThat(book.export().get(0).points()).isEqualTo(TrustBook.START - 10);
  }

  @Test
  void ownOutageCostsNothing() {
    hours(0, 2, Set.of(a));
    book.hourTick(2, Set.of(), List.of(a));
    assertThat(book.export().get(0).points()).isEqualTo(TrustBook.START);
  }

  @Test
  void theBookIsBoundedAndKeepsTheProven() {
    book.load(List.of(new TrustBook.Entry(a, 0, 1, 90)));
    for (int i = 0; i < TrustBook.MAX_ENTRIES + 5; i++) {
      book.load(List.of(new TrustBook.Entry(id(2 + i / 200, i % 200), 500, 500 + i, 40)));
    }
    assertThat(book.export()).hasSize(TrustBook.MAX_ENTRIES);
    assertThat(book.proven(a, 1000)).isTrue();
  }

  @Test
  void loadingARecordThatIsThereDropsNoOtherAndBoundsItsValues() {
    for (int i = 0; i < TrustBook.MAX_ENTRIES; i++) {
      book.load(List.of(new TrustBook.Entry(id(2 + i / 200, i % 200), 500, 500 + i, 40)));
    }
    book.load(List.of(new TrustBook.Entry(id(2, 7), 900, 800, 1000)));
    assertThat(book.export()).hasSize(TrustBook.MAX_ENTRIES);
    assertThat(book.export())
        .contains(new TrustBook.Entry(id(2, 7), 800, 800, TrustBook.MAX_POINTS));
  }
}
