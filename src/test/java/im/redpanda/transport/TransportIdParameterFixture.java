package im.redpanda.transport;

import im.redpanda.crypto.AlgId;
import im.redpanda.crypto.PublicIdConstantsFixture;
import java.util.HashMap;
import java.util.Map;

/**
 * Deliberate offender for {@code BoundedContextArchitectureTest}: a {@code transport} class that
 * keeps algorithm ids it was handed as a parameter ({@code PublicIdConstantsFixture.eachId}) in a
 * map or only inside a lambda. It reads no field and calls no method that yields an id, so only the
 * rule against any reference to {@code AlgId} sees it. Test source only, so it never reaches the
 * production class set the real rules check.
 */
public final class TransportIdParameterFixture {

  private final Map<AlgId, String> namesById = new HashMap<>();

  public void collectNames() {
    PublicIdConstantsFixture.eachId(id -> namesById.put(id, "known"));
  }

  /** No field, no parameter, no access names {@code AlgId}: the id lives in the lambda only. */
  public void printIds(StringBuilder out) {
    PublicIdConstantsFixture.eachId(id -> out.append(String.valueOf(id)));
  }

  public String nameOf(AlgId id) {
    return namesById.get(id);
  }
}
