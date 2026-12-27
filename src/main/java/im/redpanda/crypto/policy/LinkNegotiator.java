package im.redpanda.crypto.policy;

import im.redpanda.crypto.Layer;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.proto.CryptoProtoCodec;
import im.redpanda.crypto.suite.LinkSuite;
import im.redpanda.crypto.suite.SuiteRegistry;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * The LINK suite negotiation of one handshake in the numbers of the hello fields, so that the
 * protocol code never holds a suite id. Only rows with a KEM take part. The rules of selection are
 * those of {@link SuiteSelector}.
 */
public final class LinkNegotiator {

  private final SuiteRegistry registry;
  private final PolicyView policy;

  /**
   * @param policy one fixed state of the policy for the whole handshake, such as {@code
   *     PolicyService.current()}. Not the live service: its answers change when a policy is
   *     applied, so that {@link #offer} and {@link #preferred} could disagree.
   */
  public LinkNegotiator(SuiteRegistry registry, PolicyView policy) {
    this.registry = registry;
    this.policy = policy;
  }

  /** What a dialer offers, preferred first. */
  public List<Integer> offer() {
    return numbers(SuiteSelector.offer(policy, Layer.LINK));
  }

  /** The suite of the first entry of {@link #offer}: the one a dialer sends a key share for. */
  public Optional<NegotiatedSuite> preferred() {
    return SuiteSelector.offer(policy, Layer.LINK).stream()
        .flatMap(id -> overKem(id).stream())
        .findFirst()
        .map(NegotiatedSuite::new);
  }

  /** Everything this side would accept, preference order. */
  public List<Integer> acceptance() {
    return numbers(policy.acceptanceOrder(Layer.LINK));
  }

  /**
   * The first suite of the own acceptance order that was offered; empty if there is none. Ids this
   * build does not ship are skipped.
   *
   * @param offered the suite numbers of a received {@code ClientHello}
   * @throws GeneralSecurityException if a number is no unsigned 16-bit value or appears twice
   */
  public Optional<NegotiatedSuite> select(List<Integer> offered) throws GeneralSecurityException {
    Set<SuiteId> seen = new LinkedHashSet<>();
    for (int number : offered) {
      if (!seen.add(CryptoProtoCodec.suiteId(number))) {
        throw new GeneralSecurityException("suite offered twice");
      }
    }
    List<SuiteId> usable = seen.stream().filter(id -> overKem(id).isPresent()).toList();
    return SuiteSelector.select(usable, policy, Layer.LINK)
        .flatMap(this::overKem)
        .map(NegotiatedSuite::new);
  }

  /** Whether {@code number} of a hello field names the negotiated suite. */
  public boolean names(NegotiatedSuite selected, int number) {
    return CryptoProtoCodec.wireValue(selected.suite().id()) == number;
  }

  /** The check both sides repeat after authentication, against the policy in force by then. */
  public boolean stillAcceptable(NegotiatedSuite selected, PolicyView current) {
    return SuiteSelector.stillAcceptable(selected.suite().id(), current, Layer.LINK);
  }

  /** The registry name of the suite, for the log. */
  public String name(NegotiatedSuite selected) {
    return selected.suite().name();
  }

  /** Whether the suite is on its way out: still accepted, to be logged. */
  public boolean isSunset(NegotiatedSuite selected, PolicyView current) {
    return current.stateOf(selected.suite().id()).equals(SuiteState.SUNSET);
  }

  private Optional<LinkSuite> overKem(SuiteId id) {
    return registry.link(id).filter(LinkSuite::usesKem);
  }

  private List<Integer> numbers(List<SuiteId> ids) {
    List<Integer> numbers = new ArrayList<>(ids.size());
    for (SuiteId id : ids) {
      if (overKem(id).isPresent()) {
        numbers.add(CryptoProtoCodec.wireValue(id));
      }
    }
    return numbers;
  }
}
