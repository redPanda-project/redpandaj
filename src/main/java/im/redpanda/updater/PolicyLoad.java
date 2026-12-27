package im.redpanda.updater;

import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.Fingerprint;
import im.redpanda.crypto.identity.SigSetPolicy;
import im.redpanda.crypto.policy.AppliedPolicy;
import im.redpanda.crypto.policy.LinkNegotiator;
import im.redpanda.crypto.policy.PolicyDecision;
import im.redpanda.crypto.policy.PolicyResult;
import im.redpanda.crypto.policy.PolicySigning;
import im.redpanda.crypto.suite.SuiteRegistry;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.transport.v24.FrameReaderV24;
import im.redpanda.transport.v24.FrameTypeV24;
import im.redpanda.transport.v24.HandshakeCodecV24;
import im.redpanda.transport.v24.HandshakeRejectedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.updater.PolicyToolFiles.Failure;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * {@code PolicyTool load}: hands a signed policy to a running node. The tool connects as a light
 * client whose own policy is that one, so the handshake itself delivers it: the {@code PolicyOffer}
 * of the higher epoch, without a suite in common after the {@code Alert} of the node. The node
 * gives a light client no further rights; a policy counts by its root signatures alone.
 *
 * <p>Confirmation: for {@link #CONFIRM_WINDOW} the tool connects anew with the baseline of the root
 * as its own policy and compares the {@code PolicyOffer} (or the {@code Alert}) of the node with
 * what it sent. That holds also if the handshake fails afterwards.
 *
 * <p>With {@code --fingerprint} the policy is sent only after the node has proven that identity.
 * Every connection has a deadline, and the handshake bounds what is read from it.
 */
final class PolicyLoad {

  static final int DONE = 0;
  static final int REFUSED = 1;
  static final int SAME_EPOCH_OTHER_POLICY = 3;
  static final int HIGHER_EPOCH = 4;
  static final int NOT_CONFIRMED = 5;
  static final int WRONG_NODE = 6;

  static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
  static final Duration HANDSHAKE_DEADLINE = Duration.ofSeconds(10);
  static final Duration CONFIRM_WINDOW = Duration.ofSeconds(10);
  private static final Duration CONFIRM_PAUSE = Duration.ofMillis(500);

  private static final Set<String> REQUIRED = Set.of("--policy", "--root", "--node");
  private static final String FINGERPRINT = "--fingerprint";

  /**
   * The deadline of one handshake and how long the policy is looked for; shorter ones for tests.
   */
  record Timing(Duration handshake, Duration window) {
    static final Timing STANDARD = new Timing(HANDSHAKE_DEADLINE, CONFIRM_WINDOW);
  }

  /** What one connection has brought. */
  private static final class Answer implements AutoCloseable {
    private final Socket socket = new Socket();

    /** The last {@code SignedPolicy} the node has sent, not verified; null if none. */
    private byte[] policy;

    /** The identity the node has proven; null if the handshake did not get that far. */
    private Fingerprint node;

    /** Whether the node answered that it has no suite in common. */
    private boolean alerted;

    private boolean connected;

    /** Why the handshake did not finish; null if it did. */
    private String failure;

    @Override
    public void close() {
      closeQuietly(socket);
    }
  }

  private final SuiteRegistry registry;
  private final PrintStream out;
  private final PrintStream err;
  private final Clock clock;
  private final InetSocketAddress node;
  private final PolicySigning.PublicRoot root;
  private final Timing timing;

  private PolicyLoad(
      SuiteRegistry registry,
      PrintStream out,
      PrintStream err,
      Clock clock,
      InetSocketAddress node,
      PolicySigning.PublicRoot root,
      Timing timing) {
    this.registry = registry;
    this.out = out;
    this.err = err;
    this.clock = clock;
    this.node = node;
    this.root = root;
    this.timing = timing;
  }

  static boolean isCall(Map<String, String> options) {
    Set<String> names = options.keySet();
    return names.containsAll(REQUIRED)
        && names.size() == REQUIRED.size() + (names.contains(FINGERPRINT) ? 1 : 0);
  }

  /** Every file is read and checked before the first connection. */
  static int run(
      Map<String, String> options,
      SuiteRegistry registry,
      PrintStream out,
      PrintStream err,
      Clock clock,
      Timing timing)
      throws Failure {
    InetSocketAddress address = address(options.get("--node"));
    Fingerprint expected =
        options.containsKey(FINGERPRINT) ? fingerprint(options.get(FINGERPRINT)) : null;
    OperatorInput.RootFile rootFile = OperatorInput.root("--root", options.get("--root"));
    byte[] file = PolicyToolFiles.read("--policy", options.get("--policy"));
    AppliedPolicy policy =
        PolicySigning.view(registry, rootFile.keys(), file)
            .orElseThrow(
                () ->
                    new Failure(
                        "the file given with --policy is not a policy signed by the root of --root"));
    AppliedPolicy baseline =
        PolicySigning.view(
                registry, rootFile.keys(), OperatorInput.baseline("--root", options.get("--root")))
            .orElseThrow(() -> new Failure("the baseline of the root file is not signed by it"));
    if (policy.epoch() < rootFile.minPolicyEpoch()) {
      throw new Failure("the epoch of the policy is below the minPolicyEpoch of the root");
    }
    if (policy.epoch() <= baseline.epoch()) {
      throw new Failure(
          "the epoch of the policy is not above the one of the baseline, "
              + baseline.epoch()
              + ": nodes have it already");
    }
    if (new LinkNegotiator(registry, policy).preferred().isEmpty()) {
      throw new Failure("the policy allows no link suite of this build");
    }
    return new PolicyLoad(registry, out, err, clock, address, rootFile.keys(), timing)
        .load(policy, baseline, expected);
  }

  private int load(AppliedPolicy policy, AppliedPolicy baseline, Fingerprint expected) {
    try (Answer first = connect(policy, true, expected, timing.handshake())) {
      if (!first.connected) {
        return notConfirmed(first.failure);
      }
      if (expected == null) {
        return confirm(policy, baseline, null, first.failure);
      }
      if (first.node != null) {
        return first.node.equals(expected)
            ? confirm(policy, baseline, expected, first.failure)
            : wrongNode(first.node);
      }
      if (!first.alerted) {
        return identityUnknown(first.failure);
      }
      // no suite in common under the new policy: the identity is checked under the baseline
      try (Answer probe = connect(baseline, false, null, timing.handshake())) {
        if (probe.node == null) {
          return identityUnknown(probe.failure);
        }
        if (!probe.node.equals(expected)) {
          return wrongNode(probe.node);
        }
      }
      try (Answer second = connect(policy, true, null, timing.handshake())) {
        return confirm(policy, baseline, expected, second.failure);
      }
    }
  }

  private int confirm(
      AppliedPolicy policy, AppliedPolicy baseline, Fingerprint expected, String delivery) {
    long deadline = System.nanoTime() + timing.window().toNanos();
    String last = null;
    while (true) {
      long left = deadline - System.nanoTime();
      try (Answer answer = connect(baseline, false, null, Duration.ofNanos(left))) {
        if (expected != null && answer.node != null && !answer.node.equals(expected)) {
          return wrongNode(answer.node);
        }
        last = answer.failure;
        Optional<AppliedPolicy> held =
            Optional.ofNullable(answer.policy)
                .flatMap(bytes -> PolicySigning.view(registry, root, bytes));
        if (held.isPresent()) {
          if (Arrays.equals(held.get().signedPolicy(), policy.signedPolicy())) {
            out.println("the node holds the policy of epoch " + policy.epoch());
            if (answer.node != null) {
              out.println("node fingerprint: " + hex(answer.node));
            }
            return DONE;
          }
          if (held.get().epoch() == policy.epoch()) {
            err.println(
                "error: the node holds another policy of epoch "
                    + policy.epoch()
                    + "; sign a new one with a higher epoch");
            return SAME_EPOCH_OTHER_POLICY;
          }
          if (held.get().epoch() > policy.epoch()) {
            err.println("error: the node holds a policy of the higher epoch " + held.get().epoch());
            return HIGHER_EPOCH;
          }
        }
      }
      if (deadline - System.nanoTime() <= CONFIRM_PAUSE.toNanos()) {
        break;
      }
      try {
        Thread.sleep(CONFIRM_PAUSE.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    return notConfirmed(
        "the node did not show this policy"
            + (delivery == null ? "" : "; delivery: " + delivery)
            + (last == null ? "" : "; last check: " + last));
  }

  private int notConfirmed(String why) {
    err.println("error: not confirmed: " + why);
    return NOT_CONFIRMED;
  }

  private int identityUnknown(String why) {
    return notConfirmed("the identity of the node could not be checked: " + why);
  }

  private int wrongNode(Fingerprint found) {
    err.println("error: not the node of --fingerprint, it is " + hex(found));
    return WRONG_NODE;
  }

  /**
   * One handshake as a light client with {@code own} as its policy. The connection stays open until
   * the answer is closed, so that the node can take what was sent.
   *
   * @param deliver whether {@code own} may be sent to the node
   * @param proveFirst if not null, the policy is held back until the node has proven this identity
   */
  private Answer connect(
      AppliedPolicy own, boolean deliver, Fingerprint proveFirst, Duration limit) {
    Answer answer = new Answer();
    long millis = Math.max(1, limit.toMillis());
    CompletableFuture<Void> watchdog = new CompletableFuture<>();
    watchdog
        .orTimeout(millis, TimeUnit.MILLISECONDS)
        .exceptionally(
            e -> {
              if (e instanceof TimeoutException) {
                answer.close();
              }
              return null;
            });
    HandshakeV24 handshake = HandshakeV24.lightClient(environment(own, deliver, answer));
    try {
      answer.socket.connect(node, (int) Math.min(millis, CONNECT_TIMEOUT.toMillis()));
      answer.connected = true;
      exchange(handshake, answer, proveFirst);
    } catch (HandshakeRejectedV24 e) {
      answer.failure = "handshake failed: " + e.failure();
    } catch (IOException e) {
      answer.failure =
          answer.connected
              ? "the connection was closed or timed out"
              : "cannot connect to the node";
    } finally {
      watchdog.complete(null);
      handshake.abort();
    }
    return answer;
  }

  private static void exchange(HandshakeV24 handshake, Answer answer, Fingerprint proveFirst)
      throws IOException, HandshakeRejectedV24 {
    InputStream in = answer.socket.getInputStream();
    OutputStream wire = answer.socket.getOutputStream();
    write(wire, handshake.start());
    FrameReaderV24 reader = new FrameReaderV24();
    byte[] buffer = new byte[4096];
    List<byte[]> held = new ArrayList<>();
    while (handshake.established().isEmpty()) {
      Optional<FrameReaderV24.Frame> frame =
          reader.next(handshake::accepts, handshake::minimumLength);
      if (frame.isEmpty()) {
        int read = in.read(buffer);
        if (read < 0) {
          answer.failure = "the node closed the connection";
          return;
        }
        reader.feed(Arrays.copyOf(buffer, read));
        continue;
      }
      boolean alert = frame.get().type() == FrameTypeV24.ALERT;
      answer.alerted |= alert;
      List<byte[]> send = new ArrayList<>(handshake.receive(frame.get()));
      if (proveFirst != null && alert) {
        answer.failure = "no link suite in common";
        return;
      }
      if (handshake.established().isPresent()) {
        answer.node = handshake.established().get().peer().orElse(null);
        if (proveFirst != null) {
          if (!proveFirst.equals(answer.node)) {
            // nothing is sent to another node
            return;
          }
          send.addAll(0, held);
        }
      } else if (proveFirst != null) {
        send.stream().filter(PolicyLoad::isPolicyOffer).forEach(held::add);
        send.removeIf(PolicyLoad::isPolicyOffer);
      }
      write(wire, send);
      if (alert) {
        // the handshake ends here: the node takes the policy and closes
        answer.failure = "no link suite in common";
        return;
      }
    }
  }

  private static boolean isPolicyOffer(byte[] frame) {
    return frame[0] == FrameTypeV24.POLICY_OFFER;
  }

  private static void write(OutputStream wire, List<byte[]> frames) throws IOException {
    for (byte[] frame : frames) {
      wire.write(frame);
    }
    wire.flush();
  }

  /**
   * The handshake of a client with a fixed policy. A policy of the node is kept in {@code answer};
   * an older one is answered with the own one, if that may be sent.
   */
  private HandshakeV24.Environment environment(AppliedPolicy own, boolean deliver, Answer answer) {
    HandshakeV24.Policies policies =
        new HandshakeV24.Policies() {
          @Override
          public HandshakeV24.Held current() {
            return new HandshakeV24.Held(own, own::signedPolicy);
          }

          @Override
          public PolicyResult accept(byte[] signedPolicy) {
            answer.policy = signedPolicy.clone();
            long epoch =
                PolicySigning.view(registry, root, signedPolicy).map(p -> p.epoch()).orElse(0L);
            return deliver && epoch > 0 && epoch < own.epoch()
                ? new PolicyResult(PolicyDecision.LOWER_EPOCH, epoch)
                : new PolicyResult(PolicyDecision.SAME, epoch);
          }
        };
    // the signature set of the node is the node's matter; its signatures are verified all the same
    BundleVerifier bundles =
        new BundleVerifier(registry, () -> clock.instant().getEpochSecond(), SigSetPolicy.any());
    return new HandshakeV24.Environment(
        registry,
        policies,
        bundles,
        () -> SecureRandoms.randomBytes(HandshakeCodecV24.NONCE_LENGTH));
  }

  private static InetSocketAddress address(String value) throws Failure {
    int colon = value.lastIndexOf(':');
    if (colon > 0) {
      String host = value.substring(0, colon);
      if (host.startsWith("[") && host.endsWith("]")) {
        host = host.substring(1, host.length() - 1);
      }
      try {
        int port = Integer.parseInt(value.substring(colon + 1));
        if (!host.isEmpty() && port > 0 && port <= 0xFFFF) {
          return new InetSocketAddress(host, port);
        }
      } catch (NumberFormatException e) {
        // reported below
      }
    }
    throw new Failure("--node is not <ip:port>");
  }

  private static Fingerprint fingerprint(String value) throws Failure {
    if (value.length() == 2 * Fingerprint.LENGTH) {
      try {
        return new Fingerprint(HexFormat.of().parseHex(value));
      } catch (IllegalArgumentException e) {
        // reported below
      }
    }
    throw new Failure("--fingerprint is not " + 2 * Fingerprint.LENGTH + " hex digits");
  }

  private static String hex(Fingerprint fingerprint) {
    return HexFormat.of().formatHex(fingerprint.bytes());
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      // nothing is left to do with it
    }
  }
}
