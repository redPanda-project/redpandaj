package im.redpanda.transport;

import static im.redpanda.transport.LinkTestNodes.await;

import com.sun.management.OperatingSystemMXBean;
import im.redpanda.crypto.SuiteId;
import im.redpanda.crypto.identity.BundleVerifier;
import im.redpanda.crypto.identity.IdentitySpeaker;
import im.redpanda.crypto.identity.IdentityState;
import im.redpanda.crypto.identity.IdentityStore;
import im.redpanda.crypto.identity.OwnIdentity;
import im.redpanda.crypto.suite.Protocol24Suites;
import im.redpanda.identity.crypt.SecureRandoms;
import im.redpanda.transport.v24.EstablishedV24;
import im.redpanda.transport.v24.HandshakeV24;
import im.redpanda.transport.v24.TestEnvironments;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/**
 * Time and CPU cost of setting up protocol-24 links over the loopback, with real identities. Not a
 * test and not run by the build: {@code mvn test -Dtest=LinkSetupMeasurement
 * -Dredpanda.measure=true} on an otherwise idle machine.
 */
@EnabledIfSystemProperty(named = "redpanda.measure", matches = "true")
class LinkSetupMeasurement {

  private static final int WARM_UP = 50;
  private static final int SEQUENTIAL = 100;
  private static final int SIMULTANEOUS = 50;

  @Test
  void measure() throws Exception {
    IdentitySpeaker first = identity();
    IdentitySpeaker second = identity();
    System.out.printf(
        "cores %d, load %.2f%n",
        Runtime.getRuntime().availableProcessors(),
        ManagementFactory.getOperatingSystemMXBean().getSystemLoadAverage());
    for (SuiteId suite : List.of(LinkTestNodes.L_H1, LinkTestNodes.L_H2)) {
      try (LinkTestNodes nodes = new LinkTestNodes()) {
        LinkTestNodes.Node acceptor = nodes.node(settings(suite, first));
        sequential(suite, acceptor, nodes.node(settings(suite, second)));
        simultaneous(suite, acceptor, second);
      }
    }
  }

  private static void sequential(
      SuiteId suite, LinkTestNodes.Node acceptor, LinkTestNodes.Node dialer) {
    long[] nanos = new long[SEQUENTIAL];
    Peer peer = new Peer("127.0.0.1", acceptor.port);
    dialer.context.getPeerList().add(peer);
    for (int i = -WARM_UP; i < SEQUENTIAL; i++) {
      long start = System.nanoTime();
      dialer.redial(peer);
      while (!(peer.hasEstablishedLinkV24() && !acceptor.established().isEmpty())) {
        if (System.nanoTime() - start > Duration.ofSeconds(10).toNanos()) {
          throw new AssertionError("no link");
        }
        Thread.onSpinWait();
      }
      if (i >= 0) {
        nanos[i] = System.nanoTime() - start;
      }
      peer.disconnect("measurement");
      await(() -> acceptor.links.links().isEmpty() && dialer.links.links().isEmpty());
    }
    Arrays.sort(nanos);
    System.out.printf(
        "suite %s: dial -> established on both sides, %d in a row: median %.2f ms, p95 %.2f ms%n",
        suite,
        SEQUENTIAL,
        (nanos[SEQUENTIAL / 2 - 1] + nanos[SEQUENTIAL / 2]) / 2e6,
        nanos[SEQUENTIAL * 95 / 100 - 1] / 1e6);
  }

  /** Each attempt from an address of its own: one address may only have 32 half-open ones. */
  private static void simultaneous(
      SuiteId suite, LinkTestNodes.Node acceptor, IdentitySpeaker identity)
      throws InterruptedException {
    HandshakeV24.Environment environment = environment(suite, verifier());
    CountDownLatch go = new CountDownLatch(1);
    AtomicInteger failures = new AtomicInteger();
    List<Thread> threads = new ArrayList<>();
    List<LinkTestNodes.RawClient> open = new ArrayList<>();
    for (int i = 0; i < SIMULTANEOUS; i++) {
      String from = "127.0.0." + (i + 2);
      Thread thread =
          new Thread(
              () -> {
                try {
                  go.await();
                  LinkTestNodes.RawClient client =
                      new LinkTestNodes.RawClient(acceptor.port, 0, from);
                  synchronized (open) {
                    open.add(client);
                  }
                  connect(client, environment, identity, acceptor.port);
                } catch (Exception e) {
                  failures.incrementAndGet();
                  System.out.println("failed: " + e);
                }
              });
      thread.start();
      threads.add(thread);
    }
    OperatingSystemMXBean system =
        (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    long cpu = system.getProcessCpuTime();
    long start = System.nanoTime();
    go.countDown();
    for (Thread thread : threads) {
      thread.join();
    }
    System.out.printf(
        "suite %s: %d at once: all done after %.0f ms, %.0f ms CPU (both sides), %d failures%n",
        suite,
        SIMULTANEOUS,
        (System.nanoTime() - start) / 1e6,
        (system.getProcessCpuTime() - cpu) / 1e6,
        failures.get());
    for (LinkTestNodes.RawClient client : open) {
      try {
        client.close();
      } catch (IOException e) {
        System.out.println("close: " + e);
      }
    }
  }

  /** A dialling node by hand, done when the first traffic frame of the node arrives. */
  private static void connect(
      LinkTestNodes.RawClient client,
      HandshakeV24.Environment environment,
      IdentitySpeaker identity,
      int port)
      throws IOException, GeneralSecurityException {
    HandshakeV24 handshake = HandshakeV24.dialer(environment, identity, port);
    for (byte[] frame : handshake.start()) {
      client.send(frame);
    }
    while (handshake.established().isEmpty()) {
      for (byte[] frame :
          handshake.receive(client.next(handshake::accepts, handshake::minimumLength))) {
        client.send(frame);
      }
    }
    EstablishedV24 session = handshake.established().orElseThrow();
    session.receive(client.next(session::accepts, session.minimumLength()));
  }

  private static LinkTestNodes.Settings24 settings(SuiteId suite, IdentitySpeaker identity) {
    LinkTestNodes.Settings24 settings = new LinkTestNodes.Settings24();
    settings.suites = new SuiteId[] {suite};
    settings.workers = LinksV24.Config.standard().workers();
    settings.identity = identity;
    settings.bundles = verifier();
    return settings;
  }

  private static HandshakeV24.Environment environment(SuiteId suite, BundleVerifier bundles) {
    return TestEnvironments.environment(
        bundles, () -> SecureRandoms.randomBytes(32), () -> {}, suite);
  }

  private static BundleVerifier verifier() {
    return new BundleVerifier(
        Protocol24Suites.registry(), () -> System.currentTimeMillis() / 1000, algIds -> true);
  }

  private static IdentitySpeaker identity() throws GeneralSecurityException {
    OwnIdentity identity =
        OwnIdentity.forNode(
            () -> System.currentTimeMillis() / 1000,
            new IdentityStore() {
              private IdentityState state;

              @Override
              public Optional<IdentityState> load() {
                return Optional.ofNullable(state);
              }

              @Override
              public void save(IdentityState next) {
                state = next;
              }
            },
            null);
    identity.refresh();
    return identity.speaker().orElseThrow();
  }
}
