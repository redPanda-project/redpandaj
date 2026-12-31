package im.redpanda.routing.way;

import im.redpanda.routing.way.WaySim.Config;
import im.redpanda.routing.way.WaySim.Rule;
import im.redpanda.routing.way.WaySim.Shot;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * The large tables, as Markdown: {@code tool/way-sim sizes|base|stress|grown}. Each run: build the
 * net, 15 minutes, 15 days of trust, 20 minutes, then 30 measured minutes with churn.
 */
public final class WaySimRuns {
  private WaySimRuns() {}

  private static final long MINUTE = 60_000;

  private static final String HEAD =
      "| run | first path % | with 2nd try % | median ms | 99% ms | hops | sends mean/max | links"
          + " public med/max | links hidden med/max | results B/node/h | records under 30 points,"
          + " honest/bad % |\n|---|---|---|---|---|---|---|---|---|---|---|";

  private static String delivered(List<Shot> shots) {
    long first = shots.stream().filter(s -> s.delivered >= 0 && s.firstPath).count();
    long all = shots.stream().filter(s -> s.delivered >= 0).count();
    return String.format("%.2f | %.2f", 100.0 * first / shots.size(), 100.0 * all / shots.size());
  }

  private static void row(String name, WaySim sim) {
    row(name, sim, 3000, 30);
  }

  private static void row(String name, WaySim sim, int packets, int minutes) {
    long results = sim.resultBytes;
    List<Shot> shots = sim.load(packets, minutes * MINUTE);
    long[] delays =
        shots.stream()
            .filter(s -> s.delivered >= 0)
            .mapToLong(s -> s.delivered - s.sentAt)
            .sorted()
            .toArray();
    System.out.printf(
        "| %s | %s | %d | %d | %.1f | %.1f/%d | %s | %s | %.0f | %s |%n",
        name,
        delivered(shots),
        delays.length == 0 ? 0 : delays[delays.length / 2],
        delays.length == 0 ? 0 : delays[delays.length * 99 / 100],
        shots.stream().filter(s -> s.delivered >= 0).mapToInt(s -> s.hops).average().orElse(0),
        shots.stream().mapToInt(s -> s.sends).average().orElse(0),
        shots.stream().mapToInt(s -> s.sends).max().orElse(0),
        sim.links(false),
        sim.links(true),
        (sim.resultBytes - results) / (sim.honest().size() * (minutes / 60.0)),
        sim.trust());
  }

  private static Config config(int n, double hidden, Consumer<Config> change) {
    Config c = new Config();
    c.n = n;
    c.hidden = hidden;
    change.accept(c);
    return c;
  }

  private static WaySim established(Config config, int days) {
    WaySim sim = new WaySim(config);
    sim.start();
    sim.run(15 * MINUTE);
    sim.age(days);
    sim.run(20 * MINUTE);
    return sim;
  }

  private static WaySim one(String name, int n, double hidden, Consumer<Config> change) {
    WaySim sim = established(config(n, hidden, change), 15);
    row(name, sim);
    return sim;
  }

  /** Ten minutes of heavy traffic, so that the bounds of what a server remembers are reached. */
  private static void busy(String name, int n) {
    row(name, established(config(n, 0.5, c -> {}), 15), 120_000, 10);
  }

  /** Measured right away and again after two more hours of traffic. */
  private static void bad(String name, double share) {
    WaySim sim = one(name, 1000, 0.5, c -> c.bad = share);
    sim.load(12_000, 120 * MINUTE);
    row(name + ", after 2.5 h", sim);
  }

  public static void main(String[] args) {
    String what = args.length > 0 ? args[0] : "base";
    System.out.println(HEAD);
    switch (what) {
      case "sizes" -> {
        for (int n : new int[] {4, 50, 200}) {
          for (double h : new double[] {0, 0.5, 0.8}) {
            one("n=" + n + " hidden " + Math.round(h * 100) + " %", n, h, c -> {});
          }
          one("n=" + n + " hidden 50 %, rule before", n, 0.5, c -> c.rule = Rule.BEFORE);
        }
      }
      case "base" -> {
        for (double h : new double[] {0, 0.5, 0.8}) {
          one("n=1000 hidden " + Math.round(h * 100) + " %", 1000, h, c -> {});
        }
        one("n=1000 hidden 50 %, rule before", 1000, 0.5, c -> c.rule = Rule.BEFORE);
      }
      case "stress" -> {
        one("sessions of 1 h", 1000, 0.5, c -> c.sessionMinutes = 60);
        one("10 % of pairs cannot link", 1000, 0.5, c -> c.blocked = 0.1);
        bad("10 % silent", 0.1);
        busy("200 servers, 12000 packets a minute", 200);
      }
      case "grown" -> grown(1000);
      default -> throw new IllegalArgumentException(what);
    }
  }

  /** From five nodes up to n, old nodes keeping what they have; then hidden newcomers. */
  private static void grown(int n) {
    WaySim sim = new WaySim(config(5, 0.5, c -> {}));
    sim.start();
    sim.run(5 * MINUTE);
    int size = 5;
    for (int next : new int[] {20, 50, 100, 200, 400, 700, 1000}) {
      int to = Math.min(next, n);
      if (to > size) {
        sim.grow(to - size);
        size = to;
        sim.run(10 * MINUTE);
        sim.age(5);
      }
    }
    sim.run(20 * MINUTE);
    row("grown from 5 to " + n, sim);
    List<Integer> fresh = sim.add(30, true);
    fresh.forEach(sim::pin);
    System.out.println("\n| hidden newcomers | first path % | with 2nd try % |\n|---|---|---|");
    for (int minutes : new int[] {2, 10}) {
      sim.run((minutes == 2 ? 2 : 7) * MINUTE);
      List<Shot> shots = new ArrayList<>();
      for (int i = 0; i < 300; i++) {
        List<Integer> online = sim.honest();
        shots.add(
            sim.shoot(
                online.get(sim.random().nextInt(online.size() - fresh.size())),
                fresh.get(i % fresh.size())));
        sim.run(100);
      }
      sim.run(30_000);
      System.out.println("| " + minutes + " min old | " + delivered(shots) + " |");
    }
  }
}
