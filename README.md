# redpandaj

**redpandaj** is the Java full node for the **redpanda** network: a decentralized, privacy-first messaging system that aims to be as easy to use as WhatsApp, while staying open, self-hostable, and resistant to platform constraints (Android/iOS background limits).

> Mobile clients should not need to run permanent background services.  
> Full nodes carry the routing burden, so phones can stay asleep and still receive messages via push.

---

## Vision (project-level)

- **WhatsApp-like UX, decentralized core**: “it just works”, but without a single operator controlling the network.
- **Plug & play onboarding**: scanning a QR code should be enough to connect a mobile client to its node(s) and to join channels.
- **Optional self-hosting**: enthusiasts can run nodes on a VPS / Raspberry Pi / homelab to improve privacy, throughput, and resilience — but it should not be required.
- **Privacy by design**: minimize metadata leaks (who talks to whom, when, and through which nodes), even under real-world mobile constraints.
- **Trust-aware social graph**: channels are typically formed through friend relationships; trust can extend via multiple “hops” (friend-of-friend), but never as a security assumption — only as an optimization signal.

This repository is one building block of that vision: the Java node that participates in routing, storage, and protocol experiments.

---

## What is in this repository?

- A **Java 21+** full node implementation (networking, persistence, background jobs/maintenance).
- Early plumbing for **push notification integration** (e.g., Firebase Cloud Messaging), so light clients can be notified without background routing.
- A growing set of protocol notes & tests under [`docs/`](docs/) (crypto format stability, node identity guarantees, E2E harness, …).

> The Flutter mobile client(s) live in other repos; this repo focuses on the node/server side.

---

## High-level protocol ideas (the “redpanda way”)

These concepts are actively evolving, but the guiding structure is stable.

### Routing & discovery: Kademlia, but privacy-aware
- Nodes discover each other via a **Kademlia DHT**.
- We avoid “just read from the DHT” patterns where that would reveal intent (e.g., looking up a recipient → correlatable social graph).

### Flaschenpost + Garlic Messages
- **Flaschenpost** is the store-and-forward hop envelope used to move payloads through the network without requiring long-lived tunnels.
- **Garlic Messages** bundle multiple encrypted sub-messages into one transport unit (plus padding/cover traffic opportunities).
- A typical delivery path is multi-hop and layered:
  1. A Garlic Message is encapsulated and transported via Flaschenpost hops.
  2. The receiver unwraps and may enqueue the next hop / next Garlic Message.

### Two kinds of ACKs (important for profiling resistance)
- **Routing-layer ACK**: emitted by the outbound/relay node when it has accepted and processed the envelope.
- **Channel-layer ACK**: emitted by the recipient client when it has actually received/processed the message (optionally via push-triggered app wakeup).

### “Reverse garlic” (concept)
To reduce metadata leaks, we assume that untrusted intermediaries must not be able to “write hints” into shared rendezvous/DHT storage to signal who is talking to whom. A reverse-fill pattern (pre-shared keys + backwards-filled payload slots) is one candidate design here and is being explored.

---

## Status

- **Work in progress / experimental.** The protocol and implementation details are not frozen.
- **Not security-audited.** Treat this as a research/engineering playground unless you are comfortable reviewing and patching.

---

## Build

### Requirements
- JDK **21+**
- Maven **3.9+** (required by git-commit-id-maven-plugin)
- Git (optional, but recommended)

### Build a runnable jar
```bash
mvn clean package
# creates: target/redpanda.jar
```

### Run
```bash
java -Xmx1024m -jar target/redpanda.jar
```

Or use the provided helper script (convenience, not a “secure installer”):

```bash
# inside this repo
./helpful/redpanda-console.sh
```

The console script can ask whether it may send error reports to **Sentry** (opt-in/out is persisted via `.errorReports.allowed` / `.errorReports.disallowed`).

### Quick installer (legacy convenience)
The historical `build.sh` clones the repo, builds a jar, and drops a start script into `bin/`.  
It is convenient, but **not a hardened install flow**:

```bash
wget https://raw.githubusercontent.com/redPanda-project/redpandaj/main/helpful/build.sh
chmod +x build.sh
./build.sh
./bin/redpanda-console.sh
```

---

## Data & configuration

- Local state is stored in `./data/` (e.g., `data/localSettings<port>.json`). Since T117 it is written as explicit, versioned JSON — never as a Java object stream. Files from before T117 (`localSettings<port>.dat`) are neither read nor migrated: the node logs a warning, generates a fresh identity and re-bootstraps from the known nodes. Since T136 the routing node graph has its own file, `data/nodeGraph<port>.json`; a node whose settings file still embeds the graph moves it there on the first start (log line `migrated the node graph ... (TD174)`; an existing graph file always wins over a still-embedded graph), and the settings file keeps only an empty `nodeGraph` placeholder so that an older build can still read it after a rollback.
- Default port: **59558** (`Settings.DEFAULT_PORT`); override with the `PORT` environment variable.
- HTTP port for the side-load download of the signed `android.apk`: default **8081**, system property `redpanda.httpPort` or environment variable `REDPANDA_HTTP_PORT` (the property wins; an invalid value keeps the default).
- Bootstrap/known nodes default to the fixed addresses `5.75.137.166:59558,46.224.156.238:59558` (`Settings.knownNodes`) and can be overridden without a rebuild via the system property `redpanda.knownNodes` or the environment variable `REDPANDA_KNOWN_NODES` (comma-separated `host:port` entries, host names or IP literals; blank values keep the defaults, `none` disables bootstrapping; an IPv6 address is written in brackets, `[2001:db8::7]`, and has port 59558, and only with the protocol 24 switch on `[2001:db8::7]:4000` names another port, which is otherwise ignored), e.g. `REDPANDA_KNOWN_NODES="node.example.org:59558,203.0.113.7:59558" java -jar redpanda.jar`. Host names are resolved to IP addresses on every reseed; a name that does not resolve is skipped and retried after about 30 seconds.
- Protocol 24 switch: system property `redpanda.protocol24` or environment variable `REDPANDA_PROTOCOL24` (`true`/`false`, default off; the property wins). On means protocol 24 only, off means protocol 23 only: a node with the switch on has no connection with a node or client that speaks protocol 23. It also needs a signed crypto policy, without which it neither dials nor accepts. Do not turn it on in operation.
- Seed pins: system property `redpanda.seedPins` or environment variable `REDPANDA_SEED_PINS` (the property wins), only with the protocol 24 switch on; without it neither is read. A comma-separated list of `ip:port=fingerprint`: the address of a node as an IP literal (IPv6 in brackets) and port, and the 64 hex digits of that node's identity fingerprint, e.g. `203.0.113.7:59558=<64 hex digits>,[2001:db8::7]:59558=<64 hex digits>`. If any pin is set, every known node needs one and has to be named by IP address. The node does not start with an entry it cannot read, an address listed twice or a known node without a pin. When a node dialled at a pinned address names another identity, the connection is closed, before this node shows its own identity, and a warning with both fingerprints is logged (at most one a minute per address). Pins apply to dialled connections only; addresses without a pin are not checked.
- Test root: system property `redpanda.testRoot` or environment variable `REDPANDA_TEST_ROOT` (the property wins) names a file with the public keys and baseline of a test root for the signed crypto policy. For tests only. It has no effect unless the protocol 24 switch is on, and a build with an embedded root ignores it.

---

## Testing

```bash
mvn test
```

There is also an integration/E2E profile:

```bash
mvn -Pe2e verify
```

Mutation tests (PIT, Maven profile `mutation`) run nightly in `.github/workflows/nightly-mutation.yml` for the production classes changed since the last successful **scheduled** run (manual runs never move that base; after a history rewrite the merge base counts; with no earlier run or no common commit: the last 24 hours). If its report has expired or was deleted, the run warns and goes on without the classes carried over. If GitHub cannot be asked, or an existing report cannot be downloaded, the run fails.

- Tests: those that name the class; above 40 of them only the ones in the same package or below plus `<Class>*Test` (if there is none of those, the first 40 by name); if none names it, the tests of its package. A class that no test executes is listed as `NOT TESTED` with a warning.
- Time: 45 minutes in total, 10 per class. What the total limit leaves out goes to `pending.txt` in the `mutation-reports` artifact and is taken first in the next run if this was a scheduled one; a class over its own limit is only reported.
- Result: surviving mutants are listed in the run summary (the first 100, all of them in the HTML reports) and do not fail the run. Tool errors do, including mutants PIT never finished (`NOT_STARTED`, `STARTED`). Mutants that crashed (`RUN_ERROR`, `MEMORY_ERROR`) only warn, unless no executed mutant of the class has a result.

Start it by hand with **Actions → Nightly mutation tests → Run workflow** (an optional `base` must be an ancestor commit), or locally with `python3 tool/nightly_mutation.py [--base <sha>] [--pending <file>] [--budget-minutes N]`; reports are written to `target/nightly-mutation/`.

Protocol/test notes live under [`docs/protocol/`](docs/protocol/).

A test fork that runs longer than `surefire.timeout` (unit tests) or `failsafe.timeout` (E2E) seconds is killed and the build fails with `There was a timeout in the fork`. Surefire writes a thread dump of the killed fork to `target/surefire-reports/*.dump` (`target/failsafe-reports/` for E2E); CI prints these files when a test step fails.

### CI and the `latest` release

`.github/workflows/maven.yml` runs `build` and `e2e` side by side, then `publish`. `build` runs the unit tests once; the Sonar analysis reuses their results. How much `e2e` runs depends on the event:

- **Pull requests:** only the tests marked `@Tag("pr")`. To add one, tag the class or method. The job fails if none ran or one was skipped.
- **Push to `main`/`develop`, nightly (01:23 UTC) and manual runs:** the full E2E suite.

`publish` only runs on pushes to `main`/`develop` and only after both `build` and `e2e` passed, so the `latest` release is always a commit that passed the E2E suite. It rebuilds the jar, runs `FatJarCryptoProviderIT` against exactly that jar and uploads it.

If an E2E flake or a Maven Central error (e.g. HTTP 429) stops the run before `publish`:

- Open the workflow run in GitHub Actions and use **Re-run jobs → Re-run failed jobs**. GitHub re-runs the failed job and every job that depends on it (here `publish`, which was skipped), on the same commit; the jobs that already passed are not run again.
- The re-run publishes only if the run's commit is still the tip of its branch (`main`, or `develop` for a `develop` run). `publish` checks this with `git ls-remote` right before it touches the release; the `latest` tag is created on exactly that commit (`--target`).
- If a newer commit was pushed in the meantime, the re-run builds but skips the release (a notice in the job log names both commits, and the job stays green); the newer commit's own run publishes `latest`. So re-running an old run can never replace a newer release with an older jar.
- If the branch tip cannot be read (e.g. a GitHub outage), `publish` fails instead of publishing blindly; re-run it later.
- Do not remove `e2e` from `needs:` of `publish` to get a release out, and do not upload a locally built jar to `latest` by hand; re-running is enough (possible for 30 days after the run).

---

## Project history (short)

The original Android app was deprecated (background execution limits made the old routing approach unreliable).  
The “new world” approach shifts routing to full nodes and keeps mobile clients lightweight and push-triggered.

---

## Dependencies & licenses (selection)

This project uses a number of libraries; some notable ones include:
- **JGraphT** (LGPL 2.1 or EPL 2.0) – graph structures used by the node
- **Bouncy Castle** – cryptography primitives
- **MapDB** – embedded persistence

See `pom.xml` and `LICENSE.TXT` for the full picture.

---

## Contributing

Issues/PRs are welcome, especially around:
- privacy hardening (metadata resistance),
- test coverage & reproducible E2E scenarios,
- protocol documentation (keep it readable and falsifiable),
- making node operation safer and more ergonomic.