<p align="center"><img src="docs/images/logo.png" alt="" width="180"></p>

<h1 align="center">redpandaj</h1>

<p align="center"><b>The node that carries the RedPanda messenger.</b><br>
Run one at home and help your friends chat without a company in the middle.</p>

RedPanda is an open-source messenger without a phone number, without an account and without a central server. The
[app](https://github.com/redPanda-project/redpanda-mobile) runs on phones. This repository holds the other half: the
nodes that pass messages on and keep them until the recipient's phone is back online. Anyone can run one, on a
server, on an old PC or on a Raspberry Pi.

<p align="center">
  <a href="https://github.com/redPanda-project/redpanda-mobile"><img src="docs/images/hero.png" alt="The RedPanda app: a private chat and a group chat" width="85%"></a>
</p>

> **Beta.** The network is running and every release has passed end-to-end tests. The protocol is still changing, and
> nobody has audited the security yet: please do not rely on it where your safety depends on it.

## Run a node

You need Linux or macOS and Java 21 or newer.

```bash
mkdir redpanda && cd redpanda
curl -LO https://github.com/redPanda-project/redpandaj/releases/download/latest/redpanda.jar
curl -LO https://raw.githubusercontent.com/redPanda-project/redpandaj/main/helpful/redpanda-console.sh
chmod +x redpanda-console.sh
./redpanda-console.sh
```

On the first start the script asks whether the node may send error reports to Sentry; without your yes it sends none.
Then the node creates its identity, finds other nodes by itself and starts to work. Your data is in `data/`.

Good to know:

- **Keep it running:** the node stops when you close the terminal. On a server, start the script inside `tmux` or
  `screen`.
- **Reachable from outside:** open TCP port 59558, otherwise other nodes and phones cannot connect to yours.
- **Updates come through the network.** The node installs a newer version only if it carries the project's signature;
  the script then restarts it. This also means that you let the holder of that key, for now a temporary test key, run
  code on your machine. To run your own build without automatic updates, start it from the source folder as shown
  [below](#build-it-yourself).
- **Memory:** the script lets Java use up to 1 GB.
- **Settings** such as port and start nodes: [docs/configuration.md](docs/configuration.md).

## What a node does

```mermaid
flowchart LR
  A["Alice's phone"] --> R1["Node"] --> R2["Node"] --> R3["Node"] --> M[("Node with<br>Bob's mailbox")] --> B["Bob's phone"]
  B -. "receipt" .-> A
```

- **Pass on.** Messages arrive wrapped in layers of encryption, like an onion ("garlic messages"). A node removes one
  layer and learns where to pass it on, not the content and not the whole path. All these onion packets have the
  same size.
- **Keep.** A phone that is offline has a mailbox on a node. Encrypted messages wait there until it picks them up.
- **Find.** Nodes and mailboxes find each other through a distributed directory (Kademlia), without a central list.
- **Confirm.** The network reports when a message is in the mailbox, the recipient's app when it has arrived. Replies
  and receipts can travel over a path that the recipient prepared ("reverse garlic").

The network is still small, and the project runs most of it. The fewer independent people run nodes, the easier it is
to connect the dots, so **every node run by someone new makes RedPanda more private.** What is protected and what is
not is written down in the [threat model](https://github.com/redPanda-project/docs/blob/main/docs/threat_model.adoc).

## Where we are

| | |
|---|---|
| Encrypted connections, onion routing, mailboxes, receipts | works |
| Private chats and groups | work, in the app |
| Signed updates through the network | works |
| Replaceable cryptography, including methods meant to withstand quantum computers | in progress, switched off |
| Push notifications, so that phones can sleep | planned; today the Android app keeps a connection open |
| Reputation, protection against masses of fake nodes | planned |

Details are in the [milestones](https://github.com/redPanda-project/docs/blob/main/docs/milestones/00_status_overview.md).

## Build it yourself

You need JDK 21 or newer, Maven 3.9 or newer and Git.

```bash
git clone https://github.com/redPanda-project/redpandaj.git
cd redpandaj
mvn clean package
java -Xmx1024m -jar target/redpanda.jar
```

`mvn test` runs the unit tests. `mvn -Pe2e verify` runs the end-to-end tests instead: it starts real nodes and lets
them talk to each other. More about the tests and the CI: [docs/testing-and-ci.md](docs/testing-and-ci.md).

## Take part

Run a node, try the app and [tell us what happened](https://github.com/redPanda-project/redpandaj/issues). Pull
requests are welcome, above all for privacy, tests and documentation. Branch from `main` and run
`mvn spotless:apply` before you commit.

| Repository | What it is |
|---|---|
| **redpandaj** | This node |
| [redpanda-mobile](https://github.com/redPanda-project/redpanda-mobile) | The app |
| [docs](https://github.com/redPanda-project/docs) | Architecture, protocol and milestones |

## License

GNU General Public License v3.0, see [LICENSE.TXT](LICENSE.TXT). The libraries in use, among them Bouncy Castle,
JGraphT and MapDB, are listed in [`pom.xml`](pom.xml).
