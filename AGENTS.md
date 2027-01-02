# AGENTS.md

`redpandaj` is the Java 21 node of the RedPanda messenger.

- [docs/recipes.md](docs/recipes.md): new setting, new file of the node, new `.proto` field.
- [docs/never-copy-or-turn-back.md](docs/never-copy-or-turn-back.md): read before touching state on disk.

## Anonymity and security come first

Only the project owner changes these rules.

1. No node may ever know a mailbox of the sender **and** one of the recipient, not even through a return path, a
   tag or a field that travels along.
2. No node sees content or names.
3. No node tells others which phones are connected to it, or the address of a hidden node.

Contacts are trusted. Nodes, their operators and the lines between them are not.

**Who learns what.** The most each of them may learn:

| | May learn | Never |
|---|---|---|
| Entry node (the phone connects to it) | the phone's address, when it is connected, when and how much it sends and receives | the recipient's mailbox |
| Relay | the node before, the node after | where the path begins or ends, a mailbox |
| Last relay, node passing a deposit on | the node before, the recipient's mailbox | anything else about the sender's side |
| Node with the own mailbox | the phone's address, the mailboxes it keeps, when they are fetched, when and how much arrives | whose messages they are |
| Node with the contact's mailbox | that mailbox, the node before, when and how much arrives | a mailbox or an address of the sender |
| Directory (DHT) node | a key that changes daily, the node before, when it is asked | who stores or searches, a mailbox |
| Observer of a line | that the two ends talk, when and how much | the kind of a message, a mailbox |
| Two nodes together | what each of them knows, and what the times suggest | a shared value which joins the two sides |

**Before changing what is sent, passed on, stored or logged:**

- Fill in this table for before and after, prior to writing code. It goes into the PR as a section `Who learns what`;
  a PR without it is not merged. If it would show a gap which is not published yet, open no PR and tell the owner
  privately.
- A fresh reviewer looks at this question only and tries to break the three rules. The normal review does not
  replace that.

**Stop and ask the owner privately, before building or merging,** if a rule is broken, even slightly or "as it is
today" already; if anybody learns more than before; or if a departure from a specification costs protection, even if
there seems to be no other way. Put it first, in plain words with an example, and bring at least one solution without
the drawback. "By design", "accepted", "acceptable" and "low" are reasons to ask, not results. Never leave it only in
a list of limits. This also holds when the owner asked for the change: say so and offer a better way.

**Known exceptions, to be removed.** They are no precedent:

- The return path of a receipt shows the sender's mailbox to the last relay, to nodes passing the deposit on and to
  the node with the recipient's mailbox (rule 1).
- Nothing keeps the mailboxes of both sides from lying on the same node (rule 1).
- The entry node can also be the last relay. It then sees the phone's address and the recipient's mailbox, and with a
  receipt the sender's mailbox too (rule 1).
- A directory search shows the node that answers it the directory key of the chat and the mailbox of the searcher. If
  both sides ask the same node, it can connect them (rule 1). The answer lies readable in the searcher's mailbox, so
  the mailbox nodes of both sides can compare the key in it.
- All members of a group get the same ciphertext, so a node with two of their mailboxes can tell that they belong to
  the same group.
- With too few relays known, a message takes fewer stops, down to the entry node alone (rule 1).
- Packets have a fixed size, but the length field of the encrypted layer is readable. It shrinks with each layer and
  shows roughly how far the packet still has to go.
- Protocol 23: the handshake does not prove the identity of the node, and the directory key of a chat stays the same.

The list names what is published, mostly in the
[threat model](https://github.com/redPanda-project/docs/blob/main/docs/threat_model.adoc), and is not complete. Speak
up about old weaknesses too, documented or not. Report a gap which is not published to the owner privately, not in an
issue, commit, comment, test name or PR.

## Commands

- `tool/t SomeTest [Other#method]`, `tool/t --changed`: fast tests without Maven, log in `.t/test.log`. Run
  `tool/t --compile` before a push. No format check, coverage or `*IT` tests.
- `mvn spotless:apply`, `mvn test`, `mvn -Pe2e verify`, `mvn clean package`. CI decides.
- Protobuf sources are generated into `target/`; never edit them.

## Packages (`src/main/java/im/redpanda/`)

- `App`: composition root. `core`: `ServerContext`, `Server`, protocol 23 `Command`, state files.
- `transport`: connections of both protocols, `Peer`, `PeerList`. `transport.v24`: pure protocol 24 codecs.
- `routing`: garlic relay and return paths. `.graph`: node graph. `.way`: neighbour choice and forwarding.
- `mailbox`: mailboxes. `dht`: Kademlia records. `identity`: node and Kademlia ids.
- `crypto`: ports; `.suite`, `.provider.bc` (the only users of Bouncy Castle and `javax.crypto`), `.proto`,
  `.identity`, `.policy`.
- `ops`: settings, jobs, logging. `updater`: signed updates. `crypt.legacy`: frozen, unused.

What may depend on what: `.github/instructions/enterprise-java-quality.instructions.md` and
`src/test/java/im/redpanda/architecture/BoundedContextArchitectureTest.java`, which enforces it. A red list there means:
hand the thing down from the caller first, extend the list only on purpose. The lists are exact, so removing a
use can turn them red too.

## Protocol 23 and 24

- The switch is `Settings.PROTOCOL_24`, off by default; code reads `ServerContext.isProtocol24()`. A node speaks
  one of the two, never both. Do not turn it on in operation.
- 23: `Command` bytes, `InboundCommandProcessor`, `*V23`. 24: `transport.v24`, `CommandV24` with handlers in
  `CommandDispatcherV24`, `*V24`, `crypto.identity`, `crypto.policy`.
- Shared: `Peer`, `PeerList`, `ConnectionHandler`, the mailbox store and `OutboundService`, the DHT store,
  the updater. Despite its name, `Protocol23Suites` also serves code that runs with 24.
- `CommandHandlersV24Test` goes red for a command of 24 which a node receives and nothing handles.

## Words

- Mailbox: also `Outbound`, `Oh` (`OhId`, 20 bytes), `Handle` (`HandleRecord`, the lease on it). To
  *deposit* is to put a message in.
- Light client: the app, as opposed to a node.
- Flaschenpost ("message in a bottle"): a relayed packet; `FlaschenpostV2` is the fixed-size onion packet of
  23, `OnionPacketV24` that of 24. Garlic: layered encryption, one layer removed per node.
- Reverse garlic, `ReturnPath`: a way back prepared by the other side. R-ACK (`RoutingAck`): report on a
  deposit, sent over it.
- Link: a protocol 24 connection (`LinkV24`).

## Rules

- A new test must have been seen red without the change it checks. No mutation testing by hand.
- Tests wait for a condition, not for a time.
- Parts under 500 lines of product code.
- After each feature one small clean-up; the PR says how many lines were added and removed.
- No task numbers in comments.
- Comments citing `SPEC-crypto-agility` mean a document which is not published; the code, the crypto
  registry and the tests are what counts.
- `src/test/java/im/redpanda/architecture/RepositoryGuardsTest.java` limits large files and checks that paths
  named in the guides exist (write them in full, in backticks).

## Frozen and generated

- Golden tests and `src/test/resources/golden/`: frozen, see `src/test/java/im/redpanda/golden/README.md`.
- Vectors in `src/test/resources/crypto-vectors/` are shared with the app: never regenerate one to turn a
  test green.
- `src/main/resources/wire-registry.md`: generated,
  `mvn -q compile && java -cp target/classes im.redpanda.core.WireRegistry`.
- `src/main/resources/crypto-registry.json` and `crypto-registry.md`: generated,
  `mvn -q -DskipTests package && java -cp target/redpanda.jar im.redpanda.crypto.suite.CryptoRegistry`.
  `crypto-registry-published.txt` beside them is append-only, by hand.
- The app keeps copies of the `.proto` files, `wire-registry.md`,
  `crypto-registry.json` and the vectors: a change here needs one there.

- No new mutable `static` state: a process can run several nodes. Put it into `ServerContext`;
  `src/test/java/im/redpanda/architecture/StaticStateGuardTest.java` lists what all nodes share, and why.

## Lock order

Written down in the class comment of `PeerList`. Read it before taking a lock while holding another, and
add a new nesting there. `PeerListLockOrderTest` and `LinkTeardownLockOrderTest` cover two known cases;
nothing notices a new one.
