# What must never be copied or turned back

A node keeps keys and counters that only move forward. A second copy that runs, or an older file put back,
is not the same node as before. This is about the operator's own `data/` directory; the names in the table carry the port.

| File | Holds | After an older copy is put back |
|---|---|---|
| `localSettings<port>.json` | node identity of protocol 23, update signatures | The signatures of newer updates are gone; the node cannot pass those updates on until it has them again. |
| `identityAnchor<port>.json` (protocol 24) | identity keys, hop keys, bundle sequence number | Hop keys made since are gone. The next bundle is numbered by the clock, so it is still newer unless the clock is behind. |
| `cryptoPolicy<port>.json` (protocol 24) | newest signed crypto policy | A newer policy which the node had is forgotten until it learns it again. |
| `outbound_v2_<port>.mapdb` | mailboxes, waiting messages, sequence numbers | Numbers can be given out again. A phone which has seen higher ones does not get the messages stored under them. |

The other files there (`peers.json` and `peers<port>.json`, node graph, key bundles) can be lost; the node fills them again.

**Two nodes with a copy of the same identity** are one node to the network, with two different sets of
mailboxes which drift apart. Never start a copy while the original runs. The same holds for a whole `data/` directory: copy none to start another process.

## What protects today

- The JSON state files are written to a temporary file first and then moved into place.
- An unreadable `identityAnchor<port>.json` is kept and reported, not replaced. An unreadable
  `localSettings<port>.json` is not: the node makes a new identity.
- The node does not replace its stored policy by an older one. A build with another root may.
- An update is taken only if it is newer than the stored record, the modification time of the jar or apk and a
  minimum built into the node. Copying the jar without keeping its time therefore raises that limit.

## What does not

Nothing notices that a whole `data/` directory is old or a second copy.
