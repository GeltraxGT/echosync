# EchoSync Protocol

**What if sync didn't need a server to be right?** EchoSync is a small
offline-first sync protocol: devices edit while disconnected, exchange only
the operations the other side is missing, and converge to identical state —
no central arbiter, no conflict dialogs. It is a toy, but a working one:
CRDT merge rules, a framed wire format, delta encoding, causal history
compaction, an RFC-style [SPEC.md](SPEC.md), and randomised property tests
proving convergence under shuffled, duplicated delivery.

**Live demo:** https://geltraxgt.github.io/echosync/ — two devices edit
offline (partition them), then sync and watch only the missing ops travel.

![Two devices converged after partition](docs/screenshots/converged.png)
![Delta packets during sync](docs/screenshots/sync.gif)

Part of the Crazy Concepts "Future Stack" series: small production-shaped
prototypes of future infrastructure — new protocols, gateways and encodings,
built honestly and measured.

## Design

A document is three CRDTs sharing one causal history:

| Type | Rule | Used for |
|---|---|---|
| LWW register map | winner = max `(lamport, replica)` | fields like `title` |
| OR-set | add-wins; remove cancels only observed add tags | tags / membership |
| PN-counter | per-replica cumulative P/N, merge by max | counts |

Each replica keeps a vector clock and an operation log. Sync is a handshake:
`hello(vector)` → peer replies `delta(ops you are missing)` — or a
`snapshot(state)` if you fell behind its compaction watermark — then `ack`.
Frames are `version | type | varint length | compact JSON | CRC32`.
Compaction prunes log ops dominated by an agreed watermark; peers behind the
watermark get a snapshot instead of a holed delta. Full details, message
formats and a convergence proof sketch (join-semilattice: merge is
commutative, associative, idempotent) are in [SPEC.md](SPEC.md).

```python
from echosync.replica import Replica
from echosync.sync import hello, apply_message

phone, laptop = Replica("phone"), Replica("laptop")
phone.set("title", "Field notes")     # offline edits...
laptop.add("urgent")
apply_message(phone, apply_message(laptop, hello(phone)))   # laptop -> phone
apply_message(laptop, apply_message(phone, hello(laptop))) # phone -> laptop
assert phone.state() == laptop.state()
```

## Benchmark: delta vs full-state

Real numbers from `python3 -m benchmarks.bench` (seed 20261212, framed wire
bytes; full-state = snapshot message, delta = only the missing edit ops):

| doc keys | edits | full bytes | delta bytes | ratio |
|---:|---:|---:|---:|---:|
| 10 | 1 | 564 | 188 | 3.0x |
| 100 | 1 | 4,348 | 191 | 22.8x |
| 100 | 10 | 4,374 | 1,154 | 3.8x |
| 1,000 | 1 | 43,953 | 194 | **226.6x** |
| 1,000 | 10 | 43,988 | 1,175 | 37.4x |
| 1,000 | 100 | 44,257 | 11,075 | 4.0x |
| 10 | 100 | 603 | 10,696 | 0.06x (snapshot wins) |

Delta wins big when the document is large and edits are few — the common
case for offline sync. When edits outnumber the document, EchoSync honestly
loses to a snapshot, which is exactly when compaction/snapshot fallback
should kick in. Partition test: 4 replicas x 25 ops, split 2|2, heal by
ring gossip — converged in 2 heal rounds (~0.09 s locally).

## Verify it yourself

```sh
git clone https://github.com/GeltraxGT/echosync
cd echosync
python3 -m unittest discover -s tests   # 104 tests incl. convergence properties
python3 -m benchmarks.bench             # table + JSON
python3 -m http.server                  # then open /web/ for the demo
```

Property tests: 25 seeds x 3 replicas x 60 concurrent random ops, delivered
shuffled and duplicated 1-3x, must converge to the in-order reference state;
merge commutativity/associativity/idempotence on random states.

## Honest limits

- Toy data types (one LWW map, one OR-set, one counter); no rich text,
  no nested documents, no schema.
- **No authentication, no encryption.** CRC32 detects corruption, not
  attackers. Anyone can forge ops; a dishonest clock can block real ops.
  Production use needs a signed, encrypted transport layer this prototype
  deliberately does not fake.
- JSON payloads (compact, but not a binary encoding); dedup `seen` set is
  never pruned, so memory grows with total ops.
- No Byzantine tolerance, no access control, no persistence layer.

## What it could become

Signed ops + encrypted deltas (the missing security layer), binary encoding
with dictionary compression, rich-text/list CRDTs, causal-stability garbage
collection of tombstones and the dedup set, and a relay that stores only
encrypted deltas it cannot read. The protocol shape — hello/delta/snapshot/
ack with watermark compaction — is the part meant to survive.

MIT licensed. Python 3.10+ standard library only.
