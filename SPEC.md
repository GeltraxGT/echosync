# EchoSync Protocol Specification

```
Status:       Experimental
Version:      1 (wire frame version 1)
Intended use: Offline-first synchronisation of small shared documents
              between replicas that edit independently and sync later.
```

## Abstract

EchoSync is an offline-first synchronisation protocol built on three
conflict-free replicated data types (CRDTs): a last-writer-wins (LWW)
register map, an observed-remove set (OR-set) with add-wins semantics, and a
PN-counter. Each replica applies local edits immediately, records them as
operations in a local log, and later exchanges only the operations a peer is
missing (delta sync). Because every merge rule is a join in a semilattice —
commutative, associative, and idempotent — replicas that have seen the same
operations converge to identical state regardless of delivery order or
duplication. When a peer has fallen behind the retained operation history,
the protocol falls back to sending a full state snapshot. EchoSync is a
small, dependency-free reference protocol (Python 3.10+ standard library
only). It deliberately provides **no authentication and no encryption**; see
[Security Considerations](#security-considerations).

## Terminology

The key words **MUST**, **MUST NOT**, **SHOULD**, and **MAY** in this
document are to be interpreted as described in RFC 2119.

- **Replica** — one copy of the shared document, identified by a unique
  string `replica_id`. Replicas edit independently, including while offline.
- **Operation (op)** — a single recorded edit, uniquely identified by
  `(replica, seq)` where `seq` is the origin replica's per-replica sequence
  number.
- **Vector clock** — a map `{replica: seq}` recording, for each replica, the
  highest sequence number observed from it. A replica's vector summarises
  exactly which operations it has seen.
- **Lamport timestamp** — a logical clock value paired with the origin
  replica id as `[lamport, replica]`, used to order LWW writes. It advances
  on every local operation and to at least the timestamp of any applied
  remote operation.
- **Delta** — the set of operations a peer is missing, computed from the
  peer's vector clock.
- **Snapshot** — the full serialised state of a replica, sent when a delta
  can no longer be computed because the needed history was compacted away.
- **Watermark / base vector** — the compaction horizon: operations dominated
  by the watermark MAY be pruned from the log. The replica records the
  watermark as its `base_vector`.
- **Converged** — two replicas are converged iff their `state()` values are
  equal (with OR-set tags emitted in sorted order, so equality is canonical).

## Data Model

A replica's document consists of three CRDTs plus its vector clock. The
serialised state is a JSON-compatible dictionary:

```json
{
  "lww":     { "<key>": ["<value>", <lamport>, "<replica>"] },
  "orset":   { "<elem>": { "adds":    [["<replica>", <seq>], ...],
                           "removes": [["<replica>", <seq>], ...] } },
  "counter": { "p": { "<replica>": <int> }, "n": { "<replica>": <int> } },
  "clock":   { "<replica>": <int> }
}
```

### LWW register map

Each key maps to `[value, lamport, replica]`, the winning write. A write
wins iff its `(lamport, replica)` pair is greater than the incumbent's,
compared lexicographically: higher Lamport timestamp first, replica id as
the deterministic tie-break for concurrent writes. `get(key, default)`
returns the winning value or the default if the key was never written.

### OR-set (add-wins)

Each element carries a set of add tags and a set of removed tags. Every
`add(elem)` mints a fresh unique tag `[replica, seq]` (the operation's own
id). `remove(elem)` records exactly the add tags the removing replica has
observed for that element. An element is present iff at least one of its
add tags is not in its removes. Because a remove only cancels adds it has
observed, a concurrent add survives a concurrent remove: the set is
**add-wins**. `elements()` returns the present elements as a sorted list.

### PN-counter

The counter is two grow-only maps, `p` (increments) and `n` (decrements),
keyed by replica. A replica only ever increases its own entry in `p` or
`n`. The counter value is `sum(p.values()) - sum(n.values())`. Merging
takes the per-replica maximum of each map, so concurrent increments and
decrements on different replicas all count.

### Vector clock and Lamport clock

`clock` maps each replica id to the highest sequence number observed from
it; `vector()` returns a copy. The Lamport clock orders LWW writes and is
carried in each operation's `ts` field as `[lamport, replica]`. Applying a
remote operation advances `clock[origin]` to at least the operation's
sequence number and the local Lamport clock to at least the operation's
Lamport timestamp.

## Operation Format

Local operations (`set`, `add`, `remove`, `increment`, `decrement`) return
the operation dictionary and append it to the replica's log. Every operation
has the common fields `id`, `type`, and `ts`, plus type-specific fields:

| Field    | Type                     | Applies to        | Meaning |
|----------|--------------------------|-------------------|---------|
| `id`     | `[replica, seq]`         | all               | Globally unique operation id; `seq` is the origin's sequence number. |
| `type`   | string                   | all               | One of `lww.set`, `orset.add`, `orset.remove`, `counter.inc`, `counter.dec`. |
| `ts`     | `[lamport, replica]`     | all               | Lamport timestamp of the operation at its origin. |
| `key`    | string                   | `lww.set`         | Register key being written. |
| `value`  | JSON value               | `lww.set`         | New register value. |
| `elem`   | string                   | `orset.add`, `orset.remove` | Set element affected. |
| `tag`    | `[replica, seq]`         | `orset.add`       | Unique tag minted for this add (equal to the op `id`). |
| `tags`   | `[[replica, seq], ...]`  | `orset.remove`    | Add tags observed by the remover; only these are cancelled. |
| `amount` | int                      | `counter.inc`, `counter.dec` | Magnitude of this increment/decrement (default 1). |
| `total`  | int                      | `counter.inc`, `counter.dec` | Origin's cumulative P (for `inc`) or N (for `dec`) total after this operation. |

Counter operations carry the cumulative `total` (not just the delta) so
that applying them is a per-replica `max`, which is idempotent and
order-independent even if intermediate operations arrive late or twice.

`apply_op(op)` returns `True` if the operation was new and `False` if it
was a duplicate (its `(replica, seq)` is already in the replica's seen set).
Applying operations is idempotent and order-independent for concurrent
operations.

## Merge Rules

`merge_state(state)` joins another replica's serialised state into the
local one:

- **LWW:** for each key, keep the entry with the greater
  `(lamport, replica)` pair.
- **OR-set:** union the `adds` tags and union the `removes` tags per
  element. Presence is then derived: an element is present iff some add tag
  is not removed.
- **PN-counter:** per-replica `max` for both the `p` and `n` maps.
- **Clock:** per-replica `max` of the vector clocks.

Each rule is a least-upper-bound join, so `merge_state` is commutative,
associative, and idempotent (see
[Convergence](#convergence-proof-sketch)).

## Message Formats

Sync exchanges four message types. Messages are dictionaries:

| Type       | Fields                          | Meaning |
|------------|---------------------------------|---------|
| `hello`    | `type`, `from`, `vector`        | "Here is what I have seen; send me what I am missing." |
| `delta`    | `type`, `from`, `vector`, `ops` | The operations the recipient is missing, plus the sender's vector. |
| `snapshot` | `type`, `from`, `vector`, `state` | Full state, sent when a delta cannot be computed (see [Compaction](#causal-history-compaction)). |
| `ack`      | `type`, `from`, `vector`        | Acknowledges applied state; carries the receiver's updated vector. |

### Frame layout

`encode_message(msg)` serialises a message to a binary frame;
`decode_message(bytes)` parses one back. The frame layout is:

| Offset | Size     | Field |
|--------|----------|-------|
| 0      | 1 byte   | Protocol version. MUST be `1`. |
| 1      | 1 byte   | Message type code identifying `hello`, `delta`, `snapshot`, or `ack`. |
| 2      | varint   | Payload length in bytes (unsigned variable-length integer). |
| 2+n    | variable | Payload: the message dictionary as compact JSON (no insignificant whitespace), UTF-8 encoded. |
| end-4  | 4 bytes  | CRC32 checksum trailer over the frame, for corruption detection. |

A receiver MUST reject corrupt or truncated frames: `decode_message`
raises `ValueError` if the frame is too short, the version is unsupported,
the declared payload length does not match the frame, the payload is not
valid JSON, or the CRC32 does not match. The CRC32 detects accidental
corruption only; it is **not** a message authentication code and provides
no protection against tampering (see
[Security Considerations](#security-considerations)).

Vector clocks MAY be encoded compactly for transport or storage:
`encode_vector(vector)` produces a string using delta-varint encoding of
the entries followed by base64, and `decode_vector(str)` round-trips it
back to the identical dictionary.

## Sync Handshake

A sync round between replicas A (initiator) and B proceeds as follows:

1. A sends `hello` carrying A's vector clock.
2. B computes what A is missing with `delta_for(B, A.vector)`:
   - if the needed operations are still in B's log, B replies with a
     `delta` message containing those operations;
   - if A is behind B's compaction watermark, B replies with a `snapshot`
     message containing B's full state instead.
3. A applies the reply (`apply_message`): delta operations are applied one
   by one (duplicates ignored), or the snapshot state is merged. A returns
   an `ack` carrying A's updated vector.

The exchange is symmetric: to converge both ways, each side runs the same
handshake (or equivalently, each sends the other a `delta_for` computed
from the other's advertised vector). `apply_message(replica, msg)` returns
an `ack` message, except for `hello`, where the reply is the `delta` or
`snapshot` message itself — that is the documented choice for this
implementation, since the delta/snapshot is the useful response to a hello
and its `vector` field already tells the initiator what the responder has
seen.

Delivery is **at-least-once**: messages and operations MAY be duplicated or
reordered in transit. Receivers deduplicate operations by `(replica, seq)`
via the seen set, and every merge rule tolerates reordering, so no
exactly-once transport is required. A lost message is recovered simply by
running another sync round; the next `hello` re-advertises the receiver's
vector and the missing operations are sent again.

## Delta Encoding

`ops_since(vector)` returns the logged operations whose sequence number is
greater than `vector.get(origin, 0)` for their origin replica — exactly the
operations the holder of `vector` has not seen. It returns `None` if
`vector` is behind the replica's `base_vector` for any replica, meaning
some needed operations have been compacted away and a snapshot is required
instead.

Delta sync therefore transfers bytes proportional to the number of
*unseen edits*, not to the size of the document. A peer that is already up
to date receives an empty `ops` list. The full-state alternative — sending
`state()` on every sync — is what the snapshot message does, and is
reserved for peers too far behind for a delta.

## Causal History Compaction

Operation logs grow without bound unless pruned. `compact(replica,
watermark)` prunes log operations dominated by `watermark` (an operation
from replica `r` with sequence `s` is dominated when
`s <= watermark.get(r, 0)`), sets
`base_vector = max(base_vector, watermark)` per replica, and returns
statistics: `{ops_pruned, log_bytes_before, log_bytes_after}`. Compaction
MUST NOT change the replica's state; it only discards history.

The watermark is a causal-stability claim: the caller asserts that every
peer that will ever sync has already seen all operations up to the
watermark (for example, because all known peers have acknowledged vectors
at or beyond it). EchoSync does not verify this claim. If the claim is
wrong — or a brand-new or long-offline peer appears with an older vector —
correctness is still preserved by the **snapshot fallback**: `ops_since`
returns `None` for such a peer and `delta_for` sends a full `snapshot`,
which the peer merges. The cost of an over-eager watermark is therefore
bandwidth (a snapshot instead of a small delta), never divergence.

## Convergence Proof Sketch

Claim: any two replicas that have applied the same set of operations (or
merged states derived from the same set of operations) hold identical
`state()`.

Each component of the state is a join-semilattice under its merge rule:

- **LWW register:** entries are totally ordered by `(lamport, replica)`;
  merge takes the maximum. Maximum over a total order is commutative,
  associative, and idempotent.
- **OR-set:** `adds` and `removes` are sets; merge is set union, which is
  commutative, associative, and idempotent. Element presence is a pure
  function of the two sets, so equal sets give equal elements.
- **PN-counter:** `p` and `n` are maps merged by per-replica `max`; max is
  commutative, associative, and idempotent, and so is the pointwise join.
  The value `sum(p) - sum(n)` is a pure function of the maps.
- **Vector clock:** merged by per-replica `max`, likewise a join.

The product of join-semilattices is a join-semilattice, so `merge_state`
as a whole is commutative, associative, and idempotent: merging the same
states in any order, any number of times, yields the same least upper
bound. Operation application is the same join in miniature — each op
contributes one LWW candidate, one add/remove tag set, or one cumulative
counter total applied by `max` — so applying a set of operations in any
order yields the join of their contributions. Combined with at-least-once
delivery and deduplication by `(replica, seq)` (duplicates are detected
and ignored, and would be harmless joins even if re-applied), any delivery
schedule that eventually delivers every operation to every replica —
directly as deltas, or indirectly via snapshots of states that include
them — makes all replicas converge to the same state. Canonical equality
(sorted OR-set tags in `state()`) makes this convergence directly testable
by dictionary comparison.

## Benchmark Methodology

`benchmarks/bench.py` provides `run_benchmark()`, which returns a
dictionary of measurements; `python3 -m benchmarks.bench` prints a table
plus the same data as JSON. All workloads use deterministic seeds so runs
are reproducible and comparable.

The benchmark compares, for several document sizes and edit counts:

- **Full-state bytes** — the size of sending the whole serialised `state()`
  (the snapshot strategy) on every sync.
- **Delta bytes** — the size of the `delta` message carrying only the
  operations the peer has not seen, for the same edit workload.

The expected shape of the result is that full-state cost grows with
document size while delta cost grows with the number of unseen edits, so
delta sync wins by more as documents grow and edits stay small; the
benchmark reports the measured bytes rather than asserting a ratio.

It also measures **partition convergence**: replicas edit independently
while partitioned, then sync; the benchmark reports the number of sync
rounds and wall-clock time needed for all replicas to reach identical
state. Numbers are measured on the machine running the benchmark and are
reported as-is; they characterise this reference implementation, not a
performance guarantee.

## Security Considerations

EchoSync provides **no authentication and no encryption**. This is a
deliberate, documented limitation of the reference protocol, not an
oversight:

- Any party that can reach a replica can read its state, send it
  operations, and have those operations merged. There is no notion of
  identity, permission, or ownership; `replica_id` values are unauthenticated
  labels, and a malicious peer can forge operations under any replica id,
  including LWW writes with inflated Lamport timestamps that win every
  register.
- Payloads are compact JSON in cleartext. The CRC32 trailer detects
  accidental corruption only and MUST NOT be treated as integrity
  protection against an active attacker.
- There is no Byzantine fault tolerance: a faulty or malicious replica can
  poison shared state, and honest replicas will faithfully merge the poison.

Deployments that need confidentiality or authenticity MUST run EchoSync
inside a trusted channel provided by something else (for example, an
authenticated, encrypted transport between known devices) and MUST NOT
expose a replica to untrusted peers. Adding authentication or encryption
to the protocol itself is future work, not a property of this version.

## Limitations

- **Toy data types.** One LWW register map, one OR-set, and one PN-counter
  per document. There is no list/text CRDT, no nested documents, and no
  per-key typing or schema.
- **JSON payload.** Operations and state are JSON; binary values must be
  encoded by the application, and JSON's number/string model bounds what
  values can round-trip exactly.
- **No Byzantine tolerance**, no authentication, no encryption (see above).
- **History growth.** The log and OR-set tag sets grow until compaction;
  compaction depends on a caller-supplied watermark, and an over-eager
  watermark forces snapshot fallback for lagging peers.
- **LWW data loss by design.** Concurrent writes to the same key keep only
  the `(lamport, replica)` winner; the losing value is discarded, not
  retained as a conflict for the application to resolve.
- **No transport.** EchoSync defines messages and frames, not sockets,
  discovery, or peer management; carrying frames between replicas is the
  application's job.

## Future Work

- Authenticated, encrypted transport profile (signed operations, verified
  replica identities) so replicas can sync over untrusted networks.
- Additional CRDT types (sequence/text, LWW element set variants, counters
  with reset semantics) under the same delta/snapshot machinery.
- Automatic watermark advancement from acknowledged peer vectors, instead
  of a caller-supplied compaction horizon.
- A binary payload encoding to replace compact JSON where size matters,
  behind the same frame layout and version byte.
- Tombstone/tag garbage collection for the OR-set once removals are
  causally stable.

Implementation note: the reference implementation never prunes its
duplicate-detection (`seen`) set, so dedup memory grows with total op
count even after log compaction. A production version would fold dedup
into the compaction watermark.
