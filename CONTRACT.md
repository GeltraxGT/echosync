# EchoSync — binding contract

Owner: GeltraxGT only. Python 3.10+ stdlib only. No auth/encryption (honest limit).

## Core API (Slice A: echosync/clock.py, crdt.py, replica.py)
- `Replica(replica_id: str)`; attrs `.id`, `.clock` (dict replica->int seq), `.log` (list of op dicts), `.base_vector` (dict, compaction watermark, default {}), `.seen` (set of (replica,seq)).
- Local ops return the op dict and append to `.log`: `set(key, value)`, `add(elem)`, `remove(elem)`, `increment(amount=1)`, `decrement(amount=1)`.
- Reads: `get(key, default=None)`, `elements()` -> sorted list, `counter_value()` -> int, `vector()` -> dict copy of clock.
- `state()` -> JSON-serialisable dict:
  `{"lww": {key: [value, lamport, replica]}, "orset": {elem: {"adds": [[replica,seq],...], "removes": [[replica,seq],...]}}, "counter": {"p": {replica:int}, "n": {replica:int}}, "clock": {replica:int}}`
- `merge_state(state)` joins state (commutative, associative, idempotent).
- `apply_op(op)` -> bool; False if duplicate/already-seen; idempotent and order-independent for concurrent ops. Applying a remote op advances clock[origin] to at least op seq and lamport to at least op ts lamport.
- Op dict: `{"id":[replica,seq], "type":"lww.set"|"orset.add"|"orset.remove"|"counter.inc"|"counter.dec", "ts":[lamport,replica], ...}` plus `key`/`value` (lww), `elem`+`tag`=[replica,seq] (add), `elem`+`tags`=[[replica,seq],...] observed adds (remove), `amount`+`total` cumulative P or N for origin (counter).
- LWW winner: max (lamport, replica). OR-set: add-wins; element present iff an add tag not in removes. PN-counter value = sum(P)-sum(N); merge takes per-replica max.
- `ops_since(vector)` -> ops with seq > vector.get(origin,0), or None if vector is behind `.base_vector` for any replica (peer needs snapshot).
- Canonical equality: two replicas converged iff `state()` equal after normalising orset tag order (state() must emit sorted tags).

## Wire + sync (Slice B: echosync/wire.py, sync.py, benchmarks/bench.py)
- Message dicts: `{"type":"hello","from":id,"vector":{...}}`, `{"type":"delta","from":id,"vector":{...},"ops":[...]}`, `{"type":"snapshot","from":id,"vector":{...},"state":{...}}`, `{"type":"ack","from":id,"vector":{...}}`.
- `encode_message(msg)->bytes`, `decode_message(bytes)->dict`: frame = 1B version(1), 1B type code, varint payload length, compact-JSON payload, 4B CRC32 trailer. Corrupt/truncated frames raise ValueError.
- `hello(replica)`, `delta_for(replica, peer_vector)` -> delta msg, or snapshot msg if ops_since returns None. `apply_message(replica,msg)` -> ack msg (hello -> delta/snapshot reply is allowed instead; document choice in SPEC).
- `compact(replica, watermark)` -> dict stats {ops_pruned, log_bytes_before, log_bytes_after}; prunes log ops dominated by watermark, sets base_vector=max(base,watermark); state unchanged.
- `encode_vector(vector)->str` compact delta-varint+base64; `decode_vector(str)->dict` round-trips.
- `benchmarks/bench.py`: `run_benchmark()` -> dict with full-state vs delta bytes for several doc/edit sizes and partition-convergence rounds/time; `python3 -m benchmarks.bench` prints table + JSON. Deterministic seeds.

## Spec + demo (Slice C: SPEC.md, web/)
- SPEC.md RFC-style: abstract, terminology, data model, merge rules, message formats (frame layout table), sync handshake, compaction, convergence proof sketch (join-semilattice), security considerations (none: no auth/encryption), honest limits.
- web/index.html + web/echosync.css + web/echosync.js: two device panels, offline/online toggle, edit title (LWW), add/remove tags (OR-set), counter +/-, Sync button animating delta packets with byte counts, converged indicator, loading state, no external resources, keyboard accessible, reduced-motion respected. JS merge mirrors contract semantics for the demo data.
- tests/test_demo_contract.py checks demo files, no external URLs, required element ids.

## Verification bar
unittest discovery green on 3.10+3.12 incl. randomised convergence property tests (seeded): random ops, shuffled/duplicated delivery, all replicas converge; merge commutativity/idempotence. Benchmark numbers real, from run_benchmark(). Screenshots real captures.
