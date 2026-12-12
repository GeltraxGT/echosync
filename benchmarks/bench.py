"""EchoSync benchmarks: delta vs full-state bytes, partition convergence.

Run as ``python3 -m benchmarks.bench`` to print a table plus the raw
JSON, or import :func:`run_benchmark` and consume the dict.

Two scenarios, both with deterministic (seeded) workloads:

1. **Full-state vs delta bytes.** For each (document size, edit count)
   pair a source replica builds a document of N LWW keys, a peer syncs
   it fully, then the source makes K further edits. We measure the
   framed wire size of a full ``snapshot`` message against the framed
   ``delta`` that brings the peer (missing only those K edits) up to
   date, and report the ratio. Small documents with many edits can
   legitimately have ratio < 1 -- a snapshot of 10 keys is cheaper
   than 100 ops -- and the table says so honestly.

2. **Partition / heal.** N replicas are split into two groups. Every
   replica makes seeded random ops (LWW sets, OR-set add/remove,
   counter increments); each group gossips internally (ring topology,
   synchronous rounds) until it converges, with no traffic between
   groups. The partition then heals: ring gossip across all replicas,
   one hop per round, counting rounds and wall time until every
   replica's ``state()`` is identical.

The core ``Replica`` is imported lazily inside the benchmark so this
module imports cleanly before the core slice lands; ``run_benchmark``
also accepts a ``replica_factory`` so tests (or other CRDT cores with
the same contract API) can inject their own replica class.
"""

from __future__ import annotations

import json
import random
import time

from echosync.sync import apply_message, delta_for, snapshot
from echosync.wire import encode_message

__all__ = ["run_benchmark", "main"]

DEFAULT_SEED = 20261212
DEFAULT_DOC_SIZES = (10, 100, 1000)
DEFAULT_EDIT_COUNTS = (1, 10, 100)
DEFAULT_PARTITION_REPLICAS = 4
DEFAULT_OPS_PER_REPLICA = 25
_MAX_GOSSIP_ROUNDS = 100


def _default_replica_factory():
    # Lazy import: benchmarks.bench must import before echosync.replica
    # (Slice A) exists; it only needs the real core when actually run.
    from echosync.replica import Replica

    return Replica


def _size_scenario(factory, doc_keys: int, edits: int) -> dict:
    source = factory("bench-source")
    for i in range(doc_keys):
        source.set(f"key-{i:04d}", f"value-{i}")
    peer = factory("bench-peer")
    # Peer starts fully synced with the pre-edit document...
    apply_message(peer, delta_for(source, peer.vector()))
    # ...then the source makes `edits` further edits the peer misses.
    for j in range(edits):
        source.set(f"key-{j % doc_keys:04d}", f"edited-{j}")
    delta_msg = delta_for(source, peer.vector())
    full_bytes = len(encode_message(snapshot(source)))
    delta_bytes = len(encode_message(delta_msg))
    return {
        "doc_keys": doc_keys,
        "edits": edits,
        "full_state_bytes": full_bytes,
        "delta_bytes": delta_bytes,
        "delta_ops": len(delta_msg.get("ops", [])),
        "ratio": round(full_bytes / delta_bytes, 2) if delta_bytes else None,
    }


def _random_ops(replica, count: int, rng: random.Random) -> None:
    for _ in range(count):
        roll = rng.random()
        if roll < 0.5:
            replica.set(f"key-{rng.randrange(20):02d}", f"v{rng.randrange(10000)}")
        elif roll < 0.7:
            replica.add(f"tag-{rng.randrange(12)}")
        elif roll < 0.85:
            replica.remove(f"tag-{rng.randrange(12)}")
        else:
            replica.increment(rng.randrange(1, 4))


def _converged(replicas) -> bool:
    states = [r.state() for r in replicas]
    return all(state == states[0] for state in states[1:])


def _gossip_round(replicas) -> None:
    """One synchronous ring-gossip round: each replica sends its delta
    to the next replica in the ring. All messages are computed from
    round-start vectors, then applied, so information moves exactly
    one hop per round and round counts are deterministic."""
    messages = []
    for i, sender in enumerate(replicas):
        receiver = replicas[(i + 1) % len(replicas)]
        messages.append((receiver, delta_for(sender, receiver.vector())))
    for receiver, msg in messages:
        apply_message(receiver, msg)


def _gossip_until_converged(replicas) -> int:
    rounds = 0
    while not _converged(replicas):
        if rounds >= _MAX_GOSSIP_ROUNDS:
            raise RuntimeError(
                f"gossip did not converge within {_MAX_GOSSIP_ROUNDS} rounds"
            )
        _gossip_round(replicas)
        rounds += 1
    return rounds


def _partition_scenario(factory, replica_count: int, ops_per_replica: int, seed: int) -> dict:
    rng = random.Random(seed)
    replicas = [factory(f"node-{i}") for i in range(replica_count)]
    half = replica_count // 2
    groups = [replicas[:half], replicas[half:]]

    started = time.perf_counter()
    # Partitioned phase: ops on both sides, gossip only within a group.
    for replica in replicas:
        _random_ops(replica, ops_per_replica, rng)
    partition_rounds = max(_gossip_until_converged(group) for group in groups)

    # Heal: ring gossip across the whole fleet until all states match.
    heal_started = time.perf_counter()
    heal_rounds = _gossip_until_converged(replicas)
    heal_seconds = time.perf_counter() - heal_started
    total_seconds = time.perf_counter() - started

    return {
        "replicas": replica_count,
        "ops_per_replica": ops_per_replica,
        "partition_groups": [[r.id for r in group] for group in groups],
        "partition_rounds": partition_rounds,
        "heal_rounds": heal_rounds,
        "total_rounds": partition_rounds + heal_rounds,
        "converged": _converged(replicas),
        "heal_seconds": round(heal_seconds, 6),
        "total_seconds": round(total_seconds, 6),
    }


def run_benchmark(
    replica_factory=None,
    doc_sizes=DEFAULT_DOC_SIZES,
    edit_counts=DEFAULT_EDIT_COUNTS,
    partition_replicas=DEFAULT_PARTITION_REPLICAS,
    ops_per_replica=DEFAULT_OPS_PER_REPLICA,
    seed=DEFAULT_SEED,
) -> dict:
    """Run all benchmark scenarios and return a JSON-serialisable dict.

    Workloads are seeded and deterministic; only the wall-time fields
    vary between runs. ``replica_factory`` defaults to the real
    ``echosync.replica.Replica`` (imported lazily).
    """
    factory = replica_factory if replica_factory is not None else _default_replica_factory()
    return {
        "seed": seed,
        "sizes": [
            _size_scenario(factory, doc_keys, edits)
            for doc_keys in doc_sizes
            for edits in edit_counts
        ],
        "partition": _partition_scenario(
            factory, partition_replicas, ops_per_replica, seed
        ),
    }


def main() -> None:
    results = run_benchmark()
    print("EchoSync benchmark (seed %d)" % results["seed"])
    print()
    print("Full-state snapshot vs delta (framed wire bytes)")
    print(f"{'doc keys':>9} {'edits':>6} {'full bytes':>11} {'delta bytes':>12} {'ratio':>7}")
    for row in results["sizes"]:
        print(
            f"{row['doc_keys']:>9} {row['edits']:>6} "
            f"{row['full_state_bytes']:>11} {row['delta_bytes']:>12} "
            f"{row['ratio']:>6}x"
        )
    part = results["partition"]
    print()
    print(
        "Partition/heal: {replicas} replicas x {ops} ops, groups {groups}".format(
            replicas=part["replicas"],
            ops=part["ops_per_replica"],
            groups=" | ".join(",".join(g) for g in part["partition_groups"]),
        )
    )
    print(
        "  partition rounds {pr}, heal rounds {hr} "
        "({hs:.4f}s heal, {ts:.4f}s total), converged: {conv}".format(
            pr=part["partition_rounds"],
            hr=part["heal_rounds"],
            hs=part["heal_seconds"],
            ts=part["total_seconds"],
            conv=part["converged"],
        )
    )
    print()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
