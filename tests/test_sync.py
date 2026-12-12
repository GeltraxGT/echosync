"""Sync handshake + compaction tests (Slice B).

Slice A's core Replica is built in parallel and is not in this clone,
so these tests run against FakeReplica: a minimal but faithful
implementation of the CONTRACT.md Replica interface (log, seen-dedup,
ops_since with base_vector fallback, state/merge_state join, vector).
It exists only to exercise wire/sync behaviour; the real CRDT core is
Slice A's echosync/replica.py. After integration these tests should
keep passing unchanged against the fake, and the same scenarios are
covered end-to-end by the core's own convergence tests.
"""

import copy
import unittest

from echosync.sync import (
    ack,
    apply_message,
    compact,
    delta_for,
    hello,
    snapshot,
)
from echosync.wire import decode_message, encode_message


class FakeReplica:
    """Minimal contract-faithful Replica stand-in for Slice B tests."""

    def __init__(self, replica_id):
        self.id = replica_id
        self.clock = {}
        self.log = []
        self.base_vector = {}
        self.seen = set()
        self._seq = 0
        self._lamport = 0
        self._lww = {}      # key -> [value, lamport, replica]
        self._orset = {}    # elem -> {"adds": set, "removes": set}
        self._p = {}
        self._n = {}

    # -- local ops ------------------------------------------------------
    def _local_op(self, op_type, **fields):
        self._seq += 1
        self._lamport += 1
        op = {
            "id": [self.id, self._seq],
            "type": op_type,
            "ts": [self._lamport, self.id],
        }
        op.update(fields)
        self.apply_op(op)
        return op

    def set(self, key, value):
        return self._local_op("lww.set", key=key, value=value)

    def add(self, elem):
        # tag is this op's own id; _local_op assigns seq = _seq + 1.
        return self._local_op("orset.add", elem=elem, tag=[self.id, self._seq + 1])

    def remove(self, elem):
        tags = sorted(self._orset.get(elem, {}).get("adds", set()))
        return self._local_op(
            "orset.remove", elem=elem, tags=[list(t) for t in tags]
        )

    def increment(self, amount=1):
        total = self._p.get(self.id, 0) + amount
        return self._local_op("counter.inc", amount=amount, total=total)

    def decrement(self, amount=1):
        total = self._n.get(self.id, 0) + amount
        return self._local_op("counter.dec", amount=amount, total=total)

    # -- reads ----------------------------------------------------------
    def get(self, key, default=None):
        entry = self._lww.get(key)
        return entry[0] if entry else default

    def elements(self):
        return sorted(
            elem
            for elem, tags in self._orset.items()
            if tags["adds"] - tags["removes"]
        )

    def counter_value(self):
        return sum(self._p.values()) - sum(self._n.values())

    def vector(self):
        return dict(self.clock)

    # -- replication ----------------------------------------------------
    def apply_op(self, op):
        origin, seq = op["id"]
        if (origin, seq) in self.seen:
            return False
        self.seen.add((origin, seq))
        self.log.append(copy.deepcopy(op))
        self.clock[origin] = max(self.clock.get(origin, 0), seq)
        self._lamport = max(self._lamport, op["ts"][0])
        if origin == self.id:
            self._seq = max(self._seq, seq)
        kind = op["type"]
        if kind == "lww.set":
            current = self._lww.get(op["key"])
            candidate = [op["value"], op["ts"][0], op["ts"][1]]
            if current is None or (candidate[1], candidate[2]) > (current[1], current[2]):
                self._lww[op["key"]] = candidate
        elif kind == "orset.add":
            entry = self._orset.setdefault(op["elem"], {"adds": set(), "removes": set()})
            entry["adds"].add(tuple(op["tag"]))
        elif kind == "orset.remove":
            entry = self._orset.setdefault(op["elem"], {"adds": set(), "removes": set()})
            entry["removes"].update(tuple(t) for t in op["tags"])
        elif kind == "counter.inc":
            self._p[origin] = max(self._p.get(origin, 0), op["total"])
        elif kind == "counter.dec":
            self._n[origin] = max(self._n.get(origin, 0), op["total"])
        else:
            raise ValueError(f"unknown op type {kind!r}")
        return True

    def state(self):
        return {
            "lww": {k: list(v) for k, v in self._lww.items()},
            "orset": {
                elem: {
                    "adds": [list(t) for t in sorted(tags["adds"])],
                    "removes": [list(t) for t in sorted(tags["removes"])],
                }
                for elem, tags in self._orset.items()
            },
            "counter": {"p": dict(self._p), "n": dict(self._n)},
            "clock": dict(self.clock),
        }

    def merge_state(self, state):
        for key, entry in state.get("lww", {}).items():
            current = self._lww.get(key)
            if current is None or (entry[1], entry[2]) > (current[1], current[2]):
                self._lww[key] = list(entry)
            self._lamport = max(self._lamport, entry[1])
        for elem, tags in state.get("orset", {}).items():
            mine = self._orset.setdefault(elem, {"adds": set(), "removes": set()})
            mine["adds"].update(tuple(t) for t in tags["adds"])
            mine["removes"].update(tuple(t) for t in tags["removes"])
        for origin, total in state.get("counter", {}).get("p", {}).items():
            self._p[origin] = max(self._p.get(origin, 0), total)
        for origin, total in state.get("counter", {}).get("n", {}).items():
            self._n[origin] = max(self._n.get(origin, 0), total)
        for origin, seq in state.get("clock", {}).items():
            self.clock[origin] = max(self.clock.get(origin, 0), seq)

    def ops_since(self, vector):
        for origin, base_seq in self.base_vector.items():
            if vector.get(origin, 0) < base_seq:
                return None
        return [
            op for op in self.log if op["id"][1] > vector.get(op["id"][0], 0)
        ]


def make_source():
    """Alice with a bit of every CRDT type; returns (alice, ops)."""
    alice = FakeReplica("alice")
    ops = [
        alice.set("title", "EchoSync"),
        alice.add("urgent"),
        alice.increment(3),
        alice.set("title", "EchoSync v2"),
        alice.decrement(1),
    ]
    return alice, ops


class TestHandshakeMessages(unittest.TestCase):
    def test_hello_shape(self):
        alice, _ = make_source()
        self.assertEqual(
            hello(alice),
            {"type": "hello", "from": "alice", "vector": {"alice": 5}},
        )

    def test_ack_shape(self):
        alice, _ = make_source()
        self.assertEqual(
            ack(alice), {"type": "ack", "from": "alice", "vector": {"alice": 5}}
        )

    def test_delta_contains_only_missing_ops(self):
        alice, ops = make_source()
        bob = FakeReplica("bob")
        for op in ops[:2]:
            bob.apply_op(op)
        msg = delta_for(alice, bob.vector())
        self.assertEqual(msg["type"], "delta")
        self.assertEqual(msg["from"], "alice")
        self.assertEqual(msg["vector"], {"alice": 5})
        self.assertEqual([op["id"] for op in msg["ops"]],
                         [["alice", 3], ["alice", 4], ["alice", 5]])

    def test_delta_for_up_to_date_peer_is_empty(self):
        alice, _ = make_source()
        msg = delta_for(alice, alice.vector())
        self.assertEqual(msg["type"], "delta")
        self.assertEqual(msg["ops"], [])

    def test_delta_for_none_vector_means_knows_nothing(self):
        alice, _ = make_source()
        msg = delta_for(alice, None)
        self.assertEqual(len(msg["ops"]), 5)

    def test_hello_reply_is_delta_and_converges(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        reply = apply_message(alice, hello(bob))
        self.assertEqual(reply["type"], "delta")
        ack_msg = apply_message(bob, reply)
        self.assertEqual(ack_msg, {"type": "ack", "from": "bob",
                                    "vector": {"alice": 5}})
        self.assertEqual(bob.state(), alice.state())
        self.assertEqual(bob.get("title"), "EchoSync v2")
        self.assertEqual(bob.elements(), ["urgent"])
        self.assertEqual(bob.counter_value(), 2)

    def test_ack_input_changes_nothing_and_returns_ack(self):
        alice, _ = make_source()
        before = alice.state()
        reply = apply_message(alice, {"type": "ack", "from": "bob",
                                       "vector": {"bob": 9}})
        self.assertEqual(reply, ack(alice))
        self.assertEqual(alice.state(), before)

    def test_duplicate_delta_is_idempotent(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        msg = delta_for(alice, {})
        first_ack = apply_message(bob, msg)
        state_after_first = bob.state()
        log_len = len(bob.log)
        second_ack = apply_message(bob, msg)
        self.assertEqual(second_ack, first_ack)
        self.assertEqual(bob.state(), state_after_first)
        self.assertEqual(len(bob.log), log_len)

    def test_full_handshake_over_wire_frames(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        bob.set("owner", "bob")
        # bob -> alice hello, alice replies delta, bob acks; then the
        # reverse direction so alice also learns bob's op.
        reply = apply_message(alice, decode_message(encode_message(hello(bob))))
        ack_msg = apply_message(bob, decode_message(encode_message(reply)))
        self.assertEqual(ack_msg["vector"], {"alice": 5, "bob": 1})
        reply2 = apply_message(bob, decode_message(encode_message(hello(alice))))
        apply_message(alice, decode_message(encode_message(reply2)))
        self.assertEqual(alice.state(), bob.state())

    def test_malformed_messages_raise(self):
        alice, _ = make_source()
        for bad in (
            {"type": "ping", "from": "bob", "vector": {}},
            {"from": "bob"},
            {"type": "delta", "from": "bob", "vector": {}},
            {"type": "delta", "from": "bob", "vector": {}, "ops": "nope"},
            {"type": "delta", "from": "bob", "vector": {}, "ops": [42]},
            {"type": "snapshot", "from": "bob", "vector": {}},
            {"type": "hello", "from": "bob", "vector": {"bob": -1}},
            "not-a-dict",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    apply_message(alice, bad)


class TestSnapshotFallback(unittest.TestCase):
    def test_peer_behind_base_gets_snapshot(self):
        alice, _ = make_source()
        compact(alice, {"alice": 5})
        msg = delta_for(alice, {})  # peer knows nothing, ops are pruned
        self.assertEqual(msg["type"], "snapshot")
        self.assertEqual(msg["vector"], {"alice": 5})
        self.assertEqual(msg["state"], alice.state())

    def test_peer_at_base_still_gets_delta(self):
        alice, _ = make_source()
        compact(alice, {"alice": 3})
        msg = delta_for(alice, {"alice": 3})
        self.assertEqual(msg["type"], "delta")
        self.assertEqual([op["id"][1] for op in msg["ops"]], [4, 5])

    def test_hello_from_behind_peer_replies_snapshot(self):
        alice, _ = make_source()
        compact(alice, alice.vector())
        bob = FakeReplica("bob")
        reply = apply_message(alice, hello(bob))
        self.assertEqual(reply["type"], "snapshot")

    def test_snapshot_apply_converges_and_acks(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        ack_msg = apply_message(bob, snapshot(alice))
        self.assertEqual(ack_msg, {"type": "ack", "from": "bob",
                                    "vector": {"alice": 5}})
        self.assertEqual(bob.state(), alice.state())

    def test_snapshot_receiver_serves_snapshot_to_behind_peer(self):
        # Bob joined via snapshot, so his log has none of alice's ops:
        # a fresh peer must get a snapshot from bob, not a holed delta.
        alice, _ = make_source()
        bob = FakeReplica("bob")
        apply_message(bob, snapshot(alice))
        carol = FakeReplica("carol")
        msg = delta_for(bob, carol.vector())
        self.assertEqual(msg["type"], "snapshot")
        apply_message(carol, msg)
        self.assertEqual(carol.state(), alice.state())

    def test_snapshot_then_delta_continues(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        apply_message(bob, snapshot(alice))
        alice.set("title", "EchoSync v3")
        msg = delta_for(alice, bob.vector())
        self.assertEqual(msg["type"], "delta")
        self.assertEqual(len(msg["ops"]), 1)
        apply_message(bob, msg)
        self.assertEqual(bob.get("title"), "EchoSync v3")
        self.assertEqual(bob.state(), alice.state())


class TestCompaction(unittest.TestCase):
    def test_compact_prunes_and_reports_stats(self):
        alice, _ = make_source()
        stats = compact(alice, {"alice": 3})
        self.assertEqual(stats["ops_pruned"], 3)
        self.assertEqual([op["id"][1] for op in alice.log], [4, 5])
        self.assertLess(stats["log_bytes_after"], stats["log_bytes_before"])
        self.assertGreater(stats["log_bytes_after"], 0)
        self.assertEqual(alice.base_vector, {"alice": 3})

    def test_compact_leaves_state_unchanged(self):
        alice, _ = make_source()
        before = alice.state()
        compact(alice, alice.vector())
        self.assertEqual(alice.state(), before)
        self.assertEqual(alice.log, [])

    def test_base_vector_never_regresses(self):
        alice, _ = make_source()
        compact(alice, {"alice": 4})
        stats = compact(alice, {"alice": 2})  # stale watermark
        self.assertEqual(alice.base_vector, {"alice": 4})
        self.assertEqual(stats["ops_pruned"], 0)

    def test_compact_only_prunes_dominated_origins(self):
        alice, _ = make_source()
        bob = FakeReplica("bob")
        bob.set("owner", "bob")
        bob.increment(1)
        apply_message(alice, delta_for(bob, alice.vector()))
        stats = compact(alice, {"alice": 5})  # bob's ops not dominated
        self.assertEqual(stats["ops_pruned"], 5)
        self.assertEqual([op["id"][0] for op in alice.log], ["bob", "bob"])

    def test_peer_behind_base_gets_snapshot_after_compaction(self):
        alice, ops = make_source()
        bob = FakeReplica("bob")
        bob.apply_op(ops[0])  # bob only ever saw op 1
        compact(alice, {"alice": 5})
        msg = delta_for(alice, bob.vector())
        self.assertEqual(msg["type"], "snapshot")
        apply_message(bob, msg)
        self.assertEqual(bob.state(), alice.state())

    def test_pruned_op_redelivery_is_noop(self):
        alice, ops = make_source()
        compact(alice, alice.vector())
        before = alice.state()
        # seen is retained through compaction, so the old op dedups
        # instead of re-entering the log.
        self.assertFalse(alice.apply_op(ops[0]))
        self.assertEqual(alice.log, [])
        self.assertEqual(alice.state(), before)

    def test_compact_rejects_bad_watermark(self):
        alice, _ = make_source()
        for bad in ({"alice": -1}, {"alice": "3"}, [("alice", 3)]):
            with self.assertRaises(ValueError):
                compact(alice, bad)


if __name__ == "__main__":
    unittest.main()
