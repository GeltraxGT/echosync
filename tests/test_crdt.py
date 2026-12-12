"""Unit tests for the EchoSync core CRDTs (Slice A).

Randomised convergence properties live in test_convergence.py; this file
pins the contract surface: op shapes, LWW tie-break, OR-set add-wins,
PN-counter totals, duplicate handling, ops_since and merge bookkeeping.
"""

import copy
import json
import math
import unittest

from echosync import LamportClock, Replica, join_states
from echosync.clock import merge_vectors, vector_behind, vector_dominates
from echosync.crdt import empty_state, normalize_state


def deliver(ops, *replicas):
    for replica in replicas:
        for op in ops:
            replica.apply_op(op)


class TestReplicaBasics(unittest.TestCase):
    def test_fresh_replica(self):
        r = Replica("a")
        self.assertEqual(r.id, "a")
        self.assertEqual(r.clock, {})
        self.assertEqual(r.log, [])
        self.assertEqual(r.base_vector, {})
        self.assertEqual(r.seen, set())
        self.assertEqual(r.vector(), {})
        self.assertIsNone(r.get("missing"))
        self.assertEqual(r.get("missing", "fallback"), "fallback")
        self.assertEqual(r.elements(), [])
        self.assertEqual(r.counter_value(), 0)
        self.assertEqual(
            r.state(),
            {"lww": {}, "orset": {}, "counter": {"p": {}, "n": {}}, "clock": {}},
        )

    def test_invalid_replica_id(self):
        for bad in ("", None, 7):
            with self.assertRaises(ValueError):
                Replica(bad)

    def test_local_ops_shape_seq_and_lamport(self):
        r = Replica("a")
        op1 = r.set("title", "hello")
        op2 = r.add("x")
        op3 = r.remove("x")
        op4 = r.increment()
        op5 = r.decrement(2)
        self.assertEqual(
            op1,
            {"id": ["a", 1], "type": "lww.set", "ts": [1, "a"],
             "key": "title", "value": "hello"},
        )
        self.assertEqual(
            op2,
            {"id": ["a", 2], "type": "orset.add", "ts": [2, "a"],
             "elem": "x", "tag": ["a", 2]},
        )
        self.assertEqual(
            op3,
            {"id": ["a", 3], "type": "orset.remove", "ts": [3, "a"],
             "elem": "x", "tags": [["a", 2]]},
        )
        self.assertEqual(
            op4,
            {"id": ["a", 4], "type": "counter.inc", "ts": [4, "a"],
             "amount": 1, "total": 1},
        )
        self.assertEqual(
            op5,
            {"id": ["a", 5], "type": "counter.dec", "ts": [5, "a"],
             "amount": 2, "total": 2},
        )
        self.assertEqual(r.log, [op1, op2, op3, op4, op5])
        self.assertEqual(r.clock, {"a": 5})
        self.assertEqual(r.vector(), {"a": 5})
        self.assertEqual(
            r.seen, {("a", 1), ("a", 2), ("a", 3), ("a", 4), ("a", 5)}
        )
        self.assertEqual(r.get("title"), "hello")
        self.assertEqual(r.elements(), [])
        self.assertEqual(r.counter_value(), -1)

    def test_state_is_json_serialisable_with_sorted_tags(self):
        a, b = Replica("b"), Replica("a")  # ids chosen to force sorting
        ops = [a.add("x"), b.add("x"), a.add("y")]
        deliver(ops, a, b)
        state = a.state()
        json.dumps(state)  # must not raise
        self.assertEqual(state["orset"]["x"]["adds"], [["a", 1], ["b", 1]])
        self.assertEqual(list(state["clock"]), ["a", "b"])
        self.assertEqual(state, b.state())

    def test_boundary_copies(self):
        r = Replica("a")
        value = {"nested": [1, 2]}
        op = r.set("k", value)
        value["nested"].append(3)       # caller mutates after set
        op["value"]["nested"].append(4)  # caller mutates returned op
        self.assertEqual(r.get("k"), {"nested": [1, 2]})
        self.assertEqual(r.log[0]["value"], {"nested": [1, 2]})
        got = r.get("k")
        got["nested"].append(5)
        self.assertEqual(r.get("k"), {"nested": [1, 2]})
        state = r.state()
        state["lww"]["k"][0]["nested"].append(6)
        state["clock"]["a"] = 99
        self.assertEqual(r.get("k"), {"nested": [1, 2]})
        self.assertEqual(r.clock, {"a": 1})
        vector = r.vector()
        vector["a"] = 99
        self.assertEqual(r.clock, {"a": 1})
        since = r.ops_since({})
        since[0]["value"]["nested"].append(7)
        self.assertEqual(r.log[0]["value"], {"nested": [1, 2]})

    def test_json_value_validation(self):
        r = Replica("a")
        for good in (None, True, 3, 2.5, "s", [1, "x"], {"a": [None]}):
            r.set("k", good)
            self.assertEqual(r.get("k"), good)
        for bad in ((1, 2), {1, 2}, math.nan, math.inf, {1: "x"}, object()):
            with self.assertRaises(ValueError):
                r.set("k", bad)

    def test_key_elem_amount_validation(self):
        r = Replica("a")
        with self.assertRaises(ValueError):
            r.set(1, "v")
        with self.assertRaises(ValueError):
            r.add(None)
        with self.assertRaises(ValueError):
            r.remove(3)
        for bad_amount in (0, -1, 1.5, True, "1"):
            with self.assertRaises(ValueError):
                r.increment(bad_amount)
            with self.assertRaises(ValueError):
                r.decrement(bad_amount)
        self.assertEqual(r.log, [])  # failed ops allocate no seq
        self.assertEqual(r.clock, {})


class TestClock(unittest.TestCase):
    def test_lamport_tick_and_observe(self):
        clock = LamportClock()
        self.assertEqual(clock.tick(), 1)
        self.assertEqual(clock.tick(), 2)
        self.assertEqual(clock.observe(10), 10)
        self.assertEqual(clock.tick(), 11)  # strictly greater than observed
        self.assertEqual(clock.observe(5), 11)  # never goes backwards

    def test_vector_helpers(self):
        self.assertEqual(
            merge_vectors({"a": 2, "b": 0}, {"a": 1, "c": 3}),
            {"a": 2, "c": 3},
        )
        self.assertTrue(vector_dominates({"a": 2}, {"a": 2}))
        self.assertTrue(vector_dominates({"a": 2, "b": 1}, {"a": 1}))
        self.assertFalse(vector_dominates({"a": 1}, {"a": 2}))
        self.assertTrue(vector_behind({"a": 1}, {"a": 2}))
        self.assertTrue(vector_behind({}, {"a": 1}))
        self.assertFalse(vector_behind({"a": 2}, {"a": 2}))
        self.assertFalse(vector_behind({"a": 2}, {}))

    def test_receive_advances_clock_and_lamport(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.set("k", i) for i in range(5)]  # lamports 1..5, seqs 1..5
        self.assertTrue(b.apply_op(ops[-1]))     # out of order, gap below
        self.assertEqual(b.clock, {"a": 5})
        self.assertEqual(b.lamport, 5)
        local = b.set("k", "mine")
        self.assertEqual(local["ts"], [6, "b"])  # beats everything seen
        self.assertEqual(b.get("k"), "mine")
        # The skipped ops can still arrive later; they lose LWW but apply.
        for op in ops[:-1]:
            self.assertTrue(b.apply_op(op))
        self.assertEqual(b.get("k"), "mine")
        self.assertEqual(b.clock, {"a": 5, "b": 1})


class TestLWW(unittest.TestCase):
    def test_tie_break_by_replica_id_both_orders(self):
        a, b = Replica("a"), Replica("b")
        op_a = a.set("title", "from a")  # ts [1, "a"]
        op_b = b.set("title", "from b")  # ts [1, "b"] -- wins the tie
        deliver([op_a, op_b], a)
        deliver([op_b, op_a], b)
        self.assertEqual(a.get("title"), "from b")
        self.assertEqual(b.get("title"), "from b")
        self.assertEqual(a.state(), b.state())

    def test_higher_lamport_wins_regardless_of_replica(self):
        a, b = Replica("a"), Replica("b")
        op_b = b.set("k", "b first")     # ts [1, "b"]
        a.apply_op(op_b)
        op_a = a.set("k", "a later")     # ts [2, "a"] -- lamport wins
        b.apply_op(op_a)
        self.assertEqual(a.get("k"), "a later")
        self.assertEqual(b.get("k"), "a later")

    def test_stale_write_does_not_overwrite(self):
        a, b = Replica("a"), Replica("b")
        stale = a.set("k", "old")
        b.apply_op(stale)
        fresh = b.set("k", "new")
        a.apply_op(fresh)
        # Re-delivery of the stale op is a duplicate; a fresh replica
        # receiving fresh-then-stale also keeps the fresh value.
        c = Replica("c")
        deliver([fresh, stale], c)
        self.assertEqual(c.get("k"), "new")
        self.assertEqual(a.state(), c.state())


class TestORSet(unittest.TestCase):
    def test_concurrent_add_vs_remove_add_wins(self):
        a, b = Replica("a"), Replica("b")
        add = a.add("x")
        remove = b.remove("x")  # b never saw the add: tags == []
        self.assertEqual(remove["tags"], [])
        deliver([add, remove], a, b)
        self.assertEqual(a.elements(), ["x"])
        self.assertEqual(b.elements(), ["x"])
        self.assertEqual(a.state(), b.state())

    def test_remove_after_observe_removes(self):
        a, b = Replica("a"), Replica("b")
        add = a.add("x")
        b.apply_op(add)
        remove = b.remove("x")
        self.assertEqual(remove["tags"], [["a", 1]])
        a.apply_op(remove)
        self.assertEqual(a.elements(), [])
        self.assertEqual(b.elements(), [])
        self.assertEqual(a.state(), b.state())
        # Tombstone retained so a stale state cannot resurrect the element.
        self.assertEqual(
            a.state()["orset"]["x"],
            {"adds": [["a", 1]], "removes": [["a", 1]]},
        )

    def test_remove_arriving_before_add(self):
        a, b, c = Replica("a"), Replica("b"), Replica("c")
        add = a.add("x")
        b.apply_op(add)
        remove = b.remove("x")
        deliver([remove, add], c)  # remove first
        self.assertEqual(c.elements(), [])
        deliver([add, remove], a)
        self.assertEqual(a.state(), c.state())

    def test_readd_after_remove(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.add("x")]
        b.apply_op(ops[0])
        ops.append(b.remove("x"))
        a.apply_op(ops[1])
        ops.append(a.add("x"))  # new tag, not covered by the old remove
        deliver(ops, a, b)
        self.assertEqual(a.elements(), ["x"])
        self.assertEqual(a.state(), b.state())

    def test_remove_unseen_is_logged_without_entry(self):
        r = Replica("a")
        op = r.remove("ghost")
        self.assertEqual(op["tags"], [])
        self.assertEqual(r.log, [op])
        self.assertEqual(r.clock, {"a": 1})
        self.assertEqual(r.state()["orset"], {})
        self.assertEqual(r.elements(), [])

    def test_elements_sorted(self):
        r = Replica("a")
        for elem in ("banana", "apple", "cherry"):
            r.add(elem)
        self.assertEqual(r.elements(), ["apple", "banana", "cherry"])


class TestPNCounter(unittest.TestCase):
    def test_concurrent_inc_dec(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.increment(5), b.increment(3), a.decrement(2), b.decrement(1)]
        deliver(ops, a, b)
        self.assertEqual(a.counter_value(), 5)
        self.assertEqual(b.counter_value(), 5)
        self.assertEqual(
            a.state()["counter"], {"p": {"a": 5, "b": 3}, "n": {"a": 2, "b": 1}}
        )
        self.assertEqual(a.state(), b.state())

    def test_totals_are_cumulative_per_origin(self):
        a = Replica("a")
        ops = [a.increment(2), a.increment(3), a.decrement(4), a.decrement(1)]
        self.assertEqual([op["total"] for op in ops], [2, 5, 4, 5])
        # Applying only the latest op of each side already gives the total;
        # earlier ops arriving afterwards change nothing (max, not sum).
        b = Replica("b")
        deliver([ops[1], ops[3], ops[0], ops[2]], b)
        self.assertEqual(b.counter_value(), 0)
        self.assertEqual(b.state()["counter"], a.state()["counter"])

    def test_merge_does_not_double_count(self):
        a, b = Replica("a"), Replica("b")
        a.increment(4)
        b.merge_state(a.state())
        b.merge_state(a.state())
        a.merge_state(b.state())
        self.assertEqual(a.counter_value(), 4)
        self.assertEqual(b.counter_value(), 4)


class TestApplyOp(unittest.TestCase):
    def test_duplicate_returns_false_and_changes_nothing(self):
        a, b = Replica("a"), Replica("b")
        op = a.set("k", "v")
        self.assertTrue(b.apply_op(op))
        before_state, before_log = b.state(), list(b.log)
        self.assertFalse(b.apply_op(op))
        self.assertFalse(b.apply_op(copy.deepcopy(op)))
        self.assertFalse(a.apply_op(op))  # echo of own op
        self.assertEqual(b.state(), before_state)
        self.assertEqual(b.log, before_log)

    def test_remote_ops_join_log_for_relay(self):
        a, b, c = Replica("a"), Replica("b"), Replica("c")
        op = a.add("x")
        b.apply_op(op)
        relayed = b.ops_since({})
        self.assertEqual(relayed, [op])
        self.assertTrue(c.apply_op(relayed[0]))
        self.assertEqual(c.elements(), ["x"])

    def test_malformed_ops_raise_and_leave_replica_untouched(self):
        r = Replica("a")
        good = Replica("b").set("k", "v")
        bad_ops = [
            None,
            "op",
            {},
            {**good, "id": ["b"]},
            {**good, "id": ["b", 0]},
            {**good, "id": ["", 1]},
            {**good, "type": "lww.delete"},
            {**good, "ts": [1]},
            {**good, "ts": [-1, "b"]},
            {k: v for k, v in good.items() if k != "value"},
            {**good, "value": (1, 2)},
            {"id": ["b", 1], "type": "orset.add", "ts": [1, "b"], "elem": "x"},
            {"id": ["b", 1], "type": "orset.remove", "ts": [1, "b"],
             "elem": "x", "tags": [["b"]]},
            {"id": ["b", 1], "type": "counter.inc", "ts": [1, "b"],
             "amount": 0, "total": 0},
            {"id": ["b", 1], "type": "counter.inc", "ts": [1, "b"],
             "amount": 5, "total": 3},
        ]
        for bad in bad_ops:
            with self.assertRaises(ValueError, msg=f"op={bad!r}"):
                r.apply_op(bad)
        self.assertEqual(r.state(), empty_state())
        self.assertEqual(r.log, [])
        self.assertEqual(r.seen, set())


class TestOpsSince(unittest.TestCase):
    def setUp(self):
        self.a, self.b = Replica("a"), Replica("b")
        self.ops = [self.a.set("k", 1), self.b.add("x"), self.a.increment()]
        deliver(self.ops, self.a, self.b)

    def test_filtering(self):
        self.assertEqual(self.a.ops_since({}), self.a.log)
        # Log order is [a:1, a:2, b:1] (local ops first, then relayed b:1).
        self.assertEqual(
            [op["id"] for op in self.a.ops_since({"a": 1})],
            [["a", 2], ["b", 1]],
        )
        self.assertEqual(self.a.ops_since({"a": 2, "b": 1}), [])
        self.assertEqual(self.a.ops_since({"a": 99, "b": 99}), [])

    def test_behind_base_vector_returns_none(self):
        self.a.base_vector = {"a": 2}  # simulate compaction watermark
        self.assertIsNone(self.a.ops_since({}))
        self.assertIsNone(self.a.ops_since({"a": 1, "b": 1}))
        self.assertEqual(self.a.ops_since({"a": 2}), [self.ops[1]])
        self.assertEqual(self.a.ops_since({"a": 2, "b": 1}), [])


class TestMergeState(unittest.TestCase):
    def test_merge_converges_both_ways(self):
        a, b = Replica("a"), Replica("b")
        a.set("title", "a")
        a.add("x")
        b.increment(3)
        b.add("y")
        state_a, state_b = a.state(), b.state()
        a.merge_state(state_b)
        b.merge_state(state_a)
        self.assertEqual(a.state(), b.state())
        self.assertEqual(a.elements(), ["x", "y"])
        self.assertEqual(a.counter_value(), 3)
        self.assertEqual(a.clock, {"a": 2, "b": 2})

    def test_merge_idempotent_and_self_merge(self):
        a = Replica("a")
        a.set("k", "v")
        a.add("x")
        before = a.state()
        a.merge_state(a.state())
        a.merge_state(before)
        self.assertEqual(a.state(), before)

    def test_merge_marks_covered_ops_seen(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.set("k", 1), a.add("x"), a.increment()]
        b.merge_state(a.state())
        for op in ops:  # re-delivery after snapshot merge is a duplicate
            self.assertFalse(b.apply_op(op))
        self.assertEqual(b.state(), a.state())
        self.assertEqual(b.log, [])  # merge does not fabricate log entries

    def test_merge_raises_base_when_log_incomplete(self):
        a, b = Replica("a"), Replica("b")
        a.set("k", 1)
        a.add("x")
        b.merge_state(a.state())
        # b's log cannot serve a's ops, so a lagging peer needs a snapshot.
        self.assertEqual(b.base_vector, {"a": 2})
        self.assertIsNone(b.ops_since({}))
        self.assertIsNone(b.ops_since({"a": 1}))
        self.assertEqual(b.ops_since({"a": 2}), [])
        # New local ops are still delta-servable to caught-up peers.
        op = b.increment()
        self.assertEqual(b.ops_since({"a": 2}), [op])
        self.assertIsNone(b.ops_since({}))

    def test_merge_of_already_known_state_keeps_base(self):
        a, b = Replica("a"), Replica("b")
        ops = [a.set("k", 1), a.add("x")]
        deliver(ops, b)  # b holds every op in its log
        b.merge_state(a.state())
        self.assertEqual(b.base_vector, {})
        self.assertEqual(b.ops_since({}), ops)  # delta sync still works

    def test_merge_advances_lamport_past_merged_lww(self):
        a, b = Replica("a"), Replica("b")
        for i in range(5):
            a.set("k", i)  # winning lamport 5
        b.merge_state(a.state())
        op = b.set("k", "b wins now")
        self.assertGreater(op["ts"][0], 5)
        a.apply_op(op)
        self.assertEqual(a.get("k"), "b wins now")

    def test_merge_own_id_continues_seq(self):
        a = Replica("a")
        a.set("k", 1)
        a.set("k", 2)
        restored = Replica("a")  # same id, e.g. restored from snapshot
        restored.merge_state(a.state())
        op = restored.set("k", 3)
        self.assertEqual(op["id"], ["a", 3])  # no op-id reuse

    def test_merge_rejects_malformed_state(self):
        r = Replica("a")
        for bad in (None, [], {"lww": []}, {"bogus": {}},
                    {"clock": {"a": -1}},
                    {"lww": {"k": ["v", 1]}},
                    {"orset": {"x": {"adds": [["a", 0]]}}},
                    {"counter": {"p": {"a": -1}}}):
            with self.assertRaises(ValueError, msg=f"state={bad!r}"):
                r.merge_state(bad)
        self.assertEqual(r.state(), empty_state())

    def test_normalize_state_canonicalises(self):
        messy = {
            "lww": {},
            "orset": {
                "x": {"adds": [["b", 1], ["a", 2], ["b", 1]], "removes": []},
                "ghost": {"adds": [], "removes": []},
            },
            "counter": {"p": {"a": 0, "b": 2}, "n": {}},
            "clock": {"a": 0, "b": 1},
        }
        self.assertEqual(
            normalize_state(messy),
            {
                "lww": {},
                "orset": {"x": {"adds": [["a", 2], ["b", 1]], "removes": []}},
                "counter": {"p": {"b": 2}, "n": {}},
                "clock": {"b": 1},
            },
        )

    def test_join_states_pure_and_commutative(self):
        a, b = Replica("a"), Replica("b")
        a.set("k", "a")
        a.add("x")
        b.set("k", "b")
        b.increment(2)
        state_a, state_b = a.state(), b.state()
        frozen_a, frozen_b = copy.deepcopy(state_a), copy.deepcopy(state_b)
        joined_ab = join_states(state_a, state_b)
        joined_ba = join_states(state_b, state_a)
        self.assertEqual(joined_ab, joined_ba)
        self.assertEqual(join_states(joined_ab, joined_ab), joined_ab)
        self.assertEqual(state_a, frozen_a)  # inputs untouched
        self.assertEqual(state_b, frozen_b)
        c = Replica("c")
        c.merge_state(joined_ab)
        self.assertEqual(c.state(), joined_ab)


if __name__ == "__main__":
    unittest.main()
