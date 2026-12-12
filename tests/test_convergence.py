"""Randomised convergence property tests for EchoSync (Slice A).

Seeded and deterministic.  The properties under test are the protocol's
whole point:

* replicas that applied the same op set -- in any order, with duplicates
  -- hold equal ``state()`` dicts;
* ``join_states`` / ``merge_state`` are commutative, associative and
  idempotent on random states;
* op delivery, state merge and ``ops_since`` delta exchange all reach the
  same converged state.
"""

import itertools
import random
import unittest

from echosync import Replica, join_states

KEYS = ["title", "owner", "status", "priority"]
VALUES = ["alpha", "beta", 0, 1, 42, True, None, ["x", 1], {"n": [1, 2]}]
ELEMS = ["red", "green", "blue", "gold", "pink"]


def random_ops(rng, replicas, count):
    """Drive ``count`` random local ops across ``replicas``; return the ops.

    Ops are created concurrently: no replica sees another's ops while
    generating, which maximises LWW ties, add/remove races and counter
    contention.
    """
    ops = []
    for _ in range(count):
        replica = rng.choice(replicas)
        kind = rng.randrange(5)
        if kind == 0:
            ops.append(replica.set(rng.choice(KEYS), rng.choice(VALUES)))
        elif kind == 1:
            ops.append(replica.add(rng.choice(ELEMS)))
        elif kind == 2:
            ops.append(replica.remove(rng.choice(ELEMS)))
        elif kind == 3:
            ops.append(replica.increment(rng.randint(1, 5)))
        else:
            ops.append(replica.decrement(rng.randint(1, 5)))
    return ops


def shuffled_with_duplicates(rng, ops):
    delivery = []
    for op in ops:
        delivery.extend([op] * rng.randint(1, 3))
    rng.shuffle(delivery)
    return delivery


class TestRandomisedConvergence(unittest.TestCase):
    def test_shuffled_duplicated_delivery_converges(self):
        for seed in range(25):
            rng = random.Random(seed)
            replicas = [Replica(name) for name in ("a", "b", "c")]
            ops = random_ops(rng, replicas, 60)

            # Reference: a fresh replica applying ops in creation order.
            reference = Replica("ref")
            for op in ops:
                self.assertTrue(reference.apply_op(op))

            for replica in replicas:
                for op in shuffled_with_duplicates(rng, ops):
                    replica.apply_op(op)

            with self.subTest(seed=seed):
                for replica in replicas:
                    self.assertEqual(replica.state(), reference.state())
                    self.assertEqual(replica.elements(), reference.elements())
                    self.assertEqual(
                        replica.counter_value(), reference.counter_value()
                    )
                    self.assertEqual(replica.vector(), reference.vector())
                    for key in KEYS:
                        self.assertEqual(replica.get(key), reference.get(key))

    def test_interleaved_creation_and_delivery_converges(self):
        # Replicas gossip in rounds while still editing, so removes observe
        # some (but not all) concurrent adds and LWW lamports interleave.
        for seed in range(10):
            rng = random.Random(1000 + seed)
            replicas = [Replica(name) for name in ("a", "b", "c")]
            all_ops = []
            for _round in range(6):
                all_ops.extend(random_ops(rng, replicas, 15))
                for replica in replicas:
                    for op in shuffled_with_duplicates(rng, all_ops):
                        replica.apply_op(op)
            with self.subTest(seed=seed):
                states = [replica.state() for replica in replicas]
                self.assertEqual(states[0], states[1])
                self.assertEqual(states[1], states[2])

    def test_delta_exchange_via_ops_since_converges(self):
        for seed in range(10):
            rng = random.Random(2000 + seed)
            replicas = [Replica(name) for name in ("a", "b", "c")]
            random_ops(rng, replicas, 45)  # partitioned: nobody has synced
            # Full pairwise delta exchange using each peer's vector.
            for src, dst in itertools.permutations(replicas, 2):
                delta = src.ops_since(dst.vector())
                self.assertIsNotNone(delta)
                for op in shuffled_with_duplicates(rng, delta):
                    dst.apply_op(op)
            with self.subTest(seed=seed):
                states = [replica.state() for replica in replicas]
                self.assertEqual(states[0], states[1])
                self.assertEqual(states[1], states[2])

    def test_snapshot_merge_then_old_ops_are_duplicates(self):
        for seed in range(10):
            rng = random.Random(3000 + seed)
            replicas = [Replica(name) for name in ("a", "b", "c")]
            ops = random_ops(rng, replicas, 40)
            for replica in replicas:
                for op in shuffled_with_duplicates(rng, ops):
                    replica.apply_op(op)
            fresh = Replica("fresh")
            fresh.merge_state(replicas[0].state())
            with self.subTest(seed=seed):
                self.assertEqual(fresh.state(), replicas[0].state())
                for op in ops:
                    self.assertFalse(fresh.apply_op(op))
                self.assertEqual(fresh.state(), replicas[0].state())


class TestJoinAlgebra(unittest.TestCase):
    def random_states(self, seed):
        rng = random.Random(seed)
        replicas = [Replica(name) for name in ("a", "b", "c")]
        # Partial, asymmetric delivery so the three states genuinely differ
        # and overlap in complicated ways.
        ops = random_ops(rng, replicas, 50)
        for replica in replicas:
            for op in ops:
                if rng.random() < 0.6:
                    replica.apply_op(op)
        return [replica.state() for replica in replicas]

    def test_join_commutative_associative_idempotent(self):
        for seed in range(25):
            a, b, c = self.random_states(4000 + seed)
            with self.subTest(seed=seed):
                self.assertEqual(join_states(a, b), join_states(b, a))
                self.assertEqual(
                    join_states(join_states(a, b), c),
                    join_states(a, join_states(b, c)),
                )
                self.assertEqual(join_states(a, a), a)
                self.assertEqual(join_states(b, b), b)
                # Joining all three in any order gives one canonical state.
                joined = {
                    repr(sorted(join_states(join_states(x, y), z).items()))
                    for x, y, z in itertools.permutations((a, b, c))
                }
                self.assertEqual(len(joined), 1)

    def test_merge_state_order_does_not_matter(self):
        for seed in range(10):
            states = self.random_states(5000 + seed)
            results = []
            for order in itertools.permutations(states):
                replica = Replica("merger")
                for state in order:
                    replica.merge_state(state)
                results.append(replica.state())
            with self.subTest(seed=seed):
                for result in results[1:]:
                    self.assertEqual(result, results[0])
                self.assertEqual(
                    results[0],
                    join_states(join_states(states[0], states[1]), states[2]),
                )


if __name__ == "__main__":
    unittest.main()
