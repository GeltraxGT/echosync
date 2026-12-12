"""Clocks for EchoSync: a Lamport clock and vector-clock helpers.

Two different notions of time are used by the protocol and they must not be
confused:

* The *vector clock* (``Replica.clock`` / ``Replica.vector()``) maps a
  replica id to the highest operation sequence number seen from that
  replica.  It summarises "which ops have I seen?" and drives delta sync
  (``ops_since``).  Only positive entries are ever stored: a replica that
  has produced no ops is simply absent, which is what lets replicas that
  applied the same op set hold byte-identical ``state()`` dicts.
* The *Lamport clock* is a single counter used only to order LWW writes.
  It ticks on every local op and jumps to ``max(local, seen)`` on receive,
  so the next local op always carries a timestamp greater than anything
  the replica has observed.
"""

from __future__ import annotations


class LamportClock:
    """A Lamport logical clock.

    ``tick()`` is called for a local event and returns the new value.
    ``observe(remote)`` folds a received timestamp in without ticking:
    afterwards ``value >= remote``, so the next ``tick()`` is strictly
    greater than ``remote``.
    """

    __slots__ = ("_value",)

    def __init__(self, value: int = 0) -> None:
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise ValueError("lamport value must be a non-negative int")
        self._value = value

    @property
    def value(self) -> int:
        return self._value

    def tick(self) -> int:
        self._value += 1
        return self._value

    def observe(self, remote: int) -> int:
        if not isinstance(remote, int) or isinstance(remote, bool) or remote < 0:
            raise ValueError("lamport timestamp must be a non-negative int")
        if remote > self._value:
            self._value = remote
        return self._value

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"LamportClock({self._value})"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, LamportClock):
            return self._value == other._value
        if isinstance(other, int) and not isinstance(other, bool):
            return self._value == other
        return NotImplemented


def _check_vector(vector: dict, name: str) -> None:
    if not isinstance(vector, dict):
        raise ValueError(f"{name} must be a dict of replica -> int")
    for replica, seq in vector.items():
        if not isinstance(replica, str):
            raise ValueError(f"{name} keys must be replica id strings")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 0:
            raise ValueError(f"{name}[{replica!r}] must be a non-negative int")


def merge_vectors(a: dict, b: dict) -> dict:
    """Element-wise maximum of two vector clocks.

    Zero entries are dropped so the result is canonical: ``{"a": 0}`` and
    ``{}`` merge to ``{}``.  This is the join operation for vector clocks;
    it is commutative, associative and idempotent.
    """
    _check_vector(a, "vector a")
    _check_vector(b, "vector b")
    merged = {}
    for replica in sorted(set(a) | set(b)):
        seq = max(a.get(replica, 0), b.get(replica, 0))
        if seq > 0:
            merged[replica] = seq
    return merged


# Descriptive alias: the vector join.
vector_max = merge_vectors


def vector_dominates(a: dict, b: dict) -> bool:
    """True iff ``a`` is >= ``b`` for every replica (a has seen all b has)."""
    _check_vector(a, "vector a")
    _check_vector(b, "vector b")
    return all(a.get(replica, 0) >= seq for replica, seq in b.items())


def vector_behind(vector: dict, base: dict) -> bool:
    """True iff ``vector`` is behind ``base`` for some replica.

    Used by ``ops_since``: if a peer's vector is behind our compaction
    watermark (``base_vector``), the ops it is missing may no longer be in
    our log and it needs a snapshot instead of a delta.
    """
    _check_vector(vector, "vector")
    _check_vector(base, "base vector")
    return any(vector.get(replica, 0) < seq for replica, seq in base.items())
