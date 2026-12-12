"""CRDT state and join operations for EchoSync.

The document state is a plain JSON-serialisable dict (see CONTRACT.md)::

    {"lww":     {key: [value, lamport, replica]},
     "orset":   {elem: {"adds": [[replica, seq], ...],
                        "removes": [[replica, seq], ...]}},
     "counter": {"p": {replica: int}, "n": {replica: int}},
     "clock":   {replica: int}}

Three CRDTs share that one state dict:

* **LWW map** -- per key, the entry with max ``(lamport, replica)`` wins.
* **OR-set (add-wins)** -- an element is present iff it has an add tag that
  no remove has observed.  A remove only kills the add tags it lists, so a
  concurrent add (whose tag the remover never saw) survives.
* **PN-counter** -- value is ``sum(p) - sum(n)``; each replica owns its
  ``p``/``n`` slot and merges take the per-replica maximum, so re-delivery
  or re-merge never double-counts.

``join_states`` is the join of the underlying join-semilattice: it is
commutative, associative and idempotent, which is exactly why replicas
converge regardless of delivery order or duplication.  ``Replica`` applies
individual ops with the same rules (see ``replica.py``); the property tests
cross-check that op delivery and state joins reach identical states.

Canonical form: ``normalize_state`` drops zero clock/counter entries and
empty OR-set entries (no adds and no removes), sorts OR-set tags and sorts
dict keys.  ``Replica.state()`` always emits canonical form, so converged
replicas compare equal with plain ``==``.
"""

from __future__ import annotations

import copy
import json
import math

from .clock import merge_vectors

__all__ = [
    "empty_state",
    "normalize_state",
    "join_states",
    "lww_winner",
    "orset_present",
    "counter_value_of",
    "validate_json_value",
    "canonical_json",
]


# --------------------------------------------------------------------------
# JSON values
# --------------------------------------------------------------------------

def validate_json_value(value) -> None:
    """Raise ``ValueError`` unless ``value`` round-trips through JSON exactly.

    Allowed: ``None``, ``bool``, finite ``int``/``float``, ``str``, ``list``
    and ``dict`` with string keys, nested.  Tuples, sets, NaN/infinity and
    non-string dict keys are rejected: they would change shape (or, for
    NaN, never compare equal) after a wire round-trip and silently break
    the "converged iff ``state()`` equal" invariant.
    """
    if value is None or isinstance(value, (bool, str)):
        return
    if isinstance(value, int):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("LWW values must be finite JSON numbers")
        return
    if isinstance(value, list):
        for item in value:
            validate_json_value(item)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("LWW value dict keys must be strings")
            validate_json_value(item)
        return
    raise ValueError(
        f"LWW value of type {type(value).__name__} is not a JSON value"
    )


def canonical_json(value) -> str:
    """Deterministic JSON encoding, used only as an LWW tie-break."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


# --------------------------------------------------------------------------
# Small validation helpers
# --------------------------------------------------------------------------

def _check_replica_id(replica, what: str = "replica id") -> str:
    if not isinstance(replica, str) or not replica:
        raise ValueError(f"{what} must be a non-empty string")
    return replica


def _check_non_negative_int(value, what: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{what} must be a non-negative int")
    return value


def _check_tag(tag, what: str = "tag") -> list:
    """Validate an OR-set tag ``[replica, seq]``; return it as a list."""
    if not isinstance(tag, (list, tuple)) or len(tag) != 2:
        raise ValueError(f"{what} must be a [replica, seq] pair")
    replica, seq = tag
    _check_replica_id(replica, f"{what} replica")
    if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
        raise ValueError(f"{what} seq must be a positive int")
    return [replica, seq]


def _sorted_tags(tags) -> list:
    """Canonical tag list: de-duplicated and sorted by (replica, seq)."""
    unique = {(tag[0], tag[1]) for tag in tags}
    return [[replica, seq] for replica, seq in sorted(unique)]


# --------------------------------------------------------------------------
# State construction / canonicalisation
# --------------------------------------------------------------------------

def empty_state() -> dict:
    """The bottom element of the lattice: a fresh, empty document state."""
    return {"lww": {}, "orset": {}, "counter": {"p": {}, "n": {}}, "clock": {}}


def normalize_state(state) -> dict:
    """Validate ``state`` and return a canonical deep copy.

    Missing top-level sections are treated as empty (robustness when
    ingesting snapshots); wrong types raise ``ValueError``.  The input is
    never mutated and never aliased by the result.
    """
    if not isinstance(state, dict):
        raise ValueError("state must be a dict")
    unknown = set(state) - {"lww", "orset", "counter", "clock"}
    if unknown:
        raise ValueError(f"state has unknown sections: {sorted(unknown)}")

    raw_lww = state.get("lww", {})
    raw_orset = state.get("orset", {})
    raw_counter = state.get("counter", {})
    raw_clock = state.get("clock", {})
    for name, section in (
        ("lww", raw_lww),
        ("orset", raw_orset),
        ("counter", raw_counter),
        ("clock", raw_clock),
    ):
        if not isinstance(section, dict):
            raise ValueError(f"state[{name!r}] must be a dict")

    lww = {}
    for key in sorted(raw_lww):
        if not isinstance(key, str):
            raise ValueError("lww keys must be strings")
        entry = raw_lww[key]
        if not isinstance(entry, (list, tuple)) or len(entry) != 3:
            raise ValueError(f"lww[{key!r}] must be [value, lamport, replica]")
        value, lamport, replica = entry
        validate_json_value(value)
        _check_non_negative_int(lamport, f"lww[{key!r}] lamport")
        _check_replica_id(replica, f"lww[{key!r}] replica")
        lww[key] = [copy.deepcopy(value), lamport, replica]

    orset = {}
    for elem in sorted(raw_orset):
        if not isinstance(elem, str):
            raise ValueError("orset elements must be strings")
        entry = raw_orset[elem]
        if not isinstance(entry, dict):
            raise ValueError(f"orset[{elem!r}] must be a dict")
        unknown = set(entry) - {"adds", "removes"}
        if unknown:
            raise ValueError(
                f"orset[{elem!r}] has unknown fields: {sorted(unknown)}"
            )
        adds = entry.get("adds", [])
        removes = entry.get("removes", [])
        if not isinstance(adds, list) or not isinstance(removes, list):
            raise ValueError(f"orset[{elem!r}] adds/removes must be lists")
        adds = _sorted_tags([_check_tag(t, f"orset[{elem!r}] add tag")
                             for t in adds])
        removes = _sorted_tags([_check_tag(t, f"orset[{elem!r}] remove tag")
                                for t in removes])
        # An entry with neither adds nor removes carries no information
        # (e.g. a remove of a never-seen element); dropping it keeps the
        # canonical form unique.  Tombstones (adds covered by removes, or
        # removes whose adds have not arrived yet) are always kept.
        if adds or removes:
            orset[elem] = {"adds": adds, "removes": removes}

    counter = {}
    for side in ("p", "n"):
        raw_side = raw_counter.get(side, {})
        if not isinstance(raw_side, dict):
            raise ValueError(f"counter[{side!r}] must be a dict")
        cleaned = {}
        for replica in sorted(raw_side):
            _check_replica_id(replica, f"counter[{side!r}] replica")
            total = _check_non_negative_int(
                raw_side[replica], f"counter[{side!r}][{replica!r}]"
            )
            if total > 0:
                cleaned[replica] = total
        counter[side] = cleaned
    unknown = set(raw_counter) - {"p", "n"}
    if unknown:
        raise ValueError(f"counter has unknown fields: {sorted(unknown)}")

    # merge_vectors validates and drops zero entries.
    clock = merge_vectors(raw_clock, {})

    return {"lww": lww, "orset": orset, "counter": counter, "clock": clock}


# --------------------------------------------------------------------------
# Join rules
# --------------------------------------------------------------------------

def lww_winner(a, b):
    """Winning LWW entry of two ``[value, lamport, replica]`` entries.

    The contract rule is max ``(lamport, replica)``.  Equal timestamps from
    an honest replica denote the same op (hence the same value); should two
    different values ever share a timestamp, the canonically larger JSON
    encoding wins so the join stays commutative even then.
    """
    key_a = (a[1], a[2])
    key_b = (b[1], b[2])
    if key_a != key_b:
        return a if key_a > key_b else b
    return a if canonical_json(a[0]) >= canonical_json(b[0]) else b


def orset_present(entry) -> bool:
    """True iff some add tag is not covered by the removes (add-wins)."""
    removes = {(tag[0], tag[1]) for tag in entry.get("removes", [])}
    return any((tag[0], tag[1]) not in removes
               for tag in entry.get("adds", []))


def counter_value_of(counter) -> int:
    """PN-counter value: ``sum(p) - sum(n)``."""
    return sum(counter.get("p", {}).values()) - sum(counter.get("n", {}).values())


def join_states(a, b) -> dict:
    """Join two document states into a new canonical state.

    Commutative, associative and idempotent.  Neither input is mutated or
    aliased.  This is the whole merge rule; ``Replica.merge_state`` is a
    thin wrapper that also folds in clock/seen bookkeeping.
    """
    a = normalize_state(a)
    b = normalize_state(b)

    lww = dict(a["lww"])
    for key, entry in b["lww"].items():
        if key in lww:
            winner = lww_winner(lww[key], entry)
            lww[key] = [copy.deepcopy(winner[0]), winner[1], winner[2]]
        else:
            lww[key] = entry  # already a fresh copy from normalize_state
    lww = {key: lww[key] for key in sorted(lww)}

    orset = {}
    for elem in sorted(set(a["orset"]) | set(b["orset"])):
        entry_a = a["orset"].get(elem, {"adds": [], "removes": []})
        entry_b = b["orset"].get(elem, {"adds": [], "removes": []})
        adds = _sorted_tags(entry_a["adds"] + entry_b["adds"])
        removes = _sorted_tags(entry_a["removes"] + entry_b["removes"])
        if adds or removes:
            orset[elem] = {"adds": adds, "removes": removes}

    counter = {}
    for side in ("p", "n"):
        merged = {}
        for replica in sorted(set(a["counter"][side]) | set(b["counter"][side])):
            total = max(a["counter"][side].get(replica, 0),
                        b["counter"][side].get(replica, 0))
            if total > 0:
                merged[replica] = total
        counter[side] = merged

    return {
        "lww": lww,
        "orset": orset,
        "counter": counter,
        "clock": merge_vectors(a["clock"], b["clock"]),
    }
