"""Replica: one node's copy of an EchoSync document.

A replica creates local ops (``set``/``add``/``remove``/``increment``/
``decrement``), applies remote ops in any order with duplicates
(``apply_op``), and can join a whole peer state (``merge_state``).  All
three paths implement the same join rules from ``crdt.py``, so any two
replicas that have seen the same ops -- or merged each other's states --
hold equal ``state()`` dicts.

Design decisions worth knowing (the contract leaves these open):

* **Clock entries are positive-only.**  ``clock`` has no entry for a
  replica that has produced no ops (not even ourselves).  Otherwise two
  replicas that applied the same ops could still differ by a ``{"me": 0}``
  entry and never compare converged.
* **Sequence numbers come from the clock.**  The next local seq is
  ``clock.get(self.id, 0) + 1``.  If a merged snapshot or an echoed op
  shows our own id at a higher seq (restarted node, restored backup), we
  continue after it instead of reissuing an op id.
* **Applied remote ops join the log.**  ``log`` holds every op we have
  applied, local or remote, so ``ops_since`` can relay ops to a third
  peer (gossip).  Duplicates are not re-logged.
* **``merge_state`` marks ops seen and may raise ``base_vector``.**  A
  merged state's clock claims "effects of ops up to here are included";
  we take that claim at face value (the clock merge already does) and
  mark every ``(replica, seq)`` with ``seq <= clock[replica]`` as seen,
  so later re-delivery of those ops is a cheap duplicate instead of a
  re-application.  The risk is a dishonest/inconsistent state whose clock
  over-claims: the real op would then be ignored as a duplicate.  There
  is no auth in this protocol (honest limit), and a state whose clock
  lies already corrupts the vector summary, so trusting it consistently
  is the coherent choice.  Marking is O(total ops claimed by the clock).
  Additionally, for any origin where the merged clock covers seqs that
  were *not* in our log, ``base_vector`` is raised to the merged clock:
  our log cannot serve those ops to a lagging peer, so ``ops_since``
  must answer ``None`` (send a snapshot) rather than a silently
  incomplete delta.  If we already held every covered op, ``base_vector``
  is untouched and delta sync keeps working.
* **Lamport on merge** advances to the highest lamport present in the
  merged LWW entries, so the next local ``set`` beats everything merged.
  (OR-set/counter ops carry lamports too, but their semantics never
  compare them, and the state does not retain them.)
* **Out-of-order gaps are tolerated.**  ``clock[origin]`` is the max seq
  seen, not a contiguous prefix.  ``ops_since`` may therefore re-send ops
  a peer already has (dedup absorbs them) and a peer vector may claim a
  seq whose predecessors it has not seen; convergence still holds once
  every op is eventually delivered or a snapshot is merged.
* **Remove of an unseen element** still creates and logs an op with
  ``tags=[]`` (it advances seq/clock like any op) but creates no OR-set
  entry, keeping the canonical state free of empty entries.
* **Copies at the boundary.**  Ops returned, ops stored in the log, values
  read via ``get`` and the ``state()`` dict are deep copies, so caller
  mutation cannot corrupt replica internals.  ``log`` itself is the live
  list the contract specifies; treat it as read-only.
"""

from __future__ import annotations

import copy

from .clock import LamportClock, merge_vectors, vector_behind
from .crdt import (
    join_states,
    lww_winner,
    normalize_state,
    validate_json_value,
)

_OP_TYPES = frozenset(
    {"lww.set", "orset.add", "orset.remove", "counter.inc", "counter.dec"}
)


def _check_amount(amount) -> int:
    if not isinstance(amount, int) or isinstance(amount, bool) or amount < 1:
        raise ValueError("counter amount must be a positive int")
    return amount


def _check_str(value, what: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{what} must be a string")
    return value


class Replica:
    """One replica of an EchoSync document.  See module docstring."""

    def __init__(self, replica_id: str) -> None:
        if not isinstance(replica_id, str) or not replica_id:
            raise ValueError("replica_id must be a non-empty string")
        self.id = replica_id
        self.clock: dict = {}
        self.log: list = []
        self.base_vector: dict = {}
        self.seen: set = set()
        self._lamport = LamportClock()
        # Internal CRDT state; state() renders it canonically.
        self._lww: dict = {}       # key -> [value, lamport, replica]
        self._orset: dict = {}     # elem -> {"adds": set, "removes": set}
        self._counter_p: dict = {}  # replica -> cumulative increments
        self._counter_n: dict = {}  # replica -> cumulative decrements

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def lamport(self) -> int:
        """Current Lamport clock value (next local op gets lamport + 1)."""
        return self._lamport.value

    def vector(self) -> dict:
        """Copy of the vector clock: replica -> highest seq seen."""
        return dict(self.clock)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"Replica({self.id!r}, clock={self.clock!r})"

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------

    def get(self, key, default=None):
        """LWW value for ``key`` (deep copy), or ``default`` if unset."""
        entry = self._lww.get(key)
        if entry is None:
            return default
        return copy.deepcopy(entry[0])

    def elements(self) -> list:
        """Sorted list of elements currently present in the OR-set."""
        return sorted(
            elem
            for elem, entry in self._orset.items()
            if entry["adds"] - entry["removes"]
        )

    def counter_value(self) -> int:
        """PN-counter value: total increments minus total decrements."""
        return sum(self._counter_p.values()) - sum(self._counter_n.values())

    def state(self) -> dict:
        """Canonical JSON-serialisable document state (deep copy).

        OR-set tags are sorted, dict keys are sorted, zero clock/counter
        entries and empty OR-set entries are omitted, so two converged
        replicas produce exactly equal dicts.
        """
        return {
            "lww": {
                key: [copy.deepcopy(entry[0]), entry[1], entry[2]]
                for key, entry in sorted(self._lww.items())
            },
            "orset": {
                elem: {
                    "adds": [[r, s] for r, s in sorted(entry["adds"])],
                    "removes": [[r, s] for r, s in sorted(entry["removes"])],
                }
                for elem, entry in sorted(self._orset.items())
                if entry["adds"] or entry["removes"]
            },
            "counter": {
                "p": {r: self._counter_p[r] for r in sorted(self._counter_p)
                      if self._counter_p[r] > 0},
                "n": {r: self._counter_n[r] for r in sorted(self._counter_n)
                      if self._counter_n[r] > 0},
            },
            "clock": {r: self.clock[r] for r in sorted(self.clock)
                      if self.clock[r] > 0},
        }

    # ------------------------------------------------------------------
    # Local ops
    # ------------------------------------------------------------------

    def _new_op(self, op_type: str) -> dict:
        """Allocate seq + lamport for a local op and record it as seen.

        The caller fills in the payload, applies the effect locally and
        appends the op to the log via ``_commit_local``.
        """
        seq = self.clock.get(self.id, 0) + 1
        self.clock[self.id] = seq
        self.seen.add((self.id, seq))
        return {
            "id": [self.id, seq],
            "type": op_type,
            "ts": [self._lamport.tick(), self.id],
        }

    def _commit_local(self, op: dict) -> dict:
        self.log.append(copy.deepcopy(op))
        return copy.deepcopy(op)

    def set(self, key, value) -> dict:
        """LWW-set ``key`` to a JSON ``value``; returns the op dict."""
        _check_str(key, "key")
        validate_json_value(value)
        op = self._new_op("lww.set")
        op["key"] = key
        op["value"] = copy.deepcopy(value)
        self._apply_lww(key, value, op["ts"][0], self.id)
        return self._commit_local(op)

    def add(self, elem) -> dict:
        """Add ``elem`` to the OR-set; returns the op dict.

        The add tag is this op's own ``[replica, seq]``, unique per add,
        which is what makes concurrent add-vs-remove resolve add-wins.
        """
        _check_str(elem, "elem")
        op = self._new_op("orset.add")
        op["elem"] = elem
        op["tag"] = [self.id, op["id"][1]]
        self._orset_entry(elem)["adds"].add((self.id, op["id"][1]))
        return self._commit_local(op)

    def remove(self, elem) -> dict:
        """Remove ``elem``; returns the op dict.

        The op lists every add tag observed so far for ``elem``; adds we
        have not seen (concurrent adds) are not listed and survive.
        Removing an unseen element yields ``tags=[]`` and is still logged.
        """
        _check_str(elem, "elem")
        entry = self._orset.get(elem)
        observed = sorted(entry["adds"]) if entry else []
        op = self._new_op("orset.remove")
        op["elem"] = elem
        op["tags"] = [[r, s] for r, s in observed]
        if observed:
            self._orset_entry(elem)["removes"].update(observed)
        return self._commit_local(op)

    def increment(self, amount: int = 1) -> dict:
        """Increment the PN-counter by ``amount``; returns the op dict."""
        return self._counter_op("counter.inc", _check_amount(amount))

    def decrement(self, amount: int = 1) -> dict:
        """Decrement the PN-counter by ``amount``; returns the op dict."""
        return self._counter_op("counter.dec", _check_amount(amount))

    def _counter_op(self, op_type: str, amount: int) -> dict:
        side = self._counter_p if op_type == "counter.inc" else self._counter_n
        total = side.get(self.id, 0) + amount
        op = self._new_op(op_type)
        op["amount"] = amount
        # Cumulative total for this origin: applying the op is a per-origin
        # max, so duplicates/reordering can never double-count.
        op["total"] = total
        side[self.id] = total
        return self._commit_local(op)

    # ------------------------------------------------------------------
    # Internal effect application (shared by local ops and apply_op)
    # ------------------------------------------------------------------

    def _orset_entry(self, elem: str) -> dict:
        return self._orset.setdefault(elem, {"adds": set(), "removes": set()})

    def _apply_lww(self, key, value, lamport, replica) -> None:
        candidate = [copy.deepcopy(value), lamport, replica]
        existing = self._lww.get(key)
        self._lww[key] = (
            candidate if existing is None else lww_winner(existing, candidate)
        )

    # ------------------------------------------------------------------
    # Remote ops
    # ------------------------------------------------------------------

    def apply_op(self, op) -> bool:
        """Apply a remote (or echoed) op.  Returns False iff duplicate.

        Idempotent and order-independent: every effect is a join (LWW max,
        OR-set union, counter per-origin max), so shuffled and duplicated
        delivery converges.  Advances ``clock[origin]`` to at least the op
        seq and the Lamport clock to at least the op timestamp.  Malformed
        ops raise ``ValueError`` and leave the replica untouched.
        """
        origin, seq = self._validate_op_header(op)
        if (origin, seq) in self.seen:
            return False
        # Validate the whole payload before mutating anything.
        effect = self._validate_op_payload(op)

        effect()
        self.seen.add((origin, seq))
        if seq > self.clock.get(origin, 0):
            self.clock[origin] = seq
        self._lamport.observe(op["ts"][0])
        self.log.append(copy.deepcopy(op))
        return True

    @staticmethod
    def _validate_op_header(op):
        if not isinstance(op, dict):
            raise ValueError("op must be a dict")
        op_id = op.get("id")
        if not isinstance(op_id, (list, tuple)) or len(op_id) != 2:
            raise ValueError("op['id'] must be a [replica, seq] pair")
        origin, seq = op_id
        if not isinstance(origin, str) or not origin:
            raise ValueError("op['id'][0] must be a non-empty replica id")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise ValueError("op['id'][1] must be a positive int seq")
        if op.get("type") not in _OP_TYPES:
            raise ValueError(f"unknown op type: {op.get('type')!r}")
        ts = op.get("ts")
        if not isinstance(ts, (list, tuple)) or len(ts) != 2:
            raise ValueError("op['ts'] must be a [lamport, replica] pair")
        lamport, ts_replica = ts
        if not isinstance(lamport, int) or isinstance(lamport, bool) \
                or lamport < 0:
            raise ValueError("op['ts'][0] must be a non-negative int lamport")
        if not isinstance(ts_replica, str) or not ts_replica:
            raise ValueError("op['ts'][1] must be a non-empty replica id")
        return origin, seq

    def _validate_op_payload(self, op):
        """Check type-specific fields; return a closure applying the effect."""
        op_type = op["type"]
        origin = op["id"][0]
        lamport, ts_replica = op["ts"]

        if op_type == "lww.set":
            key = _check_str(op.get("key"), "op['key']")
            if "value" not in op:
                raise ValueError("lww.set op requires a 'value' field")
            validate_json_value(op["value"])
            value = op["value"]
            return lambda: self._apply_lww(key, value, lamport, ts_replica)

        if op_type == "orset.add":
            elem = _check_str(op.get("elem"), "op['elem']")
            tag = self._validate_tag(op.get("tag"), "op['tag']")
            return lambda: self._orset_entry(elem)["adds"].add(tag)

        if op_type == "orset.remove":
            elem = _check_str(op.get("elem"), "op['elem']")
            raw_tags = op.get("tags")
            if not isinstance(raw_tags, list):
                raise ValueError("orset.remove op requires a 'tags' list")
            tags = [self._validate_tag(t, "op['tags'] entry") for t in raw_tags]

            def apply_remove():
                if tags:
                    self._orset_entry(elem)["removes"].update(tags)

            return apply_remove

        # counter.inc / counter.dec
        amount = _check_amount(op.get("amount"))
        total = op.get("total")
        if not isinstance(total, int) or isinstance(total, bool) \
                or total < amount:
            raise ValueError(
                "counter op 'total' must be an int >= amount "
                "(cumulative total for the origin)"
            )
        side = self._counter_p if op_type == "counter.inc" else self._counter_n

        def apply_counter():
            if total > side.get(origin, 0):
                side[origin] = total

        return apply_counter

    @staticmethod
    def _validate_tag(tag, what: str):
        if not isinstance(tag, (list, tuple)) or len(tag) != 2:
            raise ValueError(f"{what} must be a [replica, seq] pair")
        replica, seq = tag
        if not isinstance(replica, str) or not replica:
            raise ValueError(f"{what}[0] must be a non-empty replica id")
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise ValueError(f"{what}[1] must be a positive int seq")
        return (replica, seq)

    # ------------------------------------------------------------------
    # State merge (snapshot ingestion)
    # ------------------------------------------------------------------

    def merge_state(self, state) -> None:
        """Join a peer ``state()`` dict into this replica.

        Commutative, associative and idempotent in terms of ``state()``.
        Also merges the clock, marks covered ops seen, advances the
        Lamport clock past merged LWW timestamps, and raises
        ``base_vector`` where the merged clock covers ops our log does not
        hold (see module docstring).  Does not append to the log.
        """
        incoming = normalize_state(state)
        incoming_clock = incoming["clock"]

        # Decide base_vector/seen handling from pre-merge knowledge: for
        # each origin, were all seqs the incoming clock claims already in
        # our log (i.e. seen via ops, modulo prior compaction which the
        # existing base_vector already covers)?
        seen_counts: dict = {}
        for replica, seq in self.seen:
            if seq <= incoming_clock.get(replica, 0):
                seen_counts[replica] = seen_counts.get(replica, 0) + 1
        raise_base = {
            replica: seq
            for replica, seq in incoming_clock.items()
            if seen_counts.get(replica, 0) < seq
        }

        joined = join_states(self.state(), incoming)
        self._load_state(joined)

        if raise_base:
            self.base_vector = merge_vectors(self.base_vector, raise_base)
        for replica, seq in incoming_clock.items():
            for covered in range(1, seq + 1):
                self.seen.add((replica, covered))
        for _value, lamport, _replica in joined["lww"].values():
            self._lamport.observe(lamport)

    def _load_state(self, state: dict) -> None:
        """Replace internal CRDT state with a canonical state dict."""
        self._lww = {
            key: [copy.deepcopy(entry[0]), entry[1], entry[2]]
            for key, entry in state["lww"].items()
        }
        self._orset = {
            elem: {
                "adds": {(r, s) for r, s in entry["adds"]},
                "removes": {(r, s) for r, s in entry["removes"]},
            }
            for elem, entry in state["orset"].items()
        }
        self._counter_p = dict(state["counter"]["p"])
        self._counter_n = dict(state["counter"]["n"])
        self.clock = dict(state["clock"])

    # ------------------------------------------------------------------
    # Delta sync support
    # ------------------------------------------------------------------

    def ops_since(self, vector):
        """Ops in the log with ``seq > vector.get(origin, 0)``, log order.

        Returns ``None`` if ``vector`` is behind ``base_vector`` for any
        replica: ops the peer needs may have been compacted away (or
        arrived via a snapshot merge), so the peer needs a snapshot.
        Returned ops are deep copies.
        """
        if vector_behind(vector, self.base_vector):
            return None
        return [
            copy.deepcopy(op)
            for op in self.log
            if op["id"][1] > vector.get(op["id"][0], 0)
        ]
