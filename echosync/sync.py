"""EchoSync sync handshake: hello / delta / snapshot / ack, compaction.

Message dicts (CONTRACT.md)::

    {"type": "hello",    "from": id, "vector": {...}}
    {"type": "delta",    "from": id, "vector": {...}, "ops": [...]}
    {"type": "snapshot", "from": id, "vector": {...}, "state": {...}}
    {"type": "ack",      "from": id, "vector": {...}}

Handshake: a peer sends ``hello`` carrying its version vector; the
receiver replies with exactly the ops the sender is missing (``delta``),
or a full ``snapshot`` if the sender has fallen behind the receiver's
compaction watermark and the missing ops no longer exist in its log.
The sender applies the reply and answers ``ack`` with its new vector,
which the other side can use as a compaction watermark once every peer
has acked past it. The exchange is symmetric -- run it in both
directions (or have both sides hello) for bidirectional sync.

Choice documented per CONTRACT.md: :func:`apply_message` on a ``hello``
returns the ``delta``/``snapshot`` reply (not an ack), so a hello is
answered with data. ``delta`` and ``snapshot`` return an ``ack`` of the
receiver's post-apply vector. An incoming ``ack`` changes no state and
returns an ack of the local vector; callers must not reply to an ack
with another message or the two sides will ack each other forever.

This module codes against the contract Replica API only (``.id``,
``.clock``, ``.log``, ``.base_vector``, ``.seen``, ``state()``,
``merge_state()``, ``apply_op()``, ``ops_since()``, ``vector()``); it
does not import the core CRDT modules.
"""

from __future__ import annotations

import copy
import json

from .wire import decode_message, decode_vector, encode_message, encode_vector

__all__ = [
    "hello",
    "ack",
    "snapshot",
    "delta_for",
    "apply_message",
    "compact",
    # Re-exported so callers can do the whole handshake from one module.
    "encode_message",
    "decode_message",
    "encode_vector",
    "decode_vector",
]

_MESSAGE_TYPES = ("hello", "delta", "snapshot", "ack")


def _validate_vector(vector, what: str = "vector") -> dict:
    """Return a plain-dict copy of a version vector, or raise ValueError."""
    if vector is None:
        return {}
    if not isinstance(vector, dict):
        raise ValueError(f"{what} must be a dict, got {type(vector).__name__}")
    clean = {}
    for replica_id, seq in vector.items():
        if not isinstance(replica_id, str):
            raise ValueError(f"{what} keys must be replica id strings, got {replica_id!r}")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise ValueError(f"{what}[{replica_id!r}] must be a non-negative int, got {seq!r}")
        clean[replica_id] = seq
    return clean


def hello(replica) -> dict:
    """Build a hello message advertising ``replica``'s version vector."""
    return {"type": "hello", "from": replica.id, "vector": replica.vector()}


def ack(replica) -> dict:
    """Build an ack message carrying ``replica``'s current vector."""
    return {"type": "ack", "from": replica.id, "vector": replica.vector()}


def snapshot(replica) -> dict:
    """Build a snapshot message carrying ``replica``'s full CRDT state."""
    return {
        "type": "snapshot",
        "from": replica.id,
        "vector": replica.vector(),
        "state": copy.deepcopy(replica.state()),
    }


def delta_for(replica, peer_vector) -> dict:
    """Build the reply that brings a peer at ``peer_vector`` up to date.

    Returns a ``delta`` with exactly the ops the peer is missing, or a
    ``snapshot`` if the peer is behind ``replica``'s compaction
    watermark (``ops_since`` returned None) and those ops are gone.
    ``peer_vector=None`` means "peer knows nothing".
    """
    peer_vector = _validate_vector(peer_vector, "peer_vector")
    ops = replica.ops_since(peer_vector)
    if ops is None:
        return snapshot(replica)
    return {
        "type": "delta",
        "from": replica.id,
        "vector": replica.vector(),
        "ops": copy.deepcopy(list(ops)),
    }


def apply_message(replica, msg: dict) -> dict:
    """Apply an incoming message to ``replica`` and build the reply.

    * ``hello``    -> ``delta``/``snapshot`` reply for the sender's vector
    * ``delta``    -> applies each op (duplicates are no-ops via the
      replica's own dedup, so re-delivery is idempotent), returns ``ack``
    * ``snapshot`` -> joins the state, returns ``ack``
    * ``ack``      -> no state change, returns ``ack`` (do not reply to it)

    Malformed messages raise :class:`ValueError` before any op is
    applied, so a bad delta never half-applies.
    """
    if not isinstance(msg, dict):
        raise ValueError(f"message must be a dict, got {type(msg).__name__}")
    msg_type = msg.get("type")
    if msg_type not in _MESSAGE_TYPES:
        raise ValueError(f"unknown message type: {msg_type!r}")

    if msg_type == "hello":
        # A hello without a vector is treated as "I know nothing".
        return delta_for(replica, _validate_vector(msg.get("vector"), "hello vector"))

    if msg_type == "ack":
        _validate_vector(msg.get("vector"), "ack vector")
        return ack(replica)

    if msg_type == "delta":
        ops = msg.get("ops")
        if not isinstance(ops, list) or not all(isinstance(op, dict) for op in ops):
            raise ValueError("delta message must carry an 'ops' list of op dicts")
        _validate_vector(msg.get("vector"), "delta vector")
        for op in ops:
            # apply_op dedups by (replica, seq): duplicate delivery of
            # the same delta leaves state and log unchanged.
            replica.apply_op(copy.deepcopy(op))
        return ack(replica)

    # snapshot
    state = msg.get("state")
    if not isinstance(state, dict):
        raise ValueError("snapshot message must carry a 'state' dict")
    snap_vector = _validate_vector(msg.get("vector"), "snapshot vector")
    replica.merge_state(copy.deepcopy(state))
    # The snapshot's ops are not in our log, so we cannot serve them as
    # a delta later: raise the compaction watermark to the snapshot
    # vector (pruning any now-dominated log ops). Peers behind that
    # watermark will correctly be offered a snapshot by delta_for
    # instead of a delta with holes in it. compact() also leaves the
    # just-merged state untouched.
    if snap_vector:
        compact(replica, snap_vector)
    # merge_state joins the state's clock per contract; make the ack
    # vector reflect the snapshot even if a core implementation only
    # joins the CRDT payloads.
    clock = getattr(replica, "clock", None)
    if isinstance(clock, dict):
        for origin, seq in snap_vector.items():
            if seq > clock.get(origin, 0):
                clock[origin] = seq
    return ack(replica)


def _log_bytes(log) -> int:
    """Size of a log as compact JSON, op by op (the compaction metric)."""
    total = 0
    for op in log:
        total += len(
            json.dumps(op, separators=(",", ":"), sort_keys=True, default=str)
            .encode("utf-8")
        )
    return total


def _op_origin_seq(op):
    """(origin, seq) of a contract op dict, or None if it has no valid id."""
    if not isinstance(op, dict):
        return None
    op_id = op.get("id")
    if (
        isinstance(op_id, (list, tuple))
        and len(op_id) == 2
        and isinstance(op_id[0], str)
        and isinstance(op_id[1], int)
        and not isinstance(op_id[1], bool)
    ):
        return op_id[0], op_id[1]
    return None


def compact(replica, watermark) -> dict:
    """Prune log ops dominated by ``watermark``; return size stats.

    An op ``[origin, seq]`` is dominated when
    ``seq <= watermark.get(origin, 0)``. Pruned ops are removed from
    ``replica.log`` in place and ``replica.base_vector`` becomes the
    elementwise max of its old value and ``watermark`` (it never
    regresses). CRDT state is not touched, so ``state()`` is identical
    before and after.

    ``replica.seen`` is deliberately *not* pruned: it is what makes
    re-delivery of a pruned op a no-op instead of re-appending it to
    the log. The log is the bulky part (full op payloads); ``seen``
    holds only (replica, seq) pairs.

    Only compact up to a watermark every peer has acked (or accept
    that lagging peers will need a snapshot): afterwards ``delta_for``
    a peer behind the watermark returns a snapshot, by design.

    Returns ``{"ops_pruned": int, "log_bytes_before": int,
    "log_bytes_after": int}`` where log bytes are the summed compact-
    JSON size of the ops in the log.
    """
    watermark = _validate_vector(watermark, "watermark")
    log = replica.log
    bytes_before = _log_bytes(log)
    kept = []
    pruned = 0
    for op in log:
        origin_seq = _op_origin_seq(op)
        if origin_seq is not None and origin_seq[1] <= watermark.get(origin_seq[0], 0):
            pruned += 1
        else:
            # Ops without a recognisable id are kept: never prune what
            # we cannot prove is dominated.
            kept.append(op)
    log[:] = kept

    base = getattr(replica, "base_vector", None)
    if not isinstance(base, dict):
        base = {}
        replica.base_vector = base
    for origin, seq in watermark.items():
        if seq > base.get(origin, 0):
            base[origin] = seq

    return {
        "ops_pruned": pruned,
        "log_bytes_before": bytes_before,
        "log_bytes_after": _log_bytes(kept),
    }
