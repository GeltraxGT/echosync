"""EchoSync wire framing and version-vector codec.

Frame layout (all multi-byte integers big-endian except varints)::

    +----------+----------+---------------+===========+----------+
    | version  | type     | payload len   | payload   | CRC32    |
    | 1 byte   | 1 byte   | varint        | JSON      | 4 bytes  |
    | (= 1)    | (code)   | (LEB128)      | (compact) | (BE)     |
    +----------+----------+---------------+===========+----------+

* Type codes: hello=1, delta=2, snapshot=3, ack=4.
* Payload is the message dict as compact JSON (``separators=(",", ":")``,
  keys sorted, UTF-8). The ``type`` field inside the payload must match
  the frame's type code.
* The CRC32 (IEEE, ``binascii.crc32``) covers every byte before the
  trailer -- version, type code, length varint and payload -- so
  corruption anywhere in the frame is detected, not just in the payload.
* Varints are unsigned LEB128 and must be in canonical (shortest) form;
  overlong encodings are rejected.

Any malformed frame -- wrong version, unknown type code, truncated or
overlong length, trailing bytes, CRC mismatch, non-JSON payload, payload
type not matching the type code -- raises :class:`ValueError`. Decoding
never returns a partially-valid message.

Version vectors (:func:`encode_vector` / :func:`decode_vector`) use a
compact delta-varint binary form, base64-encoded (URL-safe alphabet)
so the result is a plain ASCII string that can ride in a header, a URL
or a JSON field. Binary layout::

    varint  entry_count
    per entry, ids in strictly increasing sorted order:
        varint  prefix_len   bytes shared with the previous id (UTF-8)
        varint  suffix_len
        bytes   suffix       id_utf8[prefix_len:]
        varint  zigzag(count - previous_count)

Sorted replica ids typically share long prefixes (``replica-0`` ...
``replica-7``, device names, UUIDs from one fleet), and counts in a
live vector are usually close together, so both deltas stay small --
typically one byte each. The empty vector encodes as the empty string.
For a typical multi-replica vector the result is substantially smaller
than the JSON form (asserted in tests/test_wire.py).

There is no authentication or encryption anywhere in EchoSync; the CRC
detects accidental corruption only, it is not a MAC. See CONTRACT.md.
"""

from __future__ import annotations

import base64
import binascii
import json

__all__ = [
    "FRAME_VERSION",
    "TYPE_CODES",
    "CODE_TYPES",
    "encode_varint",
    "decode_varint",
    "encode_message",
    "decode_message",
    "encode_vector",
    "decode_vector",
]

FRAME_VERSION = 1

TYPE_CODES = {
    "hello": 1,
    "delta": 2,
    "snapshot": 3,
    "ack": 4,
}
CODE_TYPES = {code: name for name, code in TYPE_CODES.items()}

_CRC_LEN = 4
# 10 bytes of LEB128 hold a 64-bit value; anything longer is malformed.
_MAX_VARINT_BYTES = 10
_MAX_VARINT_VALUE = (1 << 64) - 1


# ---------------------------------------------------------------------------
# Varints (unsigned LEB128, canonical form only)
# ---------------------------------------------------------------------------

def encode_varint(value: int) -> bytes:
    """Encode a non-negative int as an unsigned LEB128 varint."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"varint value must be an int, got {type(value).__name__}")
    if value < 0:
        raise ValueError(f"varint value must be non-negative, got {value}")
    if value > _MAX_VARINT_VALUE:
        raise ValueError(f"varint value too large: {value}")
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def decode_varint(data: bytes, offset: int = 0) -> tuple[int, int]:
    """Decode a varint from ``data[offset:]``.

    Returns ``(value, next_offset)``. Raises :class:`ValueError` on a
    truncated, overlong (non-canonical) or overflowing varint.
    """
    result = 0
    shift = 0
    pos = offset
    while True:
        if pos >= len(data):
            raise ValueError("truncated varint")
        if pos - offset >= _MAX_VARINT_BYTES:
            raise ValueError("varint too long")
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            break
        shift += 7
    if result > _MAX_VARINT_VALUE:
        raise ValueError("varint value overflows 64 bits")
    # Canonical form only: re-encoding must reproduce the exact bytes.
    if encode_varint(result) != bytes(data[offset:pos]):
        raise ValueError("non-canonical (overlong) varint")
    return result, pos


# ---------------------------------------------------------------------------
# Message framing
# ---------------------------------------------------------------------------

def encode_message(msg: dict) -> bytes:
    """Encode a message dict (see CONTRACT.md) into a wire frame."""
    if not isinstance(msg, dict):
        raise ValueError(f"message must be a dict, got {type(msg).__name__}")
    msg_type = msg.get("type")
    if msg_type not in TYPE_CODES:
        raise ValueError(f"unknown message type: {msg_type!r}")
    try:
        payload = json.dumps(
            msg, separators=(",", ":"), sort_keys=True, ensure_ascii=False
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"message is not JSON-serialisable: {exc}") from exc
    header = bytes([FRAME_VERSION, TYPE_CODES[msg_type]]) + encode_varint(len(payload))
    body = header + payload
    crc = binascii.crc32(body) & 0xFFFFFFFF
    return body + crc.to_bytes(_CRC_LEN, "big")


def decode_message(frame: bytes) -> dict:
    """Decode a wire frame back into a message dict.

    Raises :class:`ValueError` for any corrupt or truncated frame.
    """
    if not isinstance(frame, (bytes, bytearray, memoryview)):
        raise ValueError(f"frame must be bytes, got {type(frame).__name__}")
    frame = bytes(frame)
    # Smallest legal frame: version + type + 1-byte length + "{}" + CRC.
    if len(frame) < 2 + 1 + _CRC_LEN:
        raise ValueError("frame too short")
    version = frame[0]
    if version != FRAME_VERSION:
        raise ValueError(f"unsupported frame version: {version}")
    type_code = frame[1]
    if type_code not in CODE_TYPES:
        raise ValueError(f"unknown message type code: {type_code}")
    payload_len, pos = decode_varint(frame, 2)
    payload_end = pos + payload_len
    if payload_end + _CRC_LEN > len(frame):
        raise ValueError("truncated frame: payload/CRC incomplete")
    if payload_end + _CRC_LEN < len(frame):
        raise ValueError("trailing bytes after frame")
    expected_crc = int.from_bytes(frame[payload_end:payload_end + _CRC_LEN], "big")
    actual_crc = binascii.crc32(frame[:payload_end]) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise ValueError("CRC32 mismatch: frame is corrupt")
    try:
        msg = json.loads(frame[pos:payload_end].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"payload is not valid JSON: {exc}") from exc
    if not isinstance(msg, dict):
        raise ValueError("payload must be a JSON object")
    if msg.get("type") != CODE_TYPES[type_code]:
        raise ValueError(
            f"payload type {msg.get('type')!r} does not match "
            f"frame type code {type_code} ({CODE_TYPES[type_code]!r})"
        )
    return msg


# ---------------------------------------------------------------------------
# Version-vector codec (delta-varint + base64)
# ---------------------------------------------------------------------------

def _zigzag_encode(value: int) -> int:
    return (value << 1) if value >= 0 else ((-value << 1) - 1)


def _zigzag_decode(value: int) -> int:
    return (value >> 1) if value % 2 == 0 else -((value + 1) >> 1)


def _validate_vector(vector, what: str = "vector") -> dict:
    if not isinstance(vector, dict):
        raise ValueError(f"{what} must be a dict, got {type(vector).__name__}")
    for replica_id, count in vector.items():
        if not isinstance(replica_id, str):
            raise ValueError(f"{what} keys must be replica id strings, got {replica_id!r}")
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError(f"{what}[{replica_id!r}] must be an int, got {count!r}")
        if count < 0:
            raise ValueError(f"{what}[{replica_id!r}] must be non-negative, got {count}")
    return vector


def encode_vector(vector: dict) -> str:
    """Encode a version vector ``{replica_id: seq}`` as a compact string.

    Sorted ids are prefix-compressed against the previous id and counts
    are zigzag-delta encoded against the previous count; see the module
    docstring for the exact layout. The empty vector encodes as ``""``.
    Zero counts are preserved so the round-trip is exact.
    """
    _validate_vector(vector)
    if not vector:
        return ""
    out = bytearray()
    out += encode_varint(len(vector))
    prev_id = b""
    prev_count = 0
    for replica_id in sorted(vector):
        id_bytes = replica_id.encode("utf-8")
        prefix_len = 0
        limit = min(len(prev_id), len(id_bytes))
        while prefix_len < limit and prev_id[prefix_len] == id_bytes[prefix_len]:
            prefix_len += 1
        suffix = id_bytes[prefix_len:]
        out += encode_varint(prefix_len)
        out += encode_varint(len(suffix))
        out += suffix
        out += encode_varint(_zigzag_encode(vector[replica_id] - prev_count))
        prev_id = id_bytes
        prev_count = vector[replica_id]
    return base64.urlsafe_b64encode(bytes(out)).decode("ascii")


def decode_vector(encoded: str) -> dict:
    """Decode a string produced by :func:`encode_vector` back to a dict.

    Raises :class:`ValueError` on malformed input (bad base64, truncated
    entries, out-of-order ids, negative reconstructed counts, trailing
    bytes).
    """
    if not isinstance(encoded, str):
        raise ValueError(f"encoded vector must be a str, got {type(encoded).__name__}")
    if encoded == "":
        return {}
    try:
        raw = base64.b64decode(
            encoded.encode("ascii"), altchars=b"-_", validate=True
        )
    except (UnicodeEncodeError, binascii.Error) as exc:
        raise ValueError(f"encoded vector is not valid base64: {exc}") from exc
    count, pos = decode_varint(raw, 0)
    vector: dict[str, int] = {}
    prev_id = b""
    prev_count = 0
    prev_id_str: str | None = None
    for _ in range(count):
        prefix_len, pos = decode_varint(raw, pos)
        suffix_len, pos = decode_varint(raw, pos)
        if prefix_len > len(prev_id):
            raise ValueError("vector entry prefix longer than previous id")
        if pos + suffix_len > len(raw):
            raise ValueError("truncated vector entry")
        id_bytes = prev_id[:prefix_len] + raw[pos:pos + suffix_len]
        pos += suffix_len
        delta_zigzag, pos = decode_varint(raw, pos)
        seq = prev_count + _zigzag_decode(delta_zigzag)
        if seq < 0:
            raise ValueError("vector entry reconstructs to a negative count")
        try:
            replica_id = id_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"vector entry id is not valid UTF-8: {exc}") from exc
        if prev_id_str is not None and replica_id <= prev_id_str:
            raise ValueError("vector entry ids are not in strictly increasing order")
        vector[replica_id] = seq
        prev_id = id_bytes
        prev_count = seq
        prev_id_str = replica_id
    if pos != len(raw):
        raise ValueError("trailing bytes after encoded vector")
    return vector
