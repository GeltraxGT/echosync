"""Wire framing + version-vector codec tests (Slice B).

Pure message-dict tests: no core Replica needed. Replica-level sync
behaviour (with a FakeReplica) lives in tests/test_sync.py.
"""

import binascii
import json
import unittest

from echosync.wire import (
    FRAME_VERSION,
    TYPE_CODES,
    decode_message,
    decode_varint,
    decode_vector,
    encode_message,
    encode_varint,
    encode_vector,
)

MESSAGES = [
    {"type": "hello", "from": "alice", "vector": {"alice": 3, "bob": 1}},
    {
        "type": "delta",
        "from": "alice",
        "vector": {"alice": 4},
        "ops": [
            {
                "id": ["alice", 4],
                "type": "lww.set",
                "ts": [4, "alice"],
                "key": "title",
                "value": "héllo ✓",
            }
        ],
    },
    {
        "type": "snapshot",
        "from": "bob",
        "vector": {"alice": 4, "bob": 2},
        "state": {
            "lww": {"title": ["héllo ✓", 4, "alice"]},
            "orset": {"urgent": {"adds": [["bob", 1]], "removes": []}},
            "counter": {"p": {"bob": 2}, "n": {}},
            "clock": {"alice": 4, "bob": 2},
        },
    },
    {"type": "ack", "from": "bob", "vector": {"alice": 4, "bob": 2}},
]


def craft_frame(version, type_code, payload_bytes):
    """Build a frame with a correct CRC but caller-chosen header fields,
    so version/type-code validation can be tested in isolation."""
    body = bytes([version, type_code]) + encode_varint(len(payload_bytes)) + payload_bytes
    return body + (binascii.crc32(body) & 0xFFFFFFFF).to_bytes(4, "big")


class TestVarint(unittest.TestCase):
    def test_round_trip_boundaries(self):
        for value in (0, 1, 63, 127, 128, 300, 16383, 16384, 2**21, 2**32, 2**63):
            encoded = encode_varint(value)
            decoded, pos = decode_varint(encoded)
            self.assertEqual(decoded, value)
            self.assertEqual(pos, len(encoded))

    def test_encoded_lengths(self):
        self.assertEqual(len(encode_varint(127)), 1)
        self.assertEqual(len(encode_varint(128)), 2)
        self.assertEqual(len(encode_varint(16383)), 2)
        self.assertEqual(len(encode_varint(16384)), 3)

    def test_decode_with_offset(self):
        data = b"\xff\xff" + encode_varint(300) + b"\x00"
        value, pos = decode_varint(data, 2)
        self.assertEqual(value, 300)
        self.assertEqual(pos, 4)

    def test_rejects_negative_and_non_int(self):
        for bad in (-1, 1.5, "3", True, None):
            with self.assertRaises(ValueError):
                encode_varint(bad)

    def test_rejects_truncated_and_overlong(self):
        with self.assertRaises(ValueError):
            decode_varint(b"\x80")  # continuation bit, then nothing
        with self.assertRaises(ValueError):
            decode_varint(b"\x80\x00")  # overlong encoding of 0
        with self.assertRaises(ValueError):
            decode_varint(b"")
        with self.assertRaises(ValueError):
            decode_varint(b"\xff" * 11)  # longer than 64-bit varint


class TestMessageFraming(unittest.TestCase):
    def test_round_trip_all_types(self):
        for msg in MESSAGES:
            with self.subTest(type=msg["type"]):
                frame = encode_message(msg)
                self.assertEqual(frame[0], FRAME_VERSION)
                self.assertEqual(frame[1], TYPE_CODES[msg["type"]])
                self.assertEqual(decode_message(frame), msg)

    def test_frame_layout(self):
        msg = {"type": "ack", "from": "a", "vector": {}}
        frame = encode_message(msg)
        payload = json.dumps(msg, separators=(",", ":"), sort_keys=True).encode()
        self.assertEqual(frame[2], len(payload))  # 1-byte varint length
        self.assertEqual(frame[3:3 + len(payload)], payload)
        crc = int.from_bytes(frame[-4:], "big")
        self.assertEqual(crc, binascii.crc32(frame[:-4]) & 0xFFFFFFFF)

    def test_large_payload_varint_length(self):
        # >16 KiB payload forces a 3-byte length varint; 200 KiB of text
        # also exercises multi-byte UTF-8 through the frame.
        msg = {
            "type": "delta",
            "from": "alice",
            "vector": {"alice": 1},
            "ops": [{
                "id": ["alice", 1],
                "type": "lww.set",
                "ts": [1, "alice"],
                "key": "blob",
                "value": "x" * 200_000,
            }],
        }
        frame = encode_message(msg)
        payload_len, pos = decode_varint(frame, 2)
        self.assertGreater(payload_len, 16383)
        self.assertEqual(pos, 5)  # 2 header bytes + 3-byte varint
        self.assertEqual(decode_message(frame), msg)

    def test_crc_corruption_detected(self):
        frame = bytearray(encode_message(MESSAGES[1]))
        frame[6] ^= 0xFF  # flip a payload byte
        with self.assertRaises(ValueError):
            decode_message(bytes(frame))

    def test_header_corruption_detected(self):
        # CRC covers the header too: flipping the length varint breaks it
        # (or the length check) rather than decoding garbage.
        frame = bytearray(encode_message(MESSAGES[0]))
        frame[2] ^= 0x01
        with self.assertRaises(ValueError):
            decode_message(bytes(frame))

    def test_truncation_detected(self):
        frame = encode_message(MESSAGES[2])
        for cut in (0, 1, 3, len(frame) // 2, len(frame) - 4, len(frame) - 1):
            with self.subTest(cut=cut):
                with self.assertRaises(ValueError):
                    decode_message(frame[:cut])

    def test_trailing_bytes_detected(self):
        frame = encode_message(MESSAGES[3]) + b"\x00"
        with self.assertRaises(ValueError):
            decode_message(frame)

    def test_bad_version_rejected_even_with_valid_crc(self):
        payload = json.dumps(MESSAGES[0], separators=(",", ":")).encode()
        frame = craft_frame(FRAME_VERSION + 1, TYPE_CODES["hello"], payload)
        with self.assertRaises(ValueError):
            decode_message(frame)

    def test_unknown_type_code_rejected_even_with_valid_crc(self):
        payload = json.dumps(MESSAGES[0], separators=(",", ":")).encode()
        frame = craft_frame(FRAME_VERSION, 99, payload)
        with self.assertRaises(ValueError):
            decode_message(frame)

    def test_payload_type_must_match_type_code(self):
        payload = json.dumps(MESSAGES[3], separators=(",", ":")).encode()  # ack
        frame = craft_frame(FRAME_VERSION, TYPE_CODES["hello"], payload)
        with self.assertRaises(ValueError):
            decode_message(frame)

    def test_non_json_payload_rejected(self):
        frame = craft_frame(FRAME_VERSION, TYPE_CODES["ack"], b"not json{")
        with self.assertRaises(ValueError):
            decode_message(frame)

    def test_encode_rejects_unknown_type_and_non_dict(self):
        with self.assertRaises(ValueError):
            encode_message({"type": "ping", "from": "a", "vector": {}})
        with self.assertRaises(ValueError):
            encode_message({"from": "a"})
        with self.assertRaises(ValueError):
            encode_message("hello")
        with self.assertRaises(ValueError):
            encode_message({"type": "ack", "from": "a", "vector": {"a": object()}})

    def test_decode_rejects_non_bytes(self):
        with self.assertRaises(ValueError):
            decode_message('{"type":"ack"}')


class TestVectorCodec(unittest.TestCase):
    def test_round_trip(self):
        vectors = [
            {},
            {"alice": 0},
            {"alice": 1},
            {"alice": 128, "bob": 64, "carol": 1024},
            {f"replica-{i}": 1000 + i * 137 for i in range(8)},
            {"a": 2**40, "b": 3, "zz-last": 2**40 + 5},
            {"device-✓": 7, "device-✓-phone": 9},
            {"x": 5, "y": 5, "z": 5},
        ]
        for vector in vectors:
            with self.subTest(vector=vector):
                self.assertEqual(decode_vector(encode_vector(vector)), vector)

    def test_empty_vector_is_empty_string(self):
        self.assertEqual(encode_vector({}), "")
        self.assertEqual(decode_vector(""), {})

    def test_smaller_than_json_for_typical_vector(self):
        vector = {f"replica-{i}": 1000 + i * 137 for i in range(8)}
        encoded = encode_vector(vector)
        compact_json = json.dumps(vector, separators=(",", ":"), sort_keys=True)
        self.assertLess(len(encoded), len(compact_json))
        # And not just barely: prefix+delta compression should roughly
        # halve it for this shape of vector.
        self.assertLess(len(encoded) * 2, len(compact_json) + 20)

    def test_encoded_is_ascii_and_url_safe(self):
        encoded = encode_vector({f"node-{i}": i * 999 for i in range(20)})
        encoded.encode("ascii")  # must not raise
        self.assertNotIn("+", encoded)
        self.assertNotIn("/", encoded)

    def test_encode_rejects_invalid_vectors(self):
        for bad in ({"alice": -1}, {"alice": 1.5}, {"alice": True}, {1: 2}, [("a", 1)]):
            with self.assertRaises(ValueError):
                encode_vector(bad)

    def test_decode_rejects_garbage(self):
        for bad in ("!!!not-base64!!!", "A", "====", "aGVsbG8"):  # last: "hello" bytes
            with self.assertRaises(ValueError):
                decode_vector(bad)
        with self.assertRaises(ValueError):
            decode_vector(b"bytes-not-str")

    def test_decode_rejects_truncated_entry(self):
        encoded = encode_vector({"alice": 10, "bob": 20})
        # Drop the final base64 quantum's worth of bytes: still valid
        # base64 after re-padding is not guaranteed, so truncate the
        # decoded form and re-encode it instead.
        import base64
        raw = base64.urlsafe_b64decode(encoded)
        truncated = base64.urlsafe_b64encode(raw[:-1]).decode("ascii")
        with self.assertRaises(ValueError):
            decode_vector(truncated)


if __name__ == "__main__":
    unittest.main()
