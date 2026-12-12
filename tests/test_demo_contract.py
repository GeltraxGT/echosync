"""Slice C contract tests: SPEC.md + web demo files, ids, no external URLs."""
import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def read(*parts):
    with open(os.path.join(ROOT, *parts), encoding="utf-8") as fh:
        return fh.read()


class TestDemoFiles(unittest.TestCase):
    def test_files_exist_and_nonempty(self):
        for parts in [("SPEC.md",), ("web", "index.html"),
                      ("web", "echosync.css"), ("web", "echosync.js")]:
            path = os.path.join(ROOT, *parts)
            self.assertTrue(os.path.isfile(path), f"missing {path}")
            self.assertGreater(os.path.getsize(path), 0, f"empty {path}")

    def test_required_element_ids(self):
        html = read("web", "index.html")
        for element_id in ["device-a", "device-b", "sync-btn",
                           "partition-toggle", "scenario-btn",
                           "converged-status", "packet-layer"]:
            self.assertIn(f'id="{element_id}"', html,
                          f"index.html missing id={element_id!r}")

    def test_no_external_resources_in_web(self):
        for name in ["index.html", "echosync.css", "echosync.js"]:
            content = read("web", name)
            self.assertNotIn("http://", content, f"{name} references http://")
            self.assertNotIn("https://", content, f"{name} references https://")
            self.assertIsNone(
                re.search(r'(?:src|href)\s*=\s*["\']//', content),
                f"{name} references a protocol-relative URL")

    def test_demo_local_assets_linked(self):
        html = read("web", "index.html")
        self.assertIn('href="echosync.css"', html)
        self.assertIn('src="echosync.js"', html)

    def test_demo_accessibility_hooks(self):
        html = read("web", "index.html")
        css = read("web", "echosync.css")
        self.assertIn('aria-live="polite"', html)          # status announced
        self.assertIn("prefers-reduced-motion", css)       # reduced motion
        self.assertIn(":focus-visible", css)               # keyboard focus

    def test_js_implements_contract_semantics(self):
        js = read("web", "echosync.js")
        for marker in ["lww.set", "orset.add", "orset.remove",
                       "counter.inc", "counter.dec", "opsSince", "applyOp"]:
            self.assertIn(marker, js, f"echosync.js missing {marker!r}")


class TestSpec(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spec = read("SPEC.md")

    def test_status_and_abstract(self):
        self.assertIn("Experimental", self.spec)
        self.assertIn("## Abstract", self.spec)

    def test_key_sections(self):
        for heading in ["## Terminology", "## Data Model",
                        "## Operation Format", "## Merge Rules",
                        "## Message Formats", "## Sync Handshake",
                        "## Delta Encoding",
                        "## Causal History Compaction",
                        "## Convergence Proof Sketch",
                        "## Benchmark Methodology",
                        "## Security Considerations",
                        "## Limitations", "## Future Work"]:
            self.assertIn(heading, self.spec, f"SPEC.md missing {heading!r}")

    def test_data_model_types(self):
        lowered = self.spec.lower()
        for term in ["lww", "or-set", "add-wins", "pn-counter",
                     "vector clock", "lamport"]:
            self.assertIn(term, lowered, f"SPEC.md missing {term!r}")

    def test_message_and_frame_format(self):
        for term in ["hello", "delta", "snapshot", "ack",
                     "CRC32", "varint", "compact JSON"]:
            self.assertIn(term, self.spec, f"SPEC.md missing {term!r}")

    def test_hello_reply_is_delta_or_snapshot(self):
        self.assertRegex(self.spec, r"hello[^\n]*\n?[^\n]*delta")

    def test_convergence_and_honest_security(self):
        lowered = self.spec.lower()
        for term in ["join-semilattice", "commutative", "associative",
                     "idempotent", "at-least-once",
                     "no authentication", "no encryption",
                     "byzantine"]:
            self.assertIn(term, lowered, f"SPEC.md missing {term!r}")


if __name__ == "__main__":
    unittest.main()
