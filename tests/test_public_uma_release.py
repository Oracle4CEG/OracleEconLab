"""Static release checks for the credential-free real UMA entry point."""

from __future__ import annotations

import json
import unittest
from pathlib import Path
from urllib.parse import urlparse


ROOT = Path(__file__).resolve().parents[1]
SPEC = ROOT / "data/case_studies/uma_public_rpc_case_spec.json"
DICTIONARY = ROOT / "data/dictionaries/abc_economic_measure_dictionary.json"
SCRIPT = ROOT / "scripts/case_studies/reproduce_uma_public_rpc_case.py"


class PublicUmaReleaseTests(unittest.TestCase):
    def test_fixed_public_case_spec_is_complete(self) -> None:
        spec = json.loads(SPEC.read_text(encoding="utf-8"))
        self.assertEqual(spec["chains"]["polygon"]["chain_id"], 137)
        self.assertEqual(spec["chains"]["ethereum"]["chain_id"], 1)
        self.assertEqual(len(spec["chains"]["polygon"]["transactions"]), 4)
        self.assertEqual(len(spec["chains"]["ethereum"]["transactions"]), 1)
        self.assertEqual(len(spec["source_records"]), 3)
        for record in spec["source_records"]:
            checksum = record.get("sha256") or record.get("source_code_sha256")
            self.assertEqual(len(checksum), 64)

    def test_default_rpc_candidates_are_credential_free_https(self) -> None:
        spec = json.loads(SPEC.read_text(encoding="utf-8"))
        for chain in spec["chains"].values():
            for candidate in chain["default_public_rpc_candidates"]:
                parsed = urlparse(candidate)
                self.assertEqual(parsed.scheme, "https")
                self.assertIsNone(parsed.username)
                self.assertIsNone(parsed.password)
                self.assertFalse(parsed.query)

    def test_abc_dictionary_has_all_three_preregistered_families(self) -> None:
        rows = json.loads(DICTIONARY.read_text(encoding="utf-8"))
        self.assertEqual(len(rows), 28)
        self.assertEqual({row["measure_family"] for row in rows}, {"A", "B", "C"})
        self.assertEqual(len({row["variable_name"] for row in rows}), 28)

    def test_clean_room_script_has_no_private_or_curated_input_path(self) -> None:
        text = SCRIPT.read_text(encoding="utf-8")
        for forbidden in [
            "read_parquet", "data/curated", "/mnt" + "/sda", "NODE_" + "URL", "chain" + "stack",
            'ROOT / ".env"',
        ]:
            self.assertNotIn(forbidden, text)
        self.assertIn("curated_ledger_inputs_used\": False", text)


if __name__ == "__main__":
    unittest.main()
