"""Static checks for the public-source minimal AI demonstration."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from urllib.parse import urlparse


ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "data/source_records/uma_public_ai_demo_cases.json"
SCRIPT = ROOT / "scripts/applications/trustworthy_ai/run_public_source_demo.py"
PUBLISHER = ROOT / "scripts/release/publish_huggingface.py"


class PublicAiReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
        self.script = SCRIPT.read_text(encoding="utf-8")

    def test_registry_is_fixed_label_free_and_temporally_split(self) -> None:
        self.assertEqual(self.registry["registry_id"], "UMA_PUBLIC_AI_DEMO_64_V1")
        self.assertFalse(self.registry["label_in_registry"])
        self.assertEqual(self.registry["observation_count"], 64)
        self.assertEqual(
            self.registry["split_counts"], {"train": 44, "validation": 10, "test": 10}
        )
        times = [row["decision_time_unix_expected"] for row in self.registry["cases"]]
        self.assertEqual(times, sorted(times))
        for row in self.registry["cases"]:
            self.assertNotIn("proposal_rejected_by_protocol", row)
            self.assertIn("adapter_configuration", row["polygon"])

    def test_every_case_has_public_polygon_and_ethereum_evidence_ids(self) -> None:
        for row in self.registry["cases"]:
            self.assertEqual(len(row["sample_id"]), 66)
            for role in [
                "request", "proposal", "dispute", "settlement", "adapter_configuration"
            ]:
                spec = row["polygon"][role]
                self.assertEqual(len(spec["transaction_hash"]), 66)
                self.assertGreater(spec["block_number"], 0)
            ethereum = row["ethereum"]
            self.assertEqual(len(ethereum["dvm_resolution"]["transaction_hash"]), 66)
            self.assertEqual(len(ethereum["dvm_request_id"]), 66)

    def test_script_is_clean_room_and_contains_no_private_endpoint_path(self) -> None:
        for forbidden in [
            "read_parquet", "data/curated", "/mnt" + "/sda", "NODE_" + "URL",
            "chain" + "stack", 'ROOT / ".env"',
        ]:
            self.assertNotIn(forbidden, self.script)
        self.assertIn('"curated_ledger_inputs_used": False', self.script)
        self.assertIn('"ground_truth_status": "protocol_resolution_only"', self.script)

    def test_default_rpc_endpoints_are_public_credential_free_https(self) -> None:
        mapping = self.script.split("PUBLIC_RPC =", 1)[1].split("\n}\n", 1)[0]
        urls = re.findall(r'"(https://[^"?]+)"', mapping)
        self.assertGreaterEqual(len(urls), 6)
        for value in urls:
            parsed = urlparse(value)
            self.assertEqual(parsed.scheme, "https")
            self.assertIsNone(parsed.username)
            self.assertIsNone(parsed.password)
            self.assertFalse(parsed.query)

    def test_portable_live_and_offline_cli_options_are_present(self) -> None:
        for option in ["--registry", "--offline", "--snapshot", "--output"]:
            self.assertIn(option, self.script)

    def test_huggingface_publisher_is_public_and_does_not_embed_credentials(self) -> None:
        text = PUBLISHER.read_text(encoding="utf-8")
        self.assertIn("private=False", text)
        self.assertIn("--check-only", text)
        self.assertIn("anonymous public-read verification failed", text)
        self.assertNotIn("HF_TOKEN", text)
        self.assertNotIn("token=", text)


if __name__ == "__main__":
    unittest.main()
