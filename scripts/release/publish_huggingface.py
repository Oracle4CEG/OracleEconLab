#!/usr/bin/env python3
"""Validate and publish the review-sized OracleEconLab dataset package."""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import re
import shutil
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import requests
from huggingface_hub import HfApi


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DRAFT = ROOT / "release/huggingface/OracleEconLab-Oracle-Incentives-v1"
DEFAULT_REPO = "Oracle4CEG/OracleEconLab-Oracle-Incentives-v1"
FORBIDDEN = re.compile(
    r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----|"
    r"https?://[^\s/]+:[^\s/@]+@|"
    r"(?:NODE_URL2|PRIVATE_KEY|API_KEY|PASSWORD)\s*=\s*\S+|"
    r"/(?:home/(?:hy|jy)|mnt/(?:sda|reth))(?:/|\b)",
    re.IGNORECASE,
)


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def readable_payload(path: Path) -> str:
    if path.suffix == ".parquet":
        return ""
    if path.suffix == ".gz":
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            return handle.read()
    return path.read_bytes().decode("utf-8", errors="ignore")


def validate_draft(draft: Path, repo_id: str) -> dict[str, object]:
    required = [
        "README.md", "DATA_LICENSE.md", "CITATION.cff", "croissant.json",
        "dataset_info.json", "checksums.csv", "draft_manifest.json",
        "public_ai_evidence/source_registry.json",
        "public_ai_evidence/public_rpc_records.jsonl.gz",
        "editable_figures/oracle_trustworthy_dgp.drawio",
        "editable_figures/uma_what_predicts_what.drawio",
    ]
    missing = [relative for relative in required if not (draft / relative).is_file()]
    if missing:
        raise RuntimeError(f"missing required release files: {missing}")
    manifest = json.loads((draft / "draft_manifest.json").read_text(encoding="utf-8"))
    info = json.loads((draft / "dataset_info.json").read_text(encoding="utf-8"))
    registry = json.loads(
        (draft / "public_ai_evidence/source_registry.json").read_text(encoding="utf-8")
    )
    if manifest["dataset"] != repo_id or info["dataset"] != repo_id:
        raise RuntimeError("release metadata and publication target differ")
    if not manifest["all_required_assertions_pass"]:
        raise RuntimeError("draft manifest is not QC-passing")
    if registry["label_in_registry"] is not False or registry["observation_count"] != 64:
        raise RuntimeError("public AI registry is not the fixed label-free 64-case registry")
    with (draft / "checksums.csv").open(encoding="utf-8", newline="") as handle:
        checksums = list(csv.DictReader(handle))
    expected = {
        str(path.relative_to(draft)) for path in draft.rglob("*")
        if path.is_file() and path.name not in {"checksums.csv", "draft_manifest.json"}
    }
    if {row["path"] for row in checksums} != expected:
        raise RuntimeError("checksum inventory does not match draft files")
    for row in checksums:
        path = draft / row["path"]
        if path.stat().st_size != int(row["bytes"]) or sha256(path) != row["sha256"]:
            raise RuntimeError(f"checksum or size mismatch: {row['path']}")
    privacy_hits = [
        str(path.relative_to(draft)) for path in draft.rglob("*")
        if path.is_file() and FORBIDDEN.search(readable_payload(path))
    ]
    if privacy_hits:
        raise RuntimeError(f"privacy scan failed: {privacy_hits}")
    return {
        "repo_id": repo_id,
        "configs": len(info["configs"]),
        "checksummed_files": len(checksums),
        "bytes": sum(path.stat().st_size for path in draft.rglob("*") if path.is_file()),
        "privacy_scan_passed": True,
        "all_required_assertions_pass": True,
    }


def publish(draft: Path, repo_id: str) -> dict[str, object]:
    preflight = validate_draft(draft, repo_id)
    api = HfApi()
    try:
        identity = api.whoami()
    except Exception as exc:
        raise RuntimeError(
            "Hugging Face authentication is required; run `hf auth login` and retry"
        ) from exc
    api.create_repo(repo_id=repo_id, repo_type="dataset", private=False, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="oracle-econlab-hf-") as temporary:
        staged = Path(temporary) / "dataset"
        shutil.copytree(draft, staged)
        staged_manifest = json.loads(
            (staged / "draft_manifest.json").read_text(encoding="utf-8")
        )
        staged_manifest.update({
            "status": "published",
            "published_at_utc": datetime.now(UTC).isoformat(),
            "publication_target": f"https://huggingface.co/datasets/{repo_id}",
        })
        (staged / "draft_manifest.json").write_text(
            json.dumps(staged_manifest, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        commit = api.upload_folder(
            repo_id=repo_id,
            repo_type="dataset",
            folder_path=staged,
            commit_message="Publish OracleEconLab economic research release v1.5",
        )
    info = api.repo_info(repo_id=repo_id, repo_type="dataset")
    if getattr(info, "private", True):
        raise RuntimeError("dataset upload succeeded but repository is not public")
    for relative in ["README.md", "dataset_info.json", "croissant.json", "draft_manifest.json"]:
        url = f"https://huggingface.co/datasets/{repo_id}/resolve/{info.sha}/{relative}"
        response = requests.get(url, timeout=45)
        if response.status_code != 200:
            raise RuntimeError(f"anonymous public-read verification failed for {relative}")
    return {
        **preflight,
        "authenticated_identity": identity.get("name", "authenticated"),
        "url": f"https://huggingface.co/datasets/{repo_id}",
        "commit_url": str(commit.commit_url),
        "revision": info.sha,
        "anonymous_public_read_verified": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--draft", type=Path, default=DEFAULT_DRAFT)
    parser.add_argument("--repo-id", default=DEFAULT_REPO)
    parser.add_argument("--check-only", action="store_true")
    args = parser.parse_args()
    draft = args.draft.resolve()
    result = validate_draft(draft, args.repo_id) if args.check_only else publish(
        draft, args.repo_id
    )
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
