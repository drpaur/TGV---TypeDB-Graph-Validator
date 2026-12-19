"""Tests for TGV actionable Markdown/JSON resolution reports and CLI exit codes."""

from __future__ import annotations

import json
from pathlib import Path

from typedb_graph_validator.cli import main as tgv_main


def test_cli_resolution_report_and_exports(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    bundle_p = root / "examples" / "simple_social" / "policy_bundle.json"
    ingest_p = root / "examples" / "simple_social" / "sample_ingest.jsonl"
    md_out = tmp_path / "report.md"
    json_out = tmp_path / "report.json"
    exp_dir = tmp_path / "exports"
    triage_db = tmp_path / "triage.sqlite"

    # Without --flush-deferred: m_orphan remains DEFER, surfacing in Top Blocking Dependencies!
    rc = tgv_main([
        "--policy-bundle", str(bundle_p),
        "--ingest-jsonl", str(ingest_p),
        "--batch-size", "50",
        "--triage-db", str(triage_db),
        "--export-dir", str(exp_dir),
        "--schema-hint", "examples/simple_social",
        "--format", "both",
        "-o", str(md_out),
        "--json-output", str(json_out),
        "--quiet",
    ])
    assert rc == 1  # rejected records exist

    md = md_out.read_text(encoding="utf-8")
    assert "## Five-Way Triage Summary" in md
    assert "## 1 · Genuine Data Errors (`REJECT`) — How to Fix" in md
    assert "## 2 · Waiting / Out-of-Order Imports (`DEFER`) — Top Blocking Dependencies" in md
    assert "`U_NEVER_ARRIVES`" in md
    assert "## 3 · Epistemic / Empirical Conflicts (`QUARANTINE`) — Curation Queue" in md
    assert "## 4 · Schema-Change Candidates (`SCHEMA_CHANGE_CANDIDATE`) — TSV Back-Check" in md
    assert "typeql-validator examples/simple_social" in md
    assert "--require-additive --require-new-min-zero" in md

    payload = json.loads(json_out.read_text(encoding="utf-8"))
    assert payload["counts"]["accepted"] == 3
    assert payload["counts"]["deferred"] == 1
    assert payload["counts"]["quarantined"] == 2
    assert payload["counts"]["schema_change_candidates"] == 2
    assert payload["counts"]["rejected"] == 2
    assert payload["top_blocking_dependencies"] == [{"dep_key": "U_NEVER_ARRIVES", "blocked_records": 1}]
    assert (exp_dir / "proposed_schema_patch.tql").exists()
    assert (exp_dir / "deferred.jsonl").exists()
    assert (exp_dir / "quarantined.jsonl").exists()
    assert (exp_dir / "rejected.jsonl").exists()
    assert (exp_dir / "schema_gap_proposals.json").exists()


def test_cli_exit_codes_and_forbidden_port(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[1]
    bundle_p = root / "examples" / "simple_social" / "policy_bundle.json"

    clean_jsonl = tmp_path / "clean.jsonl"
    clean_jsonl.write_text(
        '{"id":"u1","kind":"entity","type":"person","attrs":{"user_id":"U1","created_at":"2026-01-01T00:00:00","handle":"@clean_1","email":"c@example.org","account_tier":"pro"}}\n',
        encoding="utf-8",
    )
    assert tgv_main(["--policy-bundle", str(bundle_p), "--ingest-jsonl", str(clean_jsonl), "--quiet"]) == 0
    assert tgv_main(["--policy-bundle", str(bundle_p), "--ingest-jsonl", str(clean_jsonl), "--strict", "--quiet"]) == 0

    # Forbidden port 1729 must fail with exit code 2
    assert (
        tgv_main([
            "--policy-bundle", str(bundle_p),
            "--ingest-jsonl", str(clean_jsonl),
            "--commit-live",
            "--port", "1729",
            "--quiet",
        ])
        == 2
    )
