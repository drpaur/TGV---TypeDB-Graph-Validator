"""Real zero-mock P0 + P1 tests for TGV (real SQLite, real Clingo + MUS, real ProcessPoolExecutor)."""

from __future__ import annotations

import json
from pathlib import Path

from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
    PartitionedDeltaGate,
    SQLiteTriageStore,
    TriageDisposition,
    load_policy_bundle,
)
from typedb_graph_validator.cli import main as tgv_main

ROOT = Path(__file__).resolve().parents[1]
BIO_DIR = ROOT / "examples" / "biomedical_clinical"
BIO_BUNDLE_PATH = BIO_DIR / "policy_bundle.json"
BIO_STREAM_PATH = BIO_DIR / "ingest_stream.jsonl"


def _bio_bundle():
    return load_policy_bundle(BIO_BUNDLE_PATH)


def test_persistent_dag_cycle_across_sqlite_restart(tmp_path: Path) -> None:
    bundle = _bio_bundle()
    db_path = tmp_path / "dag_persist.sqlite"

    store1 = SQLiteTriageStore(db_path)
    gate1 = DeltaGate(bundle, store=store1)
    try:
        v1 = gate1.validate_batch(
            DeltaBatch(
                "b1",
                [
                    DeltaRecord.from_dict({"id": "pw1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW_01", "label": "P1"}}),
                    DeltaRecord.from_dict({"id": "pw2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW_02", "label": "P2"}}),
                    DeltaRecord.from_dict({"id": "pw3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW_03", "label": "P3"}}),
                    DeltaRecord.from_dict({"id": "e12", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E12"}, "roles": {"part": "PW_01", "whole": "PW_02"}}),
                    DeltaRecord.from_dict({"id": "e23", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E23"}, "roles": {"part": "PW_02", "whole": "PW_03"}}),
                ],
            )
        )
        assert len(v1.accepted) == 5
        assert len(v1.rejected) == 0
    finally:
        store1.close()

    # Reopen completely fresh Gate + SQLite store: cycle must STILL be caught from persisted dag_edges
    store2 = SQLiteTriageStore(db_path)
    gate2 = DeltaGate(bundle, store=store2)
    try:
        v2 = gate2.validate_batch(
            DeltaBatch(
                "b2",
                [
                    DeltaRecord.from_dict({"id": "e31_cyc", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E31"}, "roles": {"part": "PW_03", "whole": "PW_01"}}),
                ],
            )
        )
        assert len(v2.accepted) == 0
        assert len(v2.rejected) == 1
        assert v2.rejected[0].disposition is TriageDisposition.REJECT
        assert v2.rejected[0].reason_code == "dag_cycle_violation"
        assert "PW_03 -> PW_01 -> PW_02 -> PW_03" in v2.rejected[0].detail
    finally:
        store2.close()


def test_unique_value_collision_intra_batch_and_across_restart(tmp_path: Path) -> None:
    bundle = _bio_bundle()
    db_path = tmp_path / "unique_persist.sqlite"

    store1 = SQLiteTriageStore(db_path)
    gate1 = DeltaGate(bundle, store=store1)
    try:
        v1 = gate1.validate_batch(
            DeltaBatch(
                "b1",
                [
                    DeltaRecord.from_dict({"id": "d1", "kind": "entity", "type": "drug", "attrs": {"entity_id": "DRUG_01", "label": "Drug A", "atc_code": "N06AB03", "cas_number": "54910-89-3"}}),
                    DeltaRecord.from_dict({"id": "d_intra_dup", "kind": "entity", "type": "drug", "attrs": {"entity_id": "DRUG_02", "label": "Drug B", "atc_code": "N06AB04", "cas_number": "54910-89-3"}}),
                ],
            )
        )
        assert [t.record.record_id for t in v1.accepted] == ["d1"]
        assert [t.record.record_id for t in v1.rejected] == ["d_intra_dup"]
        assert v1.rejected[0].reason_code == "unique_value_collision"
    finally:
        store1.close()

    store2 = SQLiteTriageStore(db_path)
    gate2 = DeltaGate(bundle, store=store2)
    try:
        v2 = gate2.validate_batch(
            DeltaBatch(
                "b2",
                [
                    DeltaRecord.from_dict({"id": "d_restart_dup", "kind": "entity", "type": "drug", "attrs": {"entity_id": "DRUG_03", "label": "Drug C", "atc_code": "N06AB05", "cas_number": "54910-89-3"}}),
                ],
            )
        )
        assert len(v2.accepted) == 0
        assert len(v2.rejected) == 1
        assert v2.rejected[0].reason_code == "unique_value_collision"
        assert "DRUG_01" in v2.rejected[0].detail
    finally:
        store2.close()


def test_plays_card_upper_exceeded_intra_batch_and_across_restart(tmp_path: Path) -> None:
    bundle = _bio_bundle()
    db_path = tmp_path / "plays_card.sqlite"

    store1 = SQLiteTriageStore(db_path)
    gate1 = DeltaGate(bundle, store=store1)
    try:
        v1 = gate1.validate_batch(
            DeltaBatch(
                "b1",
                [
                    DeltaRecord.from_dict({"id": "d1", "kind": "entity", "type": "drug", "attrs": {"entity_id": "DRUG_01", "label": "Drug A", "atc_code": "N06AB03"}}),
                    DeltaRecord.from_dict({"id": "pw1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW_01", "label": "P1"}}),
                    DeltaRecord.from_dict({"id": "pw2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW_02", "label": "P2"}}),
                    DeltaRecord.from_dict({"id": "pm1", "kind": "relation", "type": "primary_mechanism", "attrs": {"edge_id": "PM_1"}, "roles": {"agent": "DRUG_01", "target": "PW_01"}}),
                    DeltaRecord.from_dict({"id": "pm2_intra", "kind": "relation", "type": "primary_mechanism", "attrs": {"edge_id": "PM_2"}, "roles": {"agent": "DRUG_01", "target": "PW_02"}}),
                ],
            )
        )
        assert "pm1" in [t.record.record_id for t in v1.accepted]
        assert [t.record.record_id for t in v1.schema_candidates] == ["pm2_intra"]
        assert v1.schema_candidates[0].reason_code == "plays_card_upper_exceeded"
    finally:
        store1.close()

    store2 = SQLiteTriageStore(db_path)
    gate2 = DeltaGate(bundle, store=store2)
    try:
        v2 = gate2.validate_batch(
            DeltaBatch(
                "b2",
                [
                    DeltaRecord.from_dict({"id": "pm3_restart", "kind": "relation", "type": "primary_mechanism", "attrs": {"edge_id": "PM_3"}, "roles": {"agent": "DRUG_01", "target": "PW_02"}}),
                ],
            )
        )
        assert len(v2.accepted) == 0
        assert len(v2.schema_candidates) == 1
        assert v2.schema_candidates[0].reason_code == "plays_card_upper_exceeded"
        props = gate2.list_schema_gap_proposals()
        assert len(props) == 1
        assert "redefine\n  entity drug plays primary_mechanism:agent @card(0..);" in props[0].proposed_tql
    finally:
        store2.close()


def test_partitioned_delta_gate_real_process_pool_10k(tmp_path: Path) -> None:
    bundle = _bio_bundle()
    records: list[DeltaRecord] = []

    # 10,000 real pathway entities
    for i in range(10_000):
        records.append(
            DeltaRecord.from_dict(
                {
                    "id": f"p_{i}",
                    "kind": "entity",
                    "type": "pathway",
                    "attrs": {"entity_id": f"PW_{i:05d}", "label": f"Pathway {i}"},
                }
            )
        )

    # 1,999 valid acyclic chain edges + 1 cross-shard 3-hop cycle edge (PW_00002 -> PW_00000)
    for i in range(1_999):
        records.append(
            DeltaRecord.from_dict(
                {
                    "id": f"e_{i}",
                    "kind": "relation",
                    "type": "pathway_part_of",
                    "attrs": {"edge_id": f"PE_{i:05d}"},
                    "roles": {"part": f"PW_{i:05d}", "whole": f"PW_{i + 1:05d}"},
                }
            )
        )
    records.append(
        DeltaRecord.from_dict(
            {
                "id": "e_cross_shard_cycle",
                "kind": "relation",
                "type": "pathway_part_of",
                "attrs": {"edge_id": "PE_CYCLE"},
                "roles": {"part": "PW_00002", "whole": "PW_00000"},
            }
        )
    )

    gate = PartitionedDeltaGate(bundle, workers=4, triage_dir=tmp_path / "mp_shards")
    try:
        verdict = gate.validate_batch(DeltaBatch("mp_10k", records))
    finally:
        gate.close()

    assert verdict.stats["workers"] == 4
    assert verdict.stats["input_records"] == 12_000
    assert len(verdict.accepted) == 11_999
    assert len(verdict.rejected) == 1
    assert verdict.rejected[0].record.record_id in {"e_0", "e_1", "e_cross_shard_cycle"}
    assert verdict.rejected[0].reason_code == "dag_cycle_violation"
    assert verdict.stats["edges_per_sec"] > 2_000.0


def test_biomedical_example_cli_and_sample_report(tmp_path: Path) -> None:
    report_md = tmp_path / "bio_report.md"
    report_json = tmp_path / "bio_report.json"
    export_dir = tmp_path / "export"
    triage_db = tmp_path / "bio.sqlite"

    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(BIO_STREAM_PATH),
            "--triage-db",
            str(triage_db),
            "--batch-size",
            "12",
            "--format",
            "both",
            "-o",
            str(report_md),
            "--json-output",
            str(report_json),
            "--export-dir",
            str(export_dir),
            "--quiet",
        ]
    )
    assert rc == 1  # intentional defects present

    data = json.loads(report_json.read_text(encoding="utf-8"))
    counts = data["counts"]
    assert counts["accepted"] == 18
    assert counts["deferred"] == 3
    assert counts["quarantined"] == 2
    assert counts["schema_change_candidates"] == 6
    assert counts["rejected"] == 5
    assert counts["replayed"] >= 1
    assert counts["schema_gap_proposals"] == 3

    # Verify MUS evidence on quarantined conflict in resolution playbook
    q_items = [item for item in data["resolution_playbook"] if item["category"] == "QUARANTINE"]
    assert q_items
    assert any("MUS:" in ev for item in q_items for ev in item.get("evidence", []))

    # Verify valid TypeQL 3 redefine syntax in proposed_schema_patch.tql
    patch_text = (export_dir / "proposed_schema_patch.tql").read_text(encoding="utf-8")
    assert 'redefine\n  attribute population value string @values("adult", "general", "geriatric", "neonatal", "pediatric");' in patch_text
    assert "define\n  entity gene plays primary_mechanism:target;" in patch_text
    assert "redefine\n  entity drug plays primary_mechanism:agent @card(0..);" in patch_text

    # Verify checked-in docs/SAMPLE_REPORT_BIOMEDICAL.md has clean relative paths (no temp/absolute paths)
    sample_md = (ROOT / "docs" / "SAMPLE_REPORT_BIOMEDICAL.md").read_text(encoding="utf-8")
    assert "AppData\\Local\\Temp" not in sample_md
    assert "E:\\AI_P" not in sample_md
    assert "attribute population value string @values(" in sample_md
    assert "*(Auto-Replayed)* | 1" in sample_md
