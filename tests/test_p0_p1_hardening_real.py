"""Zero-mock red/green hardening tests covering P0-1, P0-2, P0-3, P0-4, P0-5, and P1 in TGV."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
    PartitionedDeltaGate,
    PolicyBundle,
    SQLiteTriageStore,
    TriageDisposition,
    load_policy_bundle,
    run_graph_validation,
)
from typedb_graph_validator.cli import main as tgv_main

ROOT = Path(__file__).resolve().parents[1]
TRAP_BUNDLE_PATH = ROOT / "examples" / "owl_import_traps" / "policy_bundle.json"
BIO_BUNDLE_PATH = ROOT / "examples" / "biomedical_clinical" / "policy_bundle.json"


def _clone(path: Path) -> PolicyBundle:
    return PolicyBundle.from_dict(copy.deepcopy(load_policy_bundle(path).to_dict()))


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# -------------------- P0-1: Read-Only Mode (all 5 red cases) --------------------


def test_p0_1_readonly_cli_rejects_commit_and_flush(tmp_path: Path) -> None:
    stream = tmp_path / "in.jsonl"
    stream.write_text('{"id":"c1","kind":"entity","type":"ontology_concept","attrs":{"concept_id":"A"}}\n', encoding="utf-8")

    # 1. --read-only --commit-live -> exit 2
    assert tgv_main(["--policy-bundle", str(TRAP_BUNDLE_PATH), "--ingest-jsonl", str(stream), "--read-only", "--commit-live", "--quiet"]) == 2
    # 2. --read-only --flush-deferred -> exit 2
    assert tgv_main(["--policy-bundle", str(TRAP_BUNDLE_PATH), "--ingest-jsonl", str(stream), "--read-only", "--flush-deferred", "--quiet"]) == 2


def test_cli_rejects_workers_gt_1_with_commit_live(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    stream = tmp_path / "in.jsonl"
    stream.write_text(
        json.dumps({"id": "d1", "kind": "entity", "type": "drug", "attrs": {"entity_id": "D1", "label": "Drug 1"}}) + "\n",
        encoding="utf-8",
    )
    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            "4",
            "--commit-live",
            "--quiet",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 2
    assert "--workers > 1 cannot be combined with --commit-live." in captured.err


def test_p0_1_readonly_no_auto_replay_counterproof(tmp_path: Path) -> None:
    bundle = _clone(TRAP_BUNDLE_PATH)
    records = [
        DeltaRecord.from_dict(
            {
                "id": "rel_a",
                "kind": "relation",
                "type": "has_part",
                "attrs": {"edge_id": "HP1", "epistemic_level": "tbox_class", "quantifier": "some"},
                "roles": {"whole": "Face", "part": "Skin"},
            }
        ),
        DeltaRecord.from_dict({"id": "c_face", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Face"}}),
        DeltaRecord.from_dict({"id": "c_skin", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Skin"}}),
    ]
    # Note: in separate batches, rel_a arrives first, Face/Skin arrive second
    ro_store = SQLiteTriageStore(tmp_path / "ro.sqlite", read_only=True)
    ro_gate = DeltaGate(bundle, store=ro_store, read_only=True)
    try:
        v1 = ro_gate.validate_batch(DeltaBatch("b1", [records[0]]))
        v2 = ro_gate.validate_batch(DeltaBatch("b2", records[1:]))
        assert len(v1.deferred) == 1
        assert v2.replayed_verdicts == []
        assert ro_store.counts()["deferred"] == 1
    finally:
        ro_store.close()

    # Counter-proof WITHOUT read_only: rel_a auto-replays and becomes ACCEPT!
    rw_store = SQLiteTriageStore(tmp_path / "rw.sqlite")
    rw_gate = DeltaGate(bundle, store=rw_store, read_only=False)
    try:
        rw_gate.validate_batch(DeltaBatch("b1", [records[0]]))
        v2_rw = rw_gate.validate_batch(DeltaBatch("b2", records[1:]))
        assert len(v2_rw.replayed_verdicts) == 1
        assert v2_rw.replayed_verdicts[0].disposition is TriageDisposition.ACCEPT
        assert rw_store.counts()["deferred"] == 0
    finally:
        rw_store.close()


def test_p0_1_readonly_preserves_sqlite_sha256_and_idempotency(tmp_path: Path) -> None:
    bundle = _clone(BIO_BUNDLE_PATH)
    db_path = tmp_path / "state.sqlite"
    seed_stream = tmp_path / "seed.jsonl"
    seed_stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW1", "label": "P1"}}),
                json.dumps({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW2", "label": "P2"}}),
                json.dumps({"id": "e1", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E1"}, "roles": {"part": "PW1", "whole": "PW2"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    # Seed persistent DB once
    s_rw = SQLiteTriageStore(db_path)
    run_graph_validation(bundle, seed_stream, store=s_rw)
    s_rw.close()

    # Run 4: SHA-256 of SQLite MUST stay bit-identical after --read-only (both single & workers=4!)
    run_stream = tmp_path / "run.jsonl"
    run_stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "p3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW3", "label": "P3"}}),
                json.dumps({"id": "e2", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E2"}, "roles": {"part": "PW2", "whole": "PW3"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    sha_before = _sha256(db_path)
    out1 = tmp_path / "r1.json"
    out2 = tmp_path / "r2.json"
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(run_stream), "--triage-db", str(db_path), "--read-only", "--format", "json", "--json-output", str(out1), "--quiet"]) in (0, 1)
    assert _sha256(db_path) == sha_before
    # Run 5: Two consecutive --read-only runs produce identical counts!
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(run_stream), "--triage-db", str(db_path), "--read-only", "--format", "json", "--json-output", str(out2), "--quiet"]) in (0, 1)
    assert _sha256(db_path) == sha_before
    assert json.loads(out1.read_text())["counts"] == json.loads(out2.read_text())["counts"]

    # Parallel shards SHA-256 check
    p_base = tmp_path / "par.sqlite"
    p_shards = p_base.with_suffix(".shards")
    pg1 = PartitionedDeltaGate(bundle, workers=2, triage_dir=p_shards, read_only=False)
    pg1.validate_batch(DeltaBatch("init", [DeltaRecord.from_dict({"id": "px", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PWX", "label": "X"}})]))
    pg1.close()
    shard_shas = {f.name: _sha256(f) for f in sorted(p_shards.glob("*.sqlite"))}
    assert shard_shas
    pg2 = PartitionedDeltaGate(bundle, workers=2, triage_dir=p_shards, read_only=True)
    pg2.validate_batch(DeltaBatch("ro", [DeltaRecord.from_dict({"id": "py", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PWY", "label": "Y"}})]))
    pg2.close()
    for fname, old_sha in shard_shas.items():
        assert _sha256(p_shards / fname) == old_sha


def test_p0_1_readonly_open_wal_sees_all_rows_and_preserves_sha256(tmp_path: Path) -> None:
    import sqlite3

    bundle = _clone(BIO_BUNDLE_PATH)
    db_path = tmp_path / "open_wal.sqlite"
    wal_path = Path(f"{db_path}-wal")

    # 1. Seed base state into main DB and checkpoint so main file has P1, P2, (P1 -> P2)
    writer = SQLiteTriageStore(db_path)
    try:
        assert writer._conn is not None
        seed_gate = DeltaGate(bundle, store=writer)
        seed_gate.validate_batch(
            DeltaBatch(
                "wal_base",
                [
                    DeltaRecord.from_dict({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P1", "label": "P1"}}),
                    DeltaRecord.from_dict({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P2", "label": "P2"}}),
                    DeltaRecord.from_dict({"id": "e12", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E12"}, "roles": {"part": "P1", "whole": "P2"}}),
                ],
            )
        )
        writer._conn.commit()
        writer._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        writer._conn.execute("PRAGMA wal_autocheckpoint=0;")

        # 2. Insert NEW rows while keeping writer OPEN so they exist ONLY in -wal!
        seed_gate.validate_batch(
            DeltaBatch(
                "wal_only",
                [
                    DeltaRecord.from_dict({"id": "p3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "WAL_ONLY_NODE", "label": "WAL only"}}),
                    DeltaRecord.from_dict({"id": "e23", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E23"}, "roles": {"part": "P2", "whole": "WAL_ONLY_NODE"}}),
                ],
            )
        )
        assert wal_path.exists() and wal_path.stat().st_size > 0

        # Counter-proof: raw mode=ro&immutable=1 silently misses WAL_ONLY_NODE!
        imm_conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro&immutable=1", uri=True)
        try:
            imm_keys = {r[0] for r in imm_conn.execute("SELECT key_val FROM known_keys").fetchall()}
        finally:
            imm_conn.close()
        assert "P1" in imm_keys
        assert "WAL_ONLY_NODE" not in imm_keys

        # Snapshot exact SHA-256 of BOTH main file and -wal sidecar
        sha_db_before = _sha256(db_path)
        sha_wal_before = _sha256(wal_path)

        # 3. Direct API read_only=True MUST see WAL_ONLY_NODE and the WAL-only DAG edge (P2 -> WAL_ONLY_NODE)
        ro_store = SQLiteTriageStore(db_path, read_only=True)
        ro_gate = DeltaGate(bundle, store=ro_store, read_only=True)
        try:
            v = ro_gate.validate_batch(
                DeltaBatch(
                    "ro_check",
                    [
                        DeltaRecord.from_dict({"id": "p4", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P4", "label": "P4"}}),
                        # References WAL_ONLY_NODE -> MUST be ACCEPT (not DEFER!)
                        DeltaRecord.from_dict({"id": "e_wal_ref", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_WAL_REF"}, "roles": {"part": "WAL_ONLY_NODE", "whole": "P4"}}),
                        # Closes P1 -> P2 -> WAL_ONLY_NODE -> P1 -> MUST be REJECT dag_cycle_violation!
                        DeltaRecord.from_dict({"id": "e_wal_cyc", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_WAL_CYC"}, "roles": {"part": "WAL_ONLY_NODE", "whole": "P1"}}),
                    ],
                )
            )
            acc_ids = {t.record.record_id for t in v.accepted}
            rej_map = {t.record.record_id: t for t in v.rejected}
            assert "e_wal_ref" in acc_ids
            assert not v.deferred
            assert rej_map["e_wal_cyc"].reason_code == "dag_cycle_violation"
        finally:
            ro_store.close()

        assert _sha256(db_path) == sha_db_before
        assert _sha256(wal_path) == sha_wal_before

        # 4. CLI --read-only against the same open-WAL DB MUST also see all rows and preserve BOTH SHA-256s
        probe_jsonl = tmp_path / "open_wal_probe.jsonl"
        probe_jsonl.write_text(
            "\n".join(
                [
                    json.dumps({"id": "p5", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P5", "label": "P5"}}),
                    json.dumps({"id": "e_cli_ref", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_CLI_REF"}, "roles": {"part": "WAL_ONLY_NODE", "whole": "P5"}}),
                    json.dumps({"id": "e_cli_cyc", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_CLI_CYC"}, "roles": {"part": "WAL_ONLY_NODE", "whole": "P1"}}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        out_json = tmp_path / "open_wal_report.json"
        rc = tgv_main(
            [
                "--policy-bundle",
                str(BIO_BUNDLE_PATH),
                "--ingest-jsonl",
                str(probe_jsonl),
                "--triage-db",
                str(db_path),
                "--read-only",
                "--format",
                "json",
                "--json-output",
                str(out_json),
                "--quiet",
            ]
        )
        assert rc == 1  # rejected due to dag_cycle_violation
        counts = json.loads(out_json.read_text(encoding="utf-8"))["counts"]
        assert counts["accepted"] == 2
        assert counts["deferred"] == 0
        assert counts["rejected"] == 1
        assert _sha256(db_path) == sha_db_before
        assert _sha256(wal_path) == sha_wal_before
    finally:
        writer.close()


# -------------------- P0-2: Complete Fail-Fast Guard Checks --------------------


def test_p0_2_fail_fast_all_traps_roles_irreflexive_and_projection() -> None:
    # Missing polarity_attr with negative_relations active
    b_pol = _clone(TRAP_BUNDLE_PATH)
    b_pol.types.pop("polarity", None)
    b_pol.owl_import_guards.pop("polarity_attr", None)
    with pytest.raises(ValueError, match="trap 5"):
        DeltaGate(b_pol)

    # Missing provenance_op_attr with transitive_relations active
    b_pv = _clone(TRAP_BUNDLE_PATH)
    b_pv.types.pop("provenance_op", None)
    b_pv.owl_import_guards.pop("provenance_op_attr", None)
    with pytest.raises(ValueError, match="trap 4"):
        DeltaGate(b_pv)

    # Missing ontological_kind_attr with punned_uris active
    b_ok = _clone(TRAP_BUNDLE_PATH)
    b_ok.types.pop("ontological_kind", None)
    b_ok.owl_import_guards.pop("ontological_kind_attr", None)
    with pytest.raises(ValueError, match="trap 2"):
        DeltaGate(b_ok)

    # Attribute exists in schema & owns, but NOT in attribute_projection
    b_proj = _clone(TRAP_BUNDLE_PATH)
    b_proj.attribute_projection["categorical"] = [a for a in b_proj.attribute_projection["categorical"] if a != "polarity"]
    with pytest.raises(ValueError, match="not projected"):
        DeltaGate(b_proj)

    # Invalid default role on part_of_relation
    b_role = _clone(TRAP_BUNDLE_PATH)
    b_role.owl_import_guards["part_role"] = "nonexistent_role"
    with pytest.raises(ValueError, match="default role 'nonexistent_role'"):
        DeltaGate(b_role)

    # irreflexive vs allow_reflexive conflict
    b_conf = _clone(TRAP_BUNDLE_PATH)
    b_conf.rbox_rules["irreflexive_relations"] = [{"id": "irr_po", "relation": "part_of", "roles": ["part", "whole"]}]
    b_conf.owl_import_guards["allow_reflexive_relations"] = ["part_of"]
    with pytest.raises(ValueError, match="both irreflexive and allow_reflexive"):
        DeltaGate(b_conf)


# -------------------- P0-3: Strict Fail-Closed Census --------------------


def test_p0_3_strict_census_missing_annotated_and_unrecognized() -> None:
    # 1. Missing / null census -> ValueError
    b_null = _clone(TRAP_BUNDLE_PATH)
    b_null.owl_import_guards["strict_unknown_owl_forms"] = True
    b_null.owl_import_guards["owl_axiom_census"] = None
    with pytest.raises(ValueError, match="census missing"):
        DeltaGate(b_null)

    # 2. annotated_axioms > 0 without allowlist -> ValueError; with allowlist -> OK
    b_ann = _clone(TRAP_BUNDLE_PATH)
    b_ann.owl_import_guards["strict_unknown_owl_forms"] = True
    b_ann.owl_import_guards["owl_axiom_census"]["annotated_axioms"] = 1
    with pytest.raises(ValueError, match="annotated_axioms"):
        DeltaGate(b_ann)
    b_ann.owl_import_guards["allowed_owl_forms"] = ["annotated_axioms"]
    DeltaGate(b_ann)  # passes!

    # 3. unrecognized_owl_elements > 0 -> ALWAYS ValueError even when allowlisted!
    b_unrec = _clone(TRAP_BUNDLE_PATH)
    b_unrec.owl_import_guards["strict_unknown_owl_forms"] = True
    b_unrec.owl_import_guards["allowed_owl_forms"] = ["unrecognized_owl_elements"]
    b_unrec.owl_import_guards["owl_axiom_census"]["unrecognized_owl_elements"] = 1
    b_unrec.owl_import_guards["owl_axiom_census_unrecognized"] = {"fooBar": 1}
    with pytest.raises(ValueError, match="unrecognized OWL elements"):
        DeltaGate(b_unrec)


# -------------------- P0-4 & P0-5: forbidden_values & asp_rules --------------------


def test_p0_4_forbidden_values_and_p0_5_asp_string_literal(tmp_path: Path) -> None:
    b = _clone(TRAP_BUNDLE_PATH)
    b.rbox_rules["forbidden_values"] = [
        {
            "id": "no_ui_nav",
            "owner": "has_part",
            "attr": "provenance_op",
            "values": ["ui_nav"],
            "disposition": "REJECT",
            "message": "UI navigation edge forbidden in reasoning store.",
        }
    ]
    store = SQLiteTriageStore(tmp_path / "fv.sqlite")
    gate = DeltaGate(b, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "fv1",
                [
                    DeltaRecord.from_dict({"id": "c1", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "A"}}),
                    DeltaRecord.from_dict({"id": "c2", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "B"}}),
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_ui",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "E1", "epistemic_level": "abox_instance", "quantifier": "some", "provenance_op": "ui_nav"},
                            "roles": {"whole": "A", "part": "B"},
                        }
                    ),
                ],
            )
        )
        assert [t.record.record_id for t in v.rejected] == ["hp_ui"]
        assert v.rejected[0].reason_code == "forbidden_value_violation"
        assert v.rejected[0].rule_id == "no_ui_nav"
        assert v.rejected[0].detail == "UI navigation edge forbidden in reasoning store."
    finally:
        store.close()

    # P0-5: asp_rules with string literal in integer-interned predicate
    b_asp = _clone(TRAP_BUNDLE_PATH)
    b_asp.rbox_rules["asp_rules"] = 'gate_reject(b, "r", R, R) :- b_attr(b, R, "polarity", "negative").'
    with pytest.raises(ValueError, match="string literal"):
        DeltaGate(b_asp)


# -------------------- P1: t3/t4 key conflict, player_types, DAG rule id, parallel export --------------------


def test_p1_key_payload_conflict_player_types_and_dag_rule_id(tmp_path: Path) -> None:
    b = _clone(BIO_BUNDLE_PATH)
    b.rbox_rules["acyclic_relations"][0]["id"] = "custom_pw_dag_rule"
    store = SQLiteTriageStore(tmp_path / "p1.sqlite")
    gate = DeltaGate(b, store=store)
    try:
        # player_types hint on missing keys MUST still DEFER!
        v_def = gate.validate_batch(
            DeltaBatch(
                "def_pt",
                [
                    DeltaRecord.from_dict(
                        {
                            "id": "r_hinted",
                            "kind": "relation",
                            "type": "pathway_part_of",
                            "attrs": {"edge_id": "EH1"},
                            "roles": {"part": "MISSING_1", "whole": "MISSING_2"},
                            "player_types": {"MISSING_1": "pathway", "MISSING_2": "pathway"},
                        }
                    )
                ],
            )
        )
        assert [t.record.record_id for t in v_def.deferred] == ["r_hinted"]

        # t3 exact duplicate -> ACCEPT (idempotent); t4 same @key with different player -> REJECT key_payload_conflict!
        v_k = gate.validate_batch(
            DeltaBatch(
                "key_chk",
                [
                    DeltaRecord.from_dict({"id": "pw1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW1", "label": "P1"}}),
                    DeltaRecord.from_dict({"id": "pw2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW2", "label": "P2"}}),
                    DeltaRecord.from_dict({"id": "pw3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW3", "label": "P3"}}),
                    DeltaRecord.from_dict({"id": "e1", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_SAME"}, "roles": {"part": "PW1", "whole": "PW2"}}),
                    DeltaRecord.from_dict({"id": "e1_copy", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_SAME"}, "roles": {"part": "PW1", "whole": "PW2"}}),
                    DeltaRecord.from_dict({"id": "e1_conflict", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_SAME"}, "roles": {"part": "PW1", "whole": "PW3"}}),
                    DeltaRecord.from_dict({"id": "e_cyc", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E_CYC"}, "roles": {"part": "PW2", "whole": "PW1"}}),
                ],
            )
        )
        acc_ids = [t.record.record_id for t in v_k.accepted]
        assert "e1" in acc_ids and "e1_copy" in acc_ids
        rej_map = {t.record.record_id: t for t in v_k.rejected}
        assert rej_map["e1_conflict"].reason_code == "key_payload_conflict"
        assert rej_map["e_cyc"].reason_code == "dag_cycle_violation"
        assert rej_map["e_cyc"].rule_id == "custom_pw_dag_rule"
    finally:
        store.close()


def test_p1_parallel_export_and_multi_batch_accumulation(tmp_path: Path) -> None:
    stream = tmp_path / "par_stream.jsonl"
    stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "d1", "kind": "entity", "type": "drug", "attrs": {"entity_id": "D1", "label": "D1"}}),
                json.dumps({"id": "c1", "kind": "entity", "type": "condition", "attrs": {"entity_id": "C1", "label": "C1"}}),
                json.dumps({"id": "g1", "kind": "relation", "type": "treats", "attrs": {"edge_id": "T1", "population": "neonatal", "evidence_grade": "low"}, "roles": {"agent": "D1", "target": "C1"}}),
                json.dumps({"id": "g2", "kind": "relation", "type": "treats", "attrs": {"edge_id": "T2", "population": "adult", "evidence_grade": "low"}, "roles": {"agent": "D1", "target": "C1"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    exp = tmp_path / "par_out"
    rep_json = tmp_path / "par_rep.json"
    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            "2",
            "--batch-size",
            "2",
            "--export-dir",
            str(exp),
            "--format",
            "json",
            "--json-output",
            str(rep_json),
            "--quiet",
        ]
    )
    assert rc == 0
    assert (exp / "proposed_schema_patch.tql").exists()
    data = json.loads(rep_json.read_text(encoding="utf-8"))
    # Proposal from batch 2 MUST still be preserved (not cleared by later batch!)
    assert data["counts"]["schema_gap_proposals"] == 1


# -------------------- Packages 1–3: Orphan WAL, w=1->w=4 seed, StreamingIssueStats, OWL Neighbor Index --------------------


def test_orphan_wal_without_shm_creates_no_files_and_reads_all_rows(tmp_path: Path) -> None:
    import shutil
    import sqlite3

    bundle = _clone(BIO_BUNDLE_PATH)
    orig_db = tmp_path / "orig.sqlite"
    orig_wal = Path(f"{orig_db}-wal")

    writer = SQLiteTriageStore(orig_db)
    try:
        assert writer._conn is not None
        g = DeltaGate(bundle, store=writer)
        g.validate_batch(
            DeltaBatch(
                "b0",
                [DeltaRecord.from_dict({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P1", "label": "P1"}})],
            )
        )
        writer._conn.commit()
        writer._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        writer._conn.execute("PRAGMA wal_autocheckpoint=0;")
        g.validate_batch(
            DeltaBatch(
                "b1",
                [DeltaRecord.from_dict({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "ORPHAN_WAL_NODE", "label": "P2"}})],
            )
        )
        assert orig_wal.exists() and orig_wal.stat().st_size > 0
        # Copy ONLY .sqlite + .sqlite-wal (NO -shm!) into a clean subdir
        orphan_dir = tmp_path / "orphan_dir"
        orphan_dir.mkdir()
        orphan_db = orphan_dir / "state.sqlite"
        orphan_wal = Path(f"{orphan_db}-wal")
        orphan_shm = Path(f"{orphan_db}-shm")
        shutil.copy2(orig_db, orphan_db)
        shutil.copy2(orig_wal, orphan_wal)
    finally:
        writer.close()

    assert not orphan_shm.exists()
    sha_db = _sha256(orphan_db)
    sha_wal = _sha256(orphan_wal)

    ro = SQLiteTriageStore(orphan_db, read_only=True)
    try:
        found = ro.has_known_keys(["P1", "ORPHAN_WAL_NODE"])
        assert found == {"P1": "pathway", "ORPHAN_WAL_NODE": "pathway"}
    finally:
        ro.close()

    # Zero side-effect guarantee: NO -shm created, bit-identical .sqlite and .sqlite-wal!
    assert not orphan_shm.exists()
    assert _sha256(orphan_db) == sha_db
    assert _sha256(orphan_wal) == sha_wal


def test_single_file_triage_db_hydrates_parallel_workers(tmp_path: Path) -> None:
    db_path = tmp_path / "single.sqlite"
    ent_stream = tmp_path / "ents.jsonl"
    ent_stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW1", "label": "P1"}}),
                json.dumps({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW2", "label": "P2"}}),
                json.dumps({"id": "p3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW3", "label": "P3"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    # 1. Seed entities with w=1 into single-file SQLite DB
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(ent_stream), "--triage-db", str(db_path), "--workers", "1", "--quiet"]) == 0
    sha_single = _sha256(db_path)

    # 2. Validate relations referencing those entities with w=4 --read-only
    rel_stream = tmp_path / "rels.jsonl"
    rel_stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "e1", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E1"}, "roles": {"part": "PW1", "whole": "PW2"}}),
                json.dumps({"id": "e2", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E2"}, "roles": {"part": "PW2", "whole": "PW3"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    rep_ro = tmp_path / "rep_ro.json"
    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(rel_stream),
            "--triage-db",
            str(db_path),
            "--workers",
            "4",
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(rep_ro),
            "--quiet",
        ]
    )
    assert rc == 0
    cnts = json.loads(rep_ro.read_text(encoding="utf-8"))["counts"]
    assert cnts["accepted"] == 2
    assert cnts["deferred"] == 0
    assert _sha256(db_path) == sha_single


def test_streaming_issue_stats_and_owl_guard_persistence_across_restart(tmp_path: Path) -> None:
    # 1. StreamingIssueStats produces exact playbook counts & samples for thousands of REJECTs (both w=1 and w=2!)
    bad_stream = tmp_path / "bad_2k.jsonl"
    with bad_stream.open("w", encoding="utf-8") as fh:
        for i in range(2500):
            fh.write(json.dumps({"id": f"bad_{i}", "kind": "entity", "type": "pathway", "attrs": {"entity_id": f"PW{i}"}}) + "\n")
    r_w1 = tmp_path / "rw1.json"
    r_w2 = tmp_path / "rw2.json"
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(bad_stream), "--workers", "1", "--batch-size", "500", "--format", "json", "--json-output", str(r_w1), "--quiet"]) == 1
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(bad_stream), "--workers", "2", "--batch-size", "500", "--format", "json", "--json-output", str(r_w2), "--quiet"]) == 1
    d1 = json.loads(r_w1.read_text(encoding="utf-8"))
    d2 = json.loads(r_w2.read_text(encoding="utf-8"))
    assert d1["counts"]["rejected"] == 2500
    assert d2["counts"]["rejected"] == 2500
    pb1 = {it["code"]: it for it in d1["resolution_playbook"]}
    pb2 = {it["code"]: it for it in d2["resolution_playbook"]}
    assert pb1["missing_mandatory_attribute"]["affected_count"] == 2500
    assert pb2["missing_mandatory_attribute"]["affected_count"] == 2500
    assert len(pb1["missing_mandatory_attribute"]["sample_record_ids"]) == 5
    assert len(pb2["missing_mandatory_attribute"]["sample_record_ids"]) == 5

    # 2. OWL guard edges persist in SQLite across restart (Trap 1 caught across sessions!)
    owl_db = tmp_path / "owl_hist.sqlite"
    bundle = _clone(TRAP_BUNDLE_PATH)
    s1 = SQLiteTriageStore(owl_db)
    g1 = DeltaGate(bundle, store=s1)
    v_seed = g1.validate_batch(
        DeltaBatch(
            "s1",
            [
                DeltaRecord.from_dict({"id": "c_face", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Face", "label": "Face", "ontological_kind": "class_concept"}}),
                DeltaRecord.from_dict({"id": "c_skin", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Skin", "label": "Skin", "ontological_kind": "class_concept"}}),
                DeltaRecord.from_dict({"id": "hp1", "kind": "relation", "type": "has_part", "attrs": {"edge_id": "HP1", "epistemic_level": "tbox_class", "quantifier": "some"}, "roles": {"whole": "Face", "part": "Skin"}}),
            ],
        )
    )
    assert len(v_seed.accepted) == 3
    s1.close()

    # Restart against same SQLite DB -> inverted part_of(Skin, Face) MUST still be caught via indexed owl_guard_edges!
    s2 = SQLiteTriageStore(owl_db)
    g2 = DeltaGate(bundle, store=s2)
    try:
        v = g2.validate_batch(
            DeltaBatch(
                "s2",
                [
                    DeltaRecord.from_dict({"id": "po_inv", "kind": "relation", "type": "part_of", "attrs": {"edge_id": "PO_INV", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "asserted"}, "roles": {"part": "Skin", "whole": "Face"}}),
                ],
            )
        )
        assert [t.record.record_id for t in v.quarantined] == ["po_inv"]
        assert v.quarantined[0].reason_code == "suspected_existential_inversion"
    finally:
        s2.close()


# -------------------- Independent Audit Points 1, 2, 3, 4, 6, 8, 9, 11 --------------------


def test_audit_point1_readonly_open_wal_leaves_shm_byte_identical(tmp_path: Path) -> None:
    bundle = _clone(BIO_BUNDLE_PATH)
    db_path = tmp_path / "open_shm.sqlite"
    wal_path = Path(f"{db_path}-wal")
    shm_path = Path(f"{db_path}-shm")

    writer = SQLiteTriageStore(db_path)
    try:
        assert writer._conn is not None
        g = DeltaGate(bundle, store=writer)
        g.validate_batch(
            DeltaBatch("s0", [DeltaRecord.from_dict({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P1", "label": "P1"}})])
        )
        writer._conn.commit()
        writer._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        writer._conn.execute("PRAGMA wal_autocheckpoint=0;")
        g.validate_batch(
            DeltaBatch("s1", [DeltaRecord.from_dict({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "WAL_SHM_NODE", "label": "P2"}})])
        )
        assert wal_path.exists() and wal_path.stat().st_size > 0
        assert shm_path.exists()
        sha_db_before = _sha256(db_path)
        sha_wal_before = _sha256(wal_path)
        shm_stat_before = (shm_path.stat().st_size, shm_path.stat().st_mtime_ns)

        probe = tmp_path / "p.jsonl"
        probe.write_text(json.dumps({"id": "p3", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P3", "label": "P3"}}) + "\n", encoding="utf-8")
        for w in (1, 4):
            assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(probe), "--triage-db", str(db_path), "--workers", str(w), "--read-only", "--quiet"]) == 0
            assert _sha256(db_path) == sha_db_before, f"{db_path.name} mutated with workers={w}!"
            assert _sha256(wal_path) == sha_wal_before, f"{wal_path.name} mutated with workers={w}!"
            assert (shm_path.stat().st_size, shm_path.stat().st_mtime_ns) == shm_stat_before, f"{shm_path.name} touched with workers={w}!"
    finally:
        writer.close()

    # Also test a closed DB directory containing .sqlite + non-empty -wal + pre-existing -shm (exact SHA-256 on ALL 3 files!)
    snap_dir = tmp_path / "all3"
    snap_dir.mkdir()
    w2 = SQLiteTriageStore(snap_dir / "state.sqlite")
    assert w2._conn is not None
    DeltaGate(bundle, store=w2).validate_batch(
        DeltaBatch("s0", [DeltaRecord.from_dict({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "P1", "label": "P1"}})])
    )
    w2._conn.commit()
    w2._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    w2._conn.execute("PRAGMA wal_autocheckpoint=0;")
    DeltaGate(bundle, store=w2).validate_batch(
        DeltaBatch("s1", [DeltaRecord.from_dict({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "SHM_3FILE_NODE", "label": "P2"}})])
    )
    # Copy .sqlite + .sqlite-wal before closing writer, then place a pre-existing -shm marker file
    import shutil

    ro_dir = tmp_path / "ro3"
    ro_dir.mkdir()
    ro_db = ro_dir / "state.sqlite"
    ro_wal = Path(f"{ro_db}-wal")
    ro_shm = Path(f"{ro_db}-shm")
    shutil.copy2(snap_dir / "state.sqlite", ro_db)
    shutil.copy2(snap_dir / "state.sqlite-wal", ro_wal)
    ro_shm.write_bytes(b"\x00" * 32768)
    w2.close()
    shas3 = {p.name: _sha256(p) for p in (ro_db, ro_wal, ro_shm)}
    for w in (1, 4, 8):
        assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(probe), "--triage-db", str(ro_db), "--workers", str(w), "--read-only", "--quiet"]) == 0
        for p in (ro_db, ro_wal, ro_shm):
            assert _sha256(p) == shas3[p.name], f"{p.name} mutated with workers={w}!"
    ro_check = SQLiteTriageStore(ro_db, read_only=True)
    assert "SHM_3FILE_NODE" in ro_check.has_known_keys(["SHM_3FILE_NODE"])
    ro_check.close()


@pytest.mark.parametrize("workers", [1, 4, 8])
@pytest.mark.parametrize("empty_input", [True, False])
def test_audit_point2_parallel_fail_fast_all_workers(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    workers: int,
    empty_input: bool,
) -> None:
    bad_bundle = _clone(TRAP_BUNDLE_PATH)
    bad_bundle.types.pop("polarity", None)
    bad_bundle.owl_import_guards.pop("polarity_attr", None)
    bp = tmp_path / "bad_bundle.json"
    bp.write_text(json.dumps(bad_bundle.to_dict()), encoding="utf-8")
    stream = tmp_path / ("empty.jsonl" if empty_input else "one.jsonl")
    stream.write_text(
        ""
        if empty_input
        else '{"id":"c1","kind":"entity","type":"ontology_concept","attrs":{"concept_id":"A"}}\n',
        encoding="utf-8",
    )

    rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(stream), "--workers", str(workers), "--quiet"])
    assert rc == 2
    err = capsys.readouterr().err.strip()
    assert "trap 5" in err and "polarity" in err


def test_audit_point2_fail_fast_identical_message_across_workers(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bad_bundle = _clone(TRAP_BUNDLE_PATH)
    bad_bundle.types.pop("polarity", None)
    bad_bundle.owl_import_guards.pop("polarity_attr", None)
    bp = tmp_path / "bad_bundle.json"
    bp.write_text(json.dumps(bad_bundle.to_dict()), encoding="utf-8")
    empty = tmp_path / "empty.jsonl"
    empty.write_text("", encoding="utf-8")

    msgs = []
    for w in (1, 4, 8):
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(empty), "--workers", str(w), "--quiet"])
        assert rc == 2
        msgs.append(capsys.readouterr().err.strip())
    assert msgs[0] == msgs[1] == msgs[2]


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_audit_point3_parallel_replay_and_deferred_counts(tmp_path: Path, workers: int) -> None:
    r1 = tmp_path / "r1.jsonl"
    r1.write_text(
        "\n".join(
            [
                json.dumps({"id": "p1", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW1", "label": "P1"}}),
                json.dumps({"id": "e12", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "E12"}, "roles": {"part": "PW1", "whole": "PW2"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    r2 = tmp_path / "r2.jsonl"
    r2.write_text(json.dumps({"id": "p2", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PW2", "label": "P2"}}) + "\n", encoding="utf-8")

    db = tmp_path / f"rep_w{workers}.sqlite"
    o1 = tmp_path / f"o1_w{workers}.json"
    o2 = tmp_path / f"o2_w{workers}.json"
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(r1), "--triage-db", str(db), "--workers", str(workers), "--format", "json", "--json-output", str(o1), "--quiet"]) == 0
    assert tgv_main(["--policy-bundle", str(BIO_BUNDLE_PATH), "--ingest-jsonl", str(r2), "--triage-db", str(db), "--workers", str(workers), "--format", "json", "--json-output", str(o2), "--quiet"]) == 0
    c1 = json.loads(o1.read_text(encoding="utf-8"))["counts"]
    c2 = json.loads(o2.read_text(encoding="utf-8"))["counts"]
    assert c1["accepted"] == 1
    assert c1["deferred"] == 1
    assert c1["replayed"] == 0
    assert c2["accepted"] == 2
    assert c2["deferred"] == 0
    assert c2["replayed"] == 1


def test_audit_point4_incomplete_census_fails_fast() -> None:
    b_empty = _clone(TRAP_BUNDLE_PATH)
    b_empty.owl_import_guards["strict_unknown_owl_forms"] = True
    b_empty.owl_import_guards["owl_axiom_census"] = {}
    with pytest.raises(ValueError, match="incomplete census"):
        DeltaGate(b_empty)

    b_no_unrec = _clone(TRAP_BUNDLE_PATH)
    b_no_unrec.owl_import_guards["strict_unknown_owl_forms"] = True
    b_no_unrec.owl_import_guards["owl_axiom_census"].pop("unrecognized_owl_elements", None)
    with pytest.raises(ValueError, match="unrecognized_owl_elements"):
        DeltaGate(b_no_unrec)


def test_audit_point6_forbidden_values_invalid_config_fails_fast() -> None:
    for bad_rule in (
        {"id": "bo", "owner": "unknown_type", "attr": "provenance_op", "values": ["x"]},
        {"id": "ba", "owner": "has_part", "attr": "unknown_attr", "values": ["x"]},
        {"id": "ev", "owner": "has_part", "attr": "provenance_op", "values": []},
    ):
        b_fv = _clone(TRAP_BUNDLE_PATH)
        b_fv.rbox_rules["forbidden_values"] = [bad_rule]
        with pytest.raises(ValueError, match="forbidden_values"):
            DeltaGate(b_fv)


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_audit_point8_deterministic_cycle_rejection(tmp_path: Path, workers: int) -> None:
    b_bio = _clone(BIO_BUNDLE_PATH)
    raw_recs = [
        {"id": "pw_a", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PA", "label": "A"}},
        {"id": "pw_b", "kind": "entity", "type": "pathway", "attrs": {"entity_id": "PB", "label": "B"}},
        {"id": "e_first", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "EF"}, "roles": {"part": "PA", "whole": "PB"}},
        {"id": "e_second", "kind": "relation", "type": "pathway_part_of", "attrs": {"edge_id": "ES"}, "roles": {"part": "PB", "whole": "PA"}},
    ]
    recs = [DeltaRecord.from_dict(r) for r in raw_recs]
    if workers == 1:
        v = DeltaGate(b_bio).validate_batch(DeltaBatch("det", recs))
    else:
        pg = PartitionedDeltaGate(b_bio, workers=workers)
        try:
            v = pg.validate_batch(DeltaBatch("det", recs))
        finally:
            pg.close()
    assert [t.record.record_id for t in v.rejected] == ["e_second"]
    assert v.rejected[0].reason_code == "dag_cycle_violation"
    assert v.rejected[0].rule_id is not None

    stream = tmp_path / f"cyc_w{workers}.jsonl"
    stream.write_text("\n".join(json.dumps(r) for r in raw_recs) + "\n", encoding="utf-8")
    out_j = tmp_path / f"cyc_w{workers}.json"
    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--format",
            "json",
            "--json-output",
            str(out_j),
            "--quiet",
        ]
    )
    assert rc == 1
    rep = json.loads(out_j.read_text(encoding="utf-8"))
    assert rep["counts"]["rejected"] == 1
    pb = {it["code"]: it for it in rep["resolution_playbook"]}
    assert pb["dag_cycle_violation"]["sample_record_ids"] == ["e_second"]


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_audit_point9_mus_error_zero_rejects_exits_1(tmp_path: Path, workers: int) -> None:
    import os
    import subprocess
    import sys

    # Inject a deterministic SubsetComputer.mus failure via sitecustomize in subprocesses
    # (applies cleanly to both main process and spawned worker processes) while keeping
    # real clingo, real AssumptionPreprocessor, and real TGV CLI end-to-end execution.
    hook_dir = tmp_path / "mus_hook"
    hook_dir.mkdir()
    (hook_dir / "sitecustomize.py").write_text(
        "from clingexplaid.unsat import SubsetComputer\n"
        "def _boom(self, *args, **kwargs):\n"
        "    raise RuntimeError('injected_mus_failure')\n"
        "SubsetComputer.mus = _boom\n",
        encoding="utf-8",
    )

    stream = tmp_path / f"q_w{workers}.jsonl"
    stream.write_text(
        "\n".join(
            [
                json.dumps({"id": "d1", "kind": "entity", "type": "drug", "attrs": {"entity_id": "DRUG_01", "label": "D1"}}),
                json.dumps({"id": "c1", "kind": "entity", "type": "condition", "attrs": {"entity_id": "COND_01", "label": "C1"}}),
                json.dumps({"id": "t1", "kind": "relation", "type": "treats", "attrs": {"edge_id": "T1", "population": "adult", "evidence_grade": "high"}, "roles": {"agent": "DRUG_01", "target": "COND_01"}}),
                json.dumps({"id": "ci1", "kind": "relation", "type": "contraindicated_in", "attrs": {"edge_id": "CI1", "population": "adult", "evidence_grade": "high"}, "roles": {"agent": "DRUG_01", "target": "COND_01"}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    out_j = tmp_path / f"mus_w{workers}.json"
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{hook_dir}{os.pathsep}{ROOT / 'src'}"
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "typedb_graph_validator.cli",
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(out_j),
            "--quiet",
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 1, f"expected exit 1, got {proc.returncode}; stderr={proc.stderr}"
    rep = json.loads(out_j.read_text(encoding="utf-8"))
    assert rep["overall_status"] == "FAIL"
    assert rep["counts"]["rejected"] == 0
    assert rep["counts"]["quarantined"] >= 1
    mus_errs = rep["stats"].get("mus_errors") or []
    assert len(mus_errs) >= 1 and any("injected_mus_failure" in e for e in mus_errs)


@pytest.mark.parametrize("workers", [1, 4])
def test_readonly_retain_records_false_matches_full_report_and_exit_code(tmp_path: Path, workers: int) -> None:
    stream = ROOT / "examples" / "biomedical_clinical" / "ingest_stream.jsonl"
    out_no_exp = tmp_path / f"ro_noexp_w{workers}.json"
    out_with_exp = tmp_path / f"ro_exp_w{workers}.json"
    exp_dir = tmp_path / f"exp_w{workers}"

    rc_no_exp = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(out_no_exp),
            "--quiet",
        ]
    )
    rc_with_exp = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--export-dir",
            str(exp_dir),
            "--format",
            "json",
            "--json-output",
            str(out_with_exp),
            "--quiet",
        ]
    )
    d_no_exp = json.loads(out_no_exp.read_text(encoding="utf-8"))
    d_with_exp = json.loads(out_with_exp.read_text(encoding="utf-8"))
    assert rc_no_exp == rc_with_exp
    assert d_no_exp["overall_status"] == d_with_exp["overall_status"]
    assert d_no_exp["counts"] == d_with_exp["counts"]
    assert d_no_exp["top_blocking_dependencies"] == d_with_exp["top_blocking_dependencies"]
    assert d_no_exp["schema_gap_proposals"] == d_with_exp["schema_gap_proposals"]
    pb_no_exp = d_no_exp["resolution_playbook"]
    pb_with_exp = [
        {**item, "recommended_action": item["recommended_action"].replace(str(exp_dir), "<export_dir>")}
        for item in d_with_exp["resolution_playbook"]
    ]
    assert pb_no_exp == pb_with_exp


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_finding1_parallel_proposal_occurrences_and_samples_match_single_worker(tmp_path: Path, workers: int) -> None:
    from typedb_graph_validator.parallel import _shard_for_key

    # D1..D6 span 4 distinct shards for w=4 and 6 distinct shards for w=8 (>= 3 shards!)
    drug_keys = [f"D{i}" for i in range(1, 7)]
    assert len({_shard_for_key(k, 4) for k in drug_keys}) >= 3
    assert len({_shard_for_key(k, 8) for k in drug_keys}) >= 3

    recs = [
        {"id": f"d_{i}", "kind": "entity", "type": "drug", "attrs": {"entity_id": f"D{i}", "label": f"Drug {i}"}}
        for i in range(1, 7)
    ]
    recs.append({"id": "c_1", "kind": "entity", "type": "condition", "attrs": {"entity_id": "C1", "label": "Cond 1"}})
    # 6 treats relations with unknown enum value "neonatal" spread across >= 3 shards via anchor role 'agent' (D1..D6)
    for i in range(1, 7):
        recs.append(
            {
                "id": f"neo_{i}",
                "kind": "relation",
                "type": "treats",
                "attrs": {"edge_id": f"NEO_{i}", "population": "neonatal", "evidence_grade": "low"},
                "roles": {"agent": f"D{i}", "target": "C1"},
            }
        )
    # 6 treats relations blocked on the SAME missing condition "COND_MISSING_99" spread across >= 3 shards via 'agent'
    for i in range(1, 7):
        recs.append(
            {
                "id": f"blk_{i}",
                "kind": "relation",
                "type": "treats",
                "attrs": {"edge_id": f"BLK_{i}", "population": "adult", "evidence_grade": "high"},
                "roles": {"agent": f"D{i}", "target": "COND_MISSING_99"},
            }
        )

    stream = tmp_path / f"f1_w{workers}.jsonl"
    stream.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
    out_j = tmp_path / f"f1_w{workers}.json"

    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(out_j),
            "--quiet",
        ]
    )
    assert rc == 0
    rep = json.loads(out_j.read_text(encoding="utf-8"))
    props = [p for p in rep["schema_gap_proposals"] if p["gap_kind"] == "missing_enum_value"]
    assert len(props) == 1
    assert props[0]["occurrences"] == 6
    assert props[0]["sample_record_ids"] == ["neo_1", "neo_2", "neo_3", "neo_4", "neo_5"]
    blockers = {b["dep_key"]: b["blocked_records"] for b in rep["top_blocking_dependencies"]}
    assert blockers["COND_MISSING_99"] == 6


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_finding2_tgv_enforces_inherited_cardinality_intersection(tmp_path: Path, workers: int) -> None:
    bundle = PolicyBundle.from_dict(
        {
            "bundle_version": "1.0",
            "schema_hash": "f2_test_hash",
            "types": {
                "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
                "tag": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["tag"], "value_type": "string"},
                "opt": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["opt"], "value_type": "string"},
                "base_e": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["base_e"], "plays": ["link:end"]},
                "wide_e": {"kind": "entity", "abstract": False, "sub": "base_e", "ancestors": ["wide_e", "base_e"], "plays": ["link:end"]},
                "narrow_e": {"kind": "entity", "abstract": False, "sub": "base_e", "ancestors": ["narrow_e", "base_e"], "plays": ["link:end"]},
                "link": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["link"]},
                "wide_link": {"kind": "relation", "abstract": False, "sub": "link", "ancestors": ["wide_link", "link"]},
            },
            "effective_owns": {
                "base_e": {
                    "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                    "tag": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
                    "opt": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "value_type": "string"},
                },
                # Subtype attempts to widen tag 1..1 -> 0.. (MUST intersect to 1..1!)
                "wide_e": {
                    "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                    "tag": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "value_type": "string"},
                    "opt": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "value_type": "string"},
                },
                # Subtype validly narrows opt 0.. -> 1..1
                "narrow_e": {
                    "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                    "tag": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
                    "opt": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
                },
                "link": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                "wide_link": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
            },
            "effective_roles": {
                "link": {
                    "end": {"declaring_rel": "link", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["base_e", "wide_e", "narrow_e"]},
                },
                # Subtype attempts to widen via TypeDB-valid `relates wide_end as end @card(0..)` (MUST intersect to 1..1!)
                "wide_link": {
                    "wide_end": {"declaring_rel": "wide_link", "overrides": "end", "min_card": 0, "max_card": None, "allowed_players": ["base_e", "wide_e", "narrow_e"]},
                },
            },
            "role_ancestors": {"link": {"end": ["end"]}, "wide_link": {"wide_end": ["wide_end", "end"]}},
            "key_attrs": {"base_e": ["id"], "wide_e": ["id"], "narrow_e": ["id"], "link": ["id"], "wide_link": ["id"]},
            # Subtype attempts to widen plays 0..1 -> 0..5 (MUST intersect to 0..1!)
            "effective_plays_max_cards": {
                "base_e": {"link:end": 1, "wide_link:wide_end": 1},
                "wide_e": {"link:end": 5, "wide_link:wide_end": 5},
                "narrow_e": {"link:end": 1, "wide_link:wide_end": 1},
            },
        }
    )
    bp = tmp_path / f"f2_b_w{workers}.json"
    bp.write_text(json.dumps(bundle.to_dict()), encoding="utf-8")

    def _run(tag: str, recs: list[dict]) -> tuple[int, dict]:
        sp = tmp_path / f"f2_{tag}_w{workers}.jsonl"
        op = tmp_path / f"f2_{tag}_w{workers}.json"
        sp.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(sp), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(op), "--quiet"])
        return rc, json.loads(op.read_text(encoding="utf-8"))

    # 1. wide_e with 0 tags -> REJECT missing_mandatory_attribute
    rc1, r1 = _run("w0", [{"id": "w0", "kind": "entity", "type": "wide_e", "attrs": {"id": "W0"}}])
    assert rc1 == 1 and r1["counts"]["rejected"] == 1
    assert any(it["code"] == "missing_mandatory_attribute" for it in r1["resolution_playbook"])

    # 2. wide_e with 2 tags -> SCHEMA_CHANGE_CANDIDATE card_upper_exceeded
    rc2, r2 = _run("w2", [{"id": "w2", "kind": "entity", "type": "wide_e", "attrs": {"id": "W2", "tag": ["a", "b"]}}])
    assert rc2 == 0 and r2["counts"]["schema_change_candidates"] == 1
    assert any(it["code"] == "card_upper_exceeded" for it in r2["resolution_playbook"])

    # 3. narrow_e with 0 opt -> REJECT missing_mandatory_attribute
    rc3, r3 = _run("n0", [{"id": "n0", "kind": "entity", "type": "narrow_e", "attrs": {"id": "N0", "tag": "t"}}])
    assert rc3 == 1 and r3["counts"]["rejected"] == 1
    assert any(it["code"] == "missing_mandatory_attribute" for it in r3["resolution_playbook"])

    # 4. wide_link with 0 ends -> REJECT missing_mandatory_role
    rc4, r4 = _run("l0", [{"id": "l0", "kind": "relation", "type": "wide_link", "attrs": {"id": "L0"}, "roles": {}}])
    assert rc4 == 1 and r4["counts"]["rejected"] == 1
    assert any(it["code"] == "missing_mandatory_role" for it in r4["resolution_playbook"])

    # 5. wide_link with 2 wide_ends -> SCHEMA_CHANGE_CANDIDATE role_card_upper_exceeded
    rc5, r5 = _run(
        "l2",
        [
            {"id": "e1", "kind": "entity", "type": "base_e", "attrs": {"id": "E1", "tag": "t"}},
            {"id": "e2", "kind": "entity", "type": "base_e", "attrs": {"id": "E2", "tag": "t"}},
            {"id": "l2", "kind": "relation", "type": "wide_link", "attrs": {"id": "L2"}, "roles": {"wide_end": ["E1", "E2"]}},
        ],
    )
    assert rc5 == 0 and r5["counts"]["schema_change_candidates"] == 1
    assert any(p["signature"] == "role_card_upper_exceeded:wide_link:wide_end" for p in r5["schema_gap_proposals"])

    # 6. wide_e playing link:end twice -> 2nd relation is SCHEMA_CHANGE_CANDIDATE plays_card_upper_exceeded
    rc6, r6 = _run(
        "p2",
        [
            {"id": "wp", "kind": "entity", "type": "wide_e", "attrs": {"id": "WP", "tag": "t"}},
            {"id": "lp1", "kind": "relation", "type": "link", "attrs": {"id": "LP1"}, "roles": {"end": "WP"}},
            {"id": "lp2", "kind": "relation", "type": "link", "attrs": {"id": "LP2"}, "roles": {"end": "WP"}},
        ],
    )
    assert rc6 == 0 and r6["counts"]["schema_change_candidates"] == 1
    assert any(it["code"] == "plays_card_upper_exceeded" for it in r6["resolution_playbook"])


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_finding3a_plays_lower_bound_enforced_all_workers(tmp_path: Path, workers: int) -> None:
    bundle = PolicyBundle.from_dict(
        {
            "bundle_version": "1.0",
            "schema_hash": "f3a_hash",
            "types": {
                "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
                "anchor": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["anchor"], "plays": ["group_link:anchor_role"]},
                "member": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["member"], "plays": ["group_link:member_role"]},
                "group_link": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["group_link"]},
            },
            "effective_owns": {
                "anchor": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                "member": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                "group_link": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
            },
            "effective_roles": {
                "group_link": {
                    "anchor_role": {"declaring_rel": "group_link", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["anchor"]},
                    "member_role": {"declaring_rel": "group_link", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["member"]},
                }
            },
            "role_ancestors": {"group_link": {"anchor_role": ["anchor_role"], "member_role": ["member_role"]}},
            "key_attrs": {"anchor": ["id"], "member": ["id"], "group_link": ["id"]},
            "effective_plays_max_cards": {"member": {"group_link:member_role": 2}},
            "effective_plays_min_cards": {"member": {"group_link:member_role": 1}},
        }
    )
    bp = tmp_path / f"f3a_b_w{workers}.json"
    bp.write_text(json.dumps(bundle.to_dict()), encoding="utf-8")

    # Stream 1: satisfied (M1 plays group_link:member_role once) -> exit 0, accepted 3, rejected 0
    s1 = tmp_path / f"f3a_ok_w{workers}.jsonl"
    o1 = tmp_path / f"f3a_ok_w{workers}.json"
    s1.write_text(
        "\n".join(
            json.dumps(r)
            for r in [
                {"id": "a1", "kind": "entity", "type": "anchor", "attrs": {"id": "A1"}},
                {"id": "m1", "kind": "entity", "type": "member", "attrs": {"id": "M1"}},
                {"id": "g1", "kind": "relation", "type": "group_link", "attrs": {"id": "G1"}, "roles": {"anchor_role": "A1", "member_role": "M1"}},
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    rc1 = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(s1), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(o1), "--quiet"])
    d1 = json.loads(o1.read_text(encoding="utf-8"))
    assert rc1 == 0 and d1["counts"]["accepted"] == 3 and d1["counts"]["rejected"] == 0

    # Stream 2: violated (M2 alone without group_link) -> exit 1, accepted 0, rejected 1, plays_card_lower_not_met
    s2 = tmp_path / f"f3a_bad_w{workers}.jsonl"
    o2 = tmp_path / f"f3a_bad_w{workers}.json"
    s2.write_text(json.dumps({"id": "m2", "kind": "entity", "type": "member", "attrs": {"id": "M2"}}) + "\n", encoding="utf-8")
    rc2 = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(s2), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(o2), "--quiet"])
    d2 = json.loads(o2.read_text(encoding="utf-8"))
    assert rc2 == 1 and d2["counts"]["accepted"] == 0 and d2["counts"]["rejected"] == 1
    pb = {it["code"]: it for it in d2["resolution_playbook"]}
    assert "plays_card_lower_not_met" in pb
    assert pb["plays_card_lower_not_met"]["sample_record_ids"] == ["m2"]


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_finding3b_parallel_plays_upper_bound_non_anchor_role(tmp_path: Path, workers: int) -> None:
    from typedb_graph_validator.parallel import _shard_for_key

    # A1..A4 span 3 shards for w=4 and 4 shards for w=8; anchor_a < target_z alphabetically!
    anchors = [f"A{i}" for i in range(1, 5)]
    assert len({_shard_for_key(k, 4) for k in anchors}) >= 3
    assert len({_shard_for_key(k, 8) for k in anchors}) >= 3

    recs = [{"id": f"a{i}", "kind": "entity", "type": "anchor", "attrs": {"id": f"A{i}"}} for i in range(1, 5)]
    recs.append({"id": "t1", "kind": "entity", "type": "target", "attrs": {"id": "T1"}})
    for i in range(1, 5):
        recs.append(
            {
                "id": f"r{i}",
                "kind": "relation",
                "type": "assign",
                "attrs": {"id": f"R{i}"},
                "roles": {"anchor_a": f"A{i}", "target_z": "T1"},
            }
        )
    stream = tmp_path / f"f3b_w{workers}.jsonl"
    stream.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")

    for gap_flag in (True, False):
        bundle = PolicyBundle.from_dict(
            {
                "bundle_version": "1.0",
                "schema_hash": f"f3b_hash_{gap_flag}",
                "types": {
                    "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
                    "anchor": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["anchor"], "plays": ["assign:anchor_a"]},
                    "target": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["target"], "plays": ["assign:target_z"]},
                    "assign": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["assign"]},
                },
                "effective_owns": {
                    "anchor": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                    "target": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                    "assign": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                },
                "effective_roles": {
                    "assign": {
                        "anchor_a": {"declaring_rel": "assign", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["anchor"]},
                        "target_z": {"declaring_rel": "assign", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["target"]},
                    }
                },
                "role_ancestors": {"assign": {"anchor_a": ["anchor_a"], "target_z": ["target_z"]}},
                "key_attrs": {"anchor": ["id"], "target": ["id"], "assign": ["id"]},
                "effective_plays_max_cards": {"target": {"assign:target_z": 2}},
                "schema_gap_policy": {"classify_card_upper_as_gap": gap_flag},
            }
        )
        bp = tmp_path / f"f3b_b_{gap_flag}_w{workers}.json"
        bp.write_text(json.dumps(bundle.to_dict()), encoding="utf-8")
        out_j = tmp_path / f"f3b_o_{gap_flag}_w{workers}.json"
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(stream), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(out_j), "--quiet"])
        rep = json.loads(out_j.read_text(encoding="utf-8"))
        if gap_flag:
            assert rc == 0
            assert rep["counts"]["accepted"] == 7
            assert rep["counts"]["schema_change_candidates"] == 2
            assert rep["counts"]["rejected"] == 0
            props = [p for p in rep["schema_gap_proposals"] if p["gap_kind"] == "plays_card_upper_exceeded"]
            assert len(props) == 1 and props[0]["occurrences"] == 2
        else:
            assert rc == 1
            assert rep["counts"]["accepted"] == 7
            assert rep["counts"]["rejected"] == 2
            assert any(it["code"] == "plays_card_upper_exceeded" and it["affected_count"] == 2 for it in rep["resolution_playbook"])


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_finding4_valid_subtype_narrowing_enforced_parent_vs_subtype(tmp_path: Path, workers: int) -> None:
    bundle = PolicyBundle.from_dict(
        {
            "bundle_version": "1.0",
            "schema_hash": "f4_narrow_hash",
            "types": {
                "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
                "tag": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["tag"], "value_type": "string"},
                "parent_e": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["parent_e"], "plays": ["parent_link:end"]},
                "child_e": {"kind": "entity", "abstract": False, "sub": "parent_e", "ancestors": ["child_e", "parent_e"], "plays": ["parent_link:end"]},
                "parent_link": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["parent_link"]},
                "child_link": {"kind": "relation", "abstract": False, "sub": "parent_link", "ancestors": ["child_link", "parent_link"]},
            },
            "effective_owns": {
                "parent_e": {
                    "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                    "tag": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "value_type": "string"},
                },
                "child_e": {
                    "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                    "tag": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
                },
                "parent_link": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                "child_link": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
            },
            "effective_roles": {
                "parent_link": {"end": {"declaring_rel": "parent_link", "overrides": None, "min_card": 0, "max_card": None, "allowed_players": ["parent_e", "child_e"]}},
                "child_link": {"child_end": {"declaring_rel": "child_link", "overrides": "end", "min_card": 1, "max_card": 1, "allowed_players": ["parent_e", "child_e"]}},
            },
            "role_ancestors": {"parent_link": {"end": ["end"]}, "child_link": {"child_end": ["child_end", "end"]}},
            "key_attrs": {"parent_e": ["id"], "child_e": ["id"], "parent_link": ["id"], "child_link": ["id"]},
            "effective_plays_max_cards": {"child_e": {"parent_link:end": 1}},
            "effective_plays_min_cards": {"child_e": {"parent_link:end": 1}},
        }
    )
    bp = tmp_path / f"f4_b_w{workers}.json"
    bp.write_text(json.dumps(bundle.to_dict()), encoding="utf-8")

    def _run(tag: str, recs: list[dict]) -> tuple[int, dict]:
        sp = tmp_path / f"f4_{tag}_w{workers}.jsonl"
        op = tmp_path / f"f4_{tag}_w{workers}.json"
        sp.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(sp), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(op), "--quiet"])
        return rc, json.loads(op.read_text(encoding="utf-8"))

    # Concrete parent instance allows 0 or 2 owns, 0 or 2 relates, 0 or 2 plays -> ACCEPT
    rc_p, rp = _run(
        "parent_ok",
        [
            {"id": "p0", "kind": "entity", "type": "parent_e", "attrs": {"id": "P0"}},
            {"id": "p2", "kind": "entity", "type": "parent_e", "attrs": {"id": "P2", "tag": ["a", "b"]}},
            {"id": "pl0", "kind": "relation", "type": "parent_link", "attrs": {"id": "PL0"}, "roles": {}},
            {"id": "pl1", "kind": "relation", "type": "parent_link", "attrs": {"id": "PL1"}, "roles": {"end": ["P0", "P2"]}},
            {"id": "pl2", "kind": "relation", "type": "parent_link", "attrs": {"id": "PL2"}, "roles": {"end": "P0"}},
        ],
    )
    assert rc_p == 0 and rp["counts"]["accepted"] == 5 and rp["counts"]["rejected"] == 0 and rp["counts"]["schema_change_candidates"] == 0

    # Concrete subtype instance with exactly 1 owns, 1 relates, 1 plays -> ACCEPT
    rc_cok, rcok = _run(
        "child_ok",
        [
            {"id": "c1", "kind": "entity", "type": "child_e", "attrs": {"id": "C1", "tag": "t"}},
            {"id": "pl_c1", "kind": "relation", "type": "parent_link", "attrs": {"id": "PLC1"}, "roles": {"end": "C1"}},
            {"id": "cl_ok", "kind": "relation", "type": "child_link", "attrs": {"id": "CLOK"}, "roles": {"child_end": "C1"}},
        ],
    )
    assert rc_cok == 0 and rcok["counts"]["accepted"] == 3 and rcok["counts"]["rejected"] == 0 and rcok["counts"]["schema_change_candidates"] == 0

    # Subtype owns: 0 -> REJECT missing_mandatory_attribute; 2 -> SCHEMA_CHANGE_CANDIDATE card_upper_exceeded
    rc_o0, ro0 = _run("o0", [{"id": "co0", "kind": "entity", "type": "child_e", "attrs": {"id": "CO0"}}])
    assert rc_o0 == 1 and any(it["code"] == "missing_mandatory_attribute" for it in ro0["resolution_playbook"])
    rc_o2, ro2 = _run(
        "o2",
        [
            {"id": "co2", "kind": "entity", "type": "child_e", "attrs": {"id": "CO2", "tag": ["a", "b"]}},
        ],
    )
    assert rc_o2 == 0 and ro2["counts"]["schema_change_candidates"] == 1
    assert any(p["signature"] == "card_upper_exceeded:child_e:tag" for p in ro2["schema_gap_proposals"])

    # Subtype relates: 0 -> REJECT missing_mandatory_role; 2 -> SCHEMA_CHANGE_CANDIDATE role_card_upper_exceeded
    rc_r0, rr0 = _run("r0", [{"id": "cr0", "kind": "relation", "type": "child_link", "attrs": {"id": "CR0"}, "roles": {}}])
    assert rc_r0 == 1 and any(it["code"] == "missing_mandatory_role" for it in rr0["resolution_playbook"])
    rc_r2, rr2 = _run(
        "r2",
        [
            {"id": "px", "kind": "entity", "type": "parent_e", "attrs": {"id": "PX"}},
            {"id": "py", "kind": "entity", "type": "parent_e", "attrs": {"id": "PY"}},
            {"id": "cr2", "kind": "relation", "type": "child_link", "attrs": {"id": "CR2"}, "roles": {"child_end": ["PX", "PY"]}},
        ],
    )
    assert rc_r2 == 0 and rr2["counts"]["schema_change_candidates"] == 1
    assert any(p["signature"] == "role_card_upper_exceeded:child_link:child_end" for p in rr2["schema_gap_proposals"])

    # Subtype plays: 0 -> REJECT plays_card_lower_not_met; 2 -> SCHEMA_CHANGE_CANDIDATE plays_card_upper_exceeded
    rc_p0, rp0 = _run("p0", [{"id": "cp0", "kind": "entity", "type": "child_e", "attrs": {"id": "CP0", "tag": "t"}}])
    assert rc_p0 == 1 and any(it["code"] == "plays_card_lower_not_met" for it in rp0["resolution_playbook"])
    rc_p2, rp2 = _run(
        "p2",
        [
            {"id": "cp2", "kind": "entity", "type": "child_e", "attrs": {"id": "CP2", "tag": "t"}},
            {"id": "pa", "kind": "relation", "type": "parent_link", "attrs": {"id": "PA"}, "roles": {"end": "CP2"}},
            {"id": "pb", "kind": "relation", "type": "parent_link", "attrs": {"id": "PB"}, "roles": {"end": "CP2"}},
        ],
    )
    assert rc_p2 == 0 and rp2["counts"]["schema_change_candidates"] == 1
    assert any(it["code"] == "plays_card_upper_exceeded" for it in rp2["resolution_playbook"])


@pytest.mark.parametrize("workers", [1, 4])
def test_vornachmessung_point2_disk_full_oserror_exits_2_clean_no_partial_report(
    tmp_path: Path, workers: int
) -> None:
    import os
    import sqlite3
    import subprocess
    import sys

    db_path = tmp_path / f"wal_enospc_w{workers}.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("CREATE TABLE IF NOT EXISTS known_keys (key_val TEXT PRIMARY KEY, type_name TEXT NOT NULL)")
    conn.execute("INSERT INTO known_keys (key_val, type_name) VALUES ('D1', 'drug')")
    conn.commit()
    wal_path = Path(f"{db_path}-wal")
    assert wal_path.exists() and wal_path.stat().st_size > 0
    try:
        stream = tmp_path / f"enospc_w{workers}.jsonl"
        stream.write_text(
            json.dumps({"id": "d2", "kind": "entity", "type": "drug", "attrs": {"entity_id": "D2", "label": "Drug 2"}})
            + "\n",
            encoding="utf-8",
        )
        sub_tmp = tmp_path / f"sub_tmp_w{workers}"
        sub_tmp.mkdir()
        out_json = tmp_path / f"report_w{workers}.json"

        env = dict(os.environ)
        env["TMP"] = str(sub_tmp)
        env["TEMP"] = str(sub_tmp)
        env["TMPDIR"] = str(sub_tmp)
        script = (
            "import errno, shutil, sys\n"
            "from typedb_graph_validator.cli import main as tgv_main\n"
            "_orig = shutil.copy2\n"
            "def _fail_wal(src, dst, *a, **kw):\n"
            "    if str(src).endswith('-wal'):\n"
            "        raise OSError(errno.ENOSPC, 'No space left on device')\n"
            "    return _orig(src, dst, *a, **kw)\n"
            "shutil.copy2 = _fail_wal\n"
            f"rc = tgv_main(['--policy-bundle', {str(BIO_BUNDLE_PATH)!r}, '--ingest-jsonl', {str(stream)!r}, "
            f"'--triage-db', {str(db_path)!r}, '--read-only', '--workers', {str(workers)!r}, "
            f"'--format', 'json', '--json-output', {str(out_json)!r}, '--quiet'])\n"
            "sys.exit(rc)\n"
        )
        proc = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True)
    finally:
        conn.close()

    assert proc.returncode == 2, f"expected rc=2, got {proc.returncode}; stderr={proc.stderr}"
    assert "Traceback" not in proc.stderr, f"unexpected traceback in stderr:\n{proc.stderr}"
    assert "ERROR:" in proc.stderr, f"expected ERROR: in stderr:\n{proc.stderr}"
    assert str(db_path) in proc.stderr or str(wal_path) in proc.stderr, (
        f"expected path in stderr, got:\n{proc.stderr}"
    )
    assert not out_json.exists(), "partial report must not be written on WAL copy failure"
    assert list(sub_tmp.glob("tgv_ro_wal_*")) == [], "temporary WAL copy directory was not cleaned up"


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_offen3_readonly_wal_single_temp_copy_all_workers(tmp_path: Path, workers: int) -> None:
    import os
    import sqlite3
    import subprocess
    import sys

    db_path = tmp_path / f"wal_single_copy_w{workers}.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("CREATE TABLE IF NOT EXISTS known_keys (key_val TEXT PRIMARY KEY, type_name TEXT NOT NULL)")
    conn.execute("INSERT INTO known_keys (key_val, type_name) VALUES ('D1', 'drug')")
    conn.commit()
    wal_path = Path(f"{db_path}-wal")
    shm_path = Path(f"{db_path}-shm")
    assert wal_path.exists() and wal_path.stat().st_size > 0
    try:
        before_hashes = {
            p.name: _sha256(p)
            for p in (db_path, wal_path, shm_path)
            if p.exists()
        }
        stream = tmp_path / f"single_copy_w{workers}.jsonl"
        stream.write_text(
            json.dumps({"id": "d2", "kind": "entity", "type": "drug", "attrs": {"entity_id": "D2", "label": "Drug 2"}})
            + "\n",
            encoding="utf-8",
        )
        sub_tmp = tmp_path / f"sub_tmp_sc_w{workers}"
        sub_tmp.mkdir()
        hook_dir = tmp_path / f"hook_w{workers}"
        hook_dir.mkdir()
        log_file = tmp_path / f"wal_copies_w{workers}.log"
        (hook_dir / "sitecustomize.py").write_text(
            "import os, tempfile\n"
            "_orig_init = tempfile.TemporaryDirectory.__init__\n"
            "def _wrapped_init(self, suffix=None, prefix=None, dir=None, ignore_cleanup_errors=False, *, delete=True):\n"
            "    if prefix == 'tgv_ro_wal_':\n"
            "        lf = os.environ.get('TGV_WAL_LOG')\n"
            "        if lf:\n"
            "            with open(lf, 'a', encoding='utf-8') as f:\n"
            "                f.write(f'{os.getpid()}\\n')\n"
            "    return _orig_init(self, suffix=suffix, prefix=prefix, dir=dir, ignore_cleanup_errors=ignore_cleanup_errors, delete=delete)\n"
            "tempfile.TemporaryDirectory.__init__ = _wrapped_init\n",
            encoding="utf-8",
        )
        out_json = tmp_path / f"report_sc_w{workers}.json"
        env = dict(os.environ)
        env["TMP"] = str(sub_tmp)
        env["TEMP"] = str(sub_tmp)
        env["TMPDIR"] = str(sub_tmp)
        env["TGV_WAL_LOG"] = str(log_file)
        old_pp = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = f"{hook_dir}{os.pathsep}{old_pp}" if old_pp else str(hook_dir)
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "typedb_graph_validator.cli",
                "--policy-bundle",
                str(BIO_BUNDLE_PATH),
                "--ingest-jsonl",
                str(stream),
                "--triage-db",
                str(db_path),
                "--read-only",
                "--workers",
                str(workers),
                "--format",
                "json",
                "--json-output",
                str(out_json),
                "--quiet",
            ],
            env=env,
            capture_output=True,
            text=True,
        )
        after_hashes = {
            p.name: _sha256(p)
            for p in (db_path, wal_path, shm_path)
            if p.exists()
        }
    finally:
        conn.close()

    assert proc.returncode == 0, f"rc={proc.returncode}, stderr={proc.stderr}"
    lines = log_file.read_text(encoding="utf-8").splitlines() if log_file.exists() else []
    assert len(lines) == 1, f"expected 1 tgv_ro_wal_* copy for workers={workers}, got {len(lines)} (pids={lines})"
    assert list(sub_tmp.glob("tgv_ro_wal_*")) == []
    assert after_hashes == before_hashes


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_abweichung3_sibling_as_role_sum_enforced_all_workers(tmp_path: Path, workers: int) -> None:
    def _make_bundle(gap_flag: bool) -> PolicyBundle:
        return PolicyBundle.from_dict(
            {
                "bundle_version": "1.0",
                "schema_hash": f"abw3_hash_{gap_flag}",
                "types": {
                    "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
                    "node": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["node"], "plays": ["k:a", "k:b"]},
                    "p": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["p"]},
                    "k": {"kind": "relation", "abstract": False, "sub": "p", "ancestors": ["k", "p"]},
                },
                "effective_owns": {
                    "node": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                    "p": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                    "k": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"}},
                },
                "effective_roles": {
                    "p": {"end": {"declaring_rel": "p", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]}},
                    "k": {
                        "a": {"declaring_rel": "k", "overrides": "end", "min_card": 0, "max_card": 1, "allowed_players": ["node"]},
                        "b": {"declaring_rel": "k", "overrides": "end", "min_card": 0, "max_card": 1, "allowed_players": ["node"]},
                    },
                },
                "role_ancestors": {"p": {"end": ["end"]}, "k": {"a": ["a", "end"], "b": ["b", "end"]}},
                "role_ancestor_groups": {
                    "k": [{"ancestor_rel": "p", "ancestor_role": "end", "min_card": 1, "max_card": 1, "roles": ["a", "b"]}]
                },
                "key_attrs": {"node": ["id"], "p": ["id"], "k": ["id"]},
                "schema_gap_policy": {"classify_card_upper_as_gap": gap_flag},
            }
        )

    def _run(tag: str, gap_flag: bool, recs: list[dict]) -> tuple[int, dict]:
        bp = tmp_path / f"abw3_b_{tag}_{gap_flag}_w{workers}.json"
        bp.write_text(json.dumps(_make_bundle(gap_flag).to_dict()), encoding="utf-8")
        sp = tmp_path / f"abw3_{tag}_{gap_flag}_w{workers}.jsonl"
        op = tmp_path / f"abw3_{tag}_{gap_flag}_w{workers}.json"
        sp.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(sp), "--workers", str(workers), "--read-only", "--format", "json", "--json-output", str(op), "--quiet"])
        return rc, json.loads(op.read_text(encoding="utf-8"))

    n1 = {"id": "n1", "kind": "entity", "type": "node", "attrs": {"id": "N1"}}
    n2 = {"id": "n2", "kind": "entity", "type": "node", "attrs": {"id": "N2"}}

    # a=0, b=0 -> REJECT missing_mandatory_role (exit 1)
    rc00, r00 = _run("00", True, [{"id": "k00", "kind": "relation", "type": "k", "attrs": {"id": "K00"}, "roles": {}}])
    assert rc00 == 1 and r00["counts"]["rejected"] == 1
    assert any(it["code"] == "missing_mandatory_role" for it in r00["resolution_playbook"])

    # a=1, b=0 -> ACCEPT (exit 0)
    rc10, r10 = _run("10", True, [n1, {"id": "k10", "kind": "relation", "type": "k", "attrs": {"id": "K10"}, "roles": {"a": "N1"}}])
    assert rc10 == 0 and r10["counts"]["accepted"] == 2 and r10["counts"]["rejected"] == 0 and r10["counts"]["schema_change_candidates"] == 0

    # a=0, b=1 -> ACCEPT (exit 0)
    rc01, r01 = _run("01", True, [n1, {"id": "k01", "kind": "relation", "type": "k", "attrs": {"id": "K01"}, "roles": {"b": "N1"}}])
    assert rc01 == 0 and r01["counts"]["accepted"] == 2 and r01["counts"]["rejected"] == 0 and r01["counts"]["schema_change_candidates"] == 0

    # a=1, b=1 (gap_flag=True) -> SCHEMA_CHANGE_CANDIDATE role_card_upper_exceeded (exit 0)
    rc11g, r11g = _run("11", True, [n1, n2, {"id": "k11", "kind": "relation", "type": "k", "attrs": {"id": "K11"}, "roles": {"a": "N1", "b": "N2"}}])
    assert rc11g == 0 and r11g["counts"]["schema_change_candidates"] == 1 and r11g["counts"]["rejected"] == 0
    assert any(p["gap_kind"] == "card_upper_exceeded" for p in r11g["schema_gap_proposals"])

    # a=1, b=1 (gap_flag=False) -> REJECT role_card_upper_exceeded (exit 1)
    rc11r, r11r = _run("11", False, [n1, n2, {"id": "k11", "kind": "relation", "type": "k", "attrs": {"id": "K11"}, "roles": {"a": "N1", "b": "N2"}}])
    assert rc11r == 1 and r11r["counts"]["rejected"] == 1
    assert any(it["code"] == "role_card_upper_exceeded" for it in r11r["resolution_playbook"])


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_abweichung4_top_blocking_dependencies_exact_across_shards(tmp_path: Path, workers: int) -> None:
    from typedb_graph_validator.parallel import _shard_for_key

    # Pick 4 anchor keys spread across 4 distinct shards for w=4 (and >=3 shards for w=8)
    anchors_by_shard: dict[int, str] = {}
    i = 0
    while len(anchors_by_shard) < 4:
        cand = f"SHARD_ANCHOR_{i}"
        sh = _shard_for_key(cand, 4)
        anchors_by_shard.setdefault(sh, cand)
        i += 1
    anchors = [anchors_by_shard[s] for s in sorted(anchors_by_shard)]

    recs = [
        {"id": f"d_{s}", "kind": "entity", "type": "drug", "attrs": {"entity_id": a, "label": f"Drug {s}"}}
        for s, a in enumerate(anchors)
    ]
    # On EACH shard, create 205 distinct alphabetically-earlier missing targets (count 1 each)
    # so per-shard limit=200 drops "Z_GLOBAL_TOP" (count 1 per shard, count 4 globally!).
    noise_counter = 0
    for s, a in enumerate(anchors):
        for j in range(205):
            noise_counter += 1
            miss_k = f"A_MISS_{s}_{j:03d}"
            recs.append(
                {
                    "id": f"n_{noise_counter}",
                    "kind": "relation",
                    "type": "treats",
                    "attrs": {"edge_id": f"NE_{noise_counter}", "population": "adult", "evidence_grade": "high"},
                    "roles": {"agent": a, "target": miss_k},
                }
            )
        recs.append(
            {
                "id": f"z_{s}",
                "kind": "relation",
                "type": "treats",
                "attrs": {"edge_id": f"ZE_{s}", "population": "adult", "evidence_grade": "high"},
                "roles": {"agent": a, "target": "Z_GLOBAL_TOP"},
            }
        )

    stream = tmp_path / f"abw4_w{workers}.jsonl"
    stream.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
    out_j = tmp_path / f"abw4_w{workers}.json"
    rc = tgv_main(
        [
            "--policy-bundle",
            str(BIO_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(out_j),
            "--quiet",
        ]
    )
    assert rc == 0
    rep = json.loads(out_j.read_text(encoding="utf-8"))
    top = rep["top_blocking_dependencies"]
    assert top, "expected non-empty top_blocking_dependencies"
    assert top[0]["dep_key"] == "Z_GLOBAL_TOP", f"expected Z_GLOBAL_TOP at rank 1 for w={workers}, got {top[:5]}"
    assert top[0]["blocked_records"] == 4


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_abweichung5_narrowing_widening_mutation_sensitive_and_owns_defaults(
    tmp_path: Path, workers: int
) -> None:
    # Part (a): Mutation-sensitive check on PolicyBundle._intersect_inherited_cardinalities
    raw_bundle = {
        "bundle_version": "1.0",
        "schema_hash": "abw5_hash",
        "types": {
            "id": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["id"], "value_type": "string"},
            "title": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["title"], "value_type": "string"},
            "tag": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["tag"], "value_type": "string"},
            "req": {"kind": "attribute", "abstract": False, "sub": None, "ancestors": ["req"], "value_type": "string"},
            "base": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["base"]},
            "child_wide": {"kind": "entity", "abstract": False, "sub": "base", "ancestors": ["child_wide", "base"]},
            "child_narrow": {"kind": "entity", "abstract": False, "sub": "base", "ancestors": ["child_narrow", "base"]},
        },
        "effective_owns": {
            "base": {
                "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                "title": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "is_list": False, "value_type": "string"},
                "tag": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "is_list": True, "value_type": "string"},
                "req": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
            },
            # Raw JSON intentionally widens req 1..1 -> 0..5; PolicyBundle.__post_init__ MUST intersect back to 1..1!
            "child_wide": {
                "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                "title": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "is_list": False, "value_type": "string"},
                "tag": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "is_list": True, "value_type": "string"},
                "req": {"card": "0..5", "min_card": 0, "max_card": 5, "key": False, "unique": False, "value_type": "string"},
            },
            # Valid narrowing: title 0..1 -> 1..1
            "child_narrow": {
                "id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "value_type": "string"},
                "title": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "is_list": False, "value_type": "string"},
                "tag": {"card": "0..", "min_card": 0, "max_card": None, "key": False, "unique": False, "is_list": True, "value_type": "string"},
                "req": {"card": "1..1", "min_card": 1, "max_card": 1, "key": False, "unique": False, "value_type": "string"},
            },
        },
        "effective_roles": {},
        "role_ancestors": {},
        "key_attrs": {"base": ["id"], "child_wide": ["id"], "child_narrow": ["id"]},
    }
    bundle = PolicyBundle.from_dict(raw_bundle)
    # Without _intersect_inherited_cardinalities, child_wide.req would still be 0..5!
    assert bundle.effective_owns["child_wide"]["req"]["min_card"] == 1
    assert bundle.effective_owns["child_wide"]["req"]["max_card"] == 1

    bp = tmp_path / f"abw5_b_w{workers}.json"
    bp.write_text(json.dumps(raw_bundle), encoding="utf-8")

    # Part (b): unannotated unordered owns (0..1) flags 2 values; ordered owns[] (0..) accepts 2 values
    stream = tmp_path / f"abw5_w{workers}.jsonl"
    recs = [
        {"id": "b_ok", "kind": "entity", "type": "base", "attrs": {"id": "B1", "title": "one", "tag": ["x", "y"], "req": "r"}},
        {"id": "b_t2", "kind": "entity", "type": "base", "attrs": {"id": "B2", "title": ["one", "two"], "req": "r"}},
        {"id": "cw_0", "kind": "entity", "type": "child_wide", "attrs": {"id": "CW0"}},
        {"id": "cn_0", "kind": "entity", "type": "child_narrow", "attrs": {"id": "CN0", "req": "r"}},
    ]
    stream.write_text("\n".join(json.dumps(r) for r in recs) + "\n", encoding="utf-8")
    out_j = tmp_path / f"abw5_o_w{workers}.json"
    rc = tgv_main(
        [
            "--policy-bundle",
            str(bp),
            "--ingest-jsonl",
            str(stream),
            "--workers",
            str(workers),
            "--read-only",
            "--format",
            "json",
            "--json-output",
            str(out_j),
            "--quiet",
        ]
    )
    assert rc == 1
    rep = json.loads(out_j.read_text(encoding="utf-8"))
    assert rep["counts"]["accepted"] == 1
    assert rep["counts"]["schema_change_candidates"] == 1
    assert rep["counts"]["rejected"] == 2
    assert any(p["signature"] == "card_upper_exceeded:base:title" for p in rep["schema_gap_proposals"])


def _make_deferred_seed_bundle() -> dict:
    return {
        "schema_hash": "deferred_seed_fp",
        "types": {
            "id": {"kind": "attribute", "value_type": "string", "abstract": False},
            "node": {"kind": "entity", "abstract": False},
            "edge": {"kind": "relation", "abstract": False},
        },
        "key_attrs": {"node": ["id"]},
        "effective_owns": {"node": {"id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True}}},
        "effective_roles": {
            "edge": {
                "src": {"min_card": 1, "max_card": 1, "allowed_players": ["node"]},
                "dst": {"min_card": 1, "max_card": 1, "allowed_players": ["node"]},
            }
        },
        "attribute_projection": {"categorical": [], "presence_only": ["id"], "numeric": []},
    }


def _collect_shard_deferred_ids(shards_dir: Path, workers: int) -> set[str]:
    import sqlite3

    out: set[str] = set()
    for sid in range(workers):
        sp = shards_dir / f"shard_{sid}.sqlite"
        if not sp.exists():
            continue
        conn = sqlite3.connect(str(sp))
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "deferred_records" in tables:
                for (rid,) in conn.execute("SELECT record_id FROM deferred_records").fetchall():
                    out.add(str(rid))
        finally:
            conn.close()
    return out


@pytest.mark.parametrize("workers", [4, 8])
def test_seed_deferred_records_persisted_in_shards_and_released_in_later_run(
    tmp_path: Path, workers: int
) -> None:
    bp = tmp_path / f"seed_def_b_w{workers}.json"
    bp.write_text(json.dumps(_make_deferred_seed_bundle()), encoding="utf-8")

    seed_in = tmp_path / f"seed_e_w{workers}.jsonl"
    seed_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"n{i}"], "dst": [f"n{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    diff_in = tmp_path / f"diff_e_w{workers}.jsonl"
    diff_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"e_new_{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"m{i}"], "dst": [f"m{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    nodes_in = tmp_path / f"nodes_w{workers}.jsonl"
    nodes_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"node_{i}", "kind": "entity", "type": "node", "attrs": {"id": f"n{i}"}})
            for i in range(200)
        )
        + "\n",
        encoding="utf-8",
    )

    db = tmp_path / f"triage_w{workers}.sqlite"
    rep1 = tmp_path / f"rep1_w{workers}.json"
    rc1 = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(seed_in), "--triage-db", str(db), "--workers", "1", "--format", "json", "--json-output", str(rep1), "--quiet"])
    assert rc1 == 0

    rep2 = tmp_path / f"rep2_w{workers}.json"
    rc2 = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(diff_in), "--triage-db", str(db), "--workers", str(workers), "--format", "json", "--json-output", str(rep2), "--quiet"])
    assert rc2 == 0

    shards_dir = db.with_suffix(".shards")
    after_run2_ids = _collect_shard_deferred_ids(shards_dir, workers)
    expected_seed = {f"e{i}" for i in range(100)}
    expected_new = {f"e_new_{i}" for i in range(100)}
    assert after_run2_ids == expected_seed | expected_new, (
        f"expected 100 seed + 100 new deferred rows in shards, got "
        f"seed={len(after_run2_ids & expected_seed)}, new={len(after_run2_ids & expected_new)}"
    )

    rep3 = tmp_path / f"rep3_w{workers}.json"
    rc3 = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(nodes_in), "--triage-db", str(db), "--workers", str(workers), "--format", "json", "--json-output", str(rep3), "--quiet"])
    assert rc3 == 0
    c3 = json.loads(rep3.read_text(encoding="utf-8"))["counts"]
    assert c3["replayed"] == 100
    assert c3["accepted"] == 300
    assert c3["deferred"] == 100
    after_run3_ids = _collect_shard_deferred_ids(shards_dir, workers)
    assert after_run3_ids == expected_new


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_deferred_counts_six_modes_overlapping_and_readonly_immutability(
    tmp_path: Path, workers: int
) -> None:
    import shutil

    bp = tmp_path / f"def6_b_w{workers}.json"
    bp.write_text(json.dumps(_make_deferred_seed_bundle()), encoding="utf-8")

    seed_in = tmp_path / f"def6_seed_w{workers}.jsonl"
    seed_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"n{i}"], "dst": [f"n{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    diff_in = tmp_path / f"def6_diff_w{workers}.jsonl"
    diff_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"e_new_{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"m{i}"], "dst": [f"m{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    overlap_in = tmp_path / f"def6_ov_w{workers}.jsonl"
    ov_recs = [
        json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"n{i}"], "dst": [f"n{i + 100}"]}})
        for i in range(50)
    ] + [
        json.dumps({"record_id": f"e_new_{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"m{i}"], "dst": [f"m{i + 100}"]}})
        for i in range(50)
    ]
    overlap_in.write_text("\n".join(ov_recs) + "\n", encoding="utf-8")

    seed_db = tmp_path / f"def6_seed_w{workers}.sqlite"
    rep0 = tmp_path / f"def6_rep0_w{workers}.json"
    assert tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(seed_in), "--triage-db", str(seed_db), "--workers", "1", "--format", "json", "--json-output", str(rep0), "--quiet"]) == 0

    cases = [
        ("WRITABLE_SAME_IDS", seed_in, [], False, 100, 100),
        ("READONLY_SAME_IDS", seed_in, ["--read-only"], True, 100, 100),
        ("READONLY_EXPORT_SAME_IDS", seed_in, ["--read-only", "--export-dir", str(tmp_path / f"exp_s_{workers}")], True, 100, 100),
        ("WRITABLE_DIFF_IDS", diff_in, [], False, 200, 100),
        ("READONLY_DIFF_IDS", diff_in, ["--read-only"], True, 200, 100),
        ("READONLY_EXPORT_DIFF_IDS", diff_in, ["--read-only", "--export-dir", str(tmp_path / f"exp_d_{workers}")], True, 200, 100),
        ("WRITABLE_OVERLAP_50_50", overlap_in, [], False, 150, 100),
        ("READONLY_OVERLAP_50_50", overlap_in, ["--read-only"], True, 150, 100),
        ("READONLY_EXPORT_OVERLAP_50_50", overlap_in, ["--read-only", "--export-dir", str(tmp_path / f"exp_o_{workers}")], True, 150, 100),
    ]
    for name, in_file, extra, is_ro, exp_def, exp_in_def in cases:
        db = tmp_path / f"{name}_w{workers}.sqlite"
        shutil.copy2(seed_db, db)
        before_sha = _sha256(db)
        out_j = tmp_path / f"{name}_w{workers}.json"
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(in_file), "--triage-db", str(db), "--workers", str(workers), "--format", "json", "--json-output", str(out_j), "--quiet"] + extra)
        assert rc == 0, f"{name} w={workers}: rc={rc}"
        c = json.loads(out_j.read_text(encoding="utf-8"))["counts"]
        assert c["deferred"] == exp_def, f"{name} w={workers}: expected deferred={exp_def}, got {c}"
        assert c["deferred_from_input"] == exp_in_def, f"{name} w={workers}: expected deferred_from_input={exp_in_def}, got {c}"
        if is_ro:
            assert _sha256(db) == before_sha, f"{name} w={workers}: seed DB modified in read-only mode"
            assert not db.with_suffix(".shards").exists(), f"{name} w={workers}: .shards created in read-only mode"


@pytest.mark.parametrize("workers", [1, 4, 8])
def test_seed_deferred_resolved_in_input_no_longer_counts_as_deferred(
    tmp_path: Path, workers: int
) -> None:
    import shutil

    bp = tmp_path / f"resdef_b_w{workers}.json"
    bp.write_text(json.dumps(_make_deferred_seed_bundle()), encoding="utf-8")

    seed_in = tmp_path / f"resdef_seed_w{workers}.jsonl"
    seed_in.write_text(
        "\n".join(
            json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"n{i}"], "dst": [f"n{i + 10}"]}})
            for i in range(10)
        )
        + "\n",
        encoding="utf-8",
    )
    seed_db = tmp_path / f"resdef_seed_w{workers}.sqlite"
    rep0 = tmp_path / f"resdef_rep0_w{workers}.json"
    assert tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(seed_in), "--triage-db", str(seed_db), "--workers", "1", "--format", "json", "--json-output", str(rep0), "--quiet"]) == 0

    acc_in = tmp_path / f"resdef_acc_w{workers}.jsonl"
    acc_in.write_text(
        "\n".join(
            [
                json.dumps({"record_id": "node_0", "kind": "entity", "type": "node", "attrs": {"id": "n0"}}),
                json.dumps({"record_id": "node_10", "kind": "entity", "type": "node", "attrs": {"id": "n10"}}),
                json.dumps({"record_id": "e0", "kind": "relation", "type": "edge", "roles": {"src": ["n0"], "dst": ["n10"]}}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    rej_in = tmp_path / f"resdef_rej_w{workers}.jsonl"
    rej_in.write_text(
        json.dumps({"record_id": "e0", "kind": "relation", "type": "edge", "roles": {}}) + "\n",
        encoding="utf-8",
    )

    for mode_tag, extra, is_ro in (
        ("writable", [], False),
        ("readonly", ["--read-only"], True),
        ("readonly_exp", ["--read-only", "--export-dir", str(tmp_path / f"resdef_exp_{workers}")], True),
    ):
        db_acc = tmp_path / f"resdef_acc_{mode_tag}_w{workers}.sqlite"
        shutil.copy2(seed_db, db_acc)
        sha_before = _sha256(db_acc)
        out_acc = tmp_path / f"resdef_acc_{mode_tag}_w{workers}.json"
        rc_acc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(acc_in), "--triage-db", str(db_acc), "--workers", str(workers), "--format", "json", "--json-output", str(out_acc), "--quiet"] + extra)
        assert rc_acc == 0
        c_acc = json.loads(out_acc.read_text(encoding="utf-8"))["counts"]
        assert c_acc["deferred"] == 9, f"acc {mode_tag} w={workers}: {c_acc}"
        assert c_acc["deferred_from_input"] == 0, f"acc {mode_tag} w={workers}: {c_acc}"
        assert c_acc["rejected"] == 0
        if is_ro:
            assert _sha256(db_acc) == sha_before

        db_rej = tmp_path / f"resdef_rej_{mode_tag}_w{workers}.sqlite"
        shutil.copy2(seed_db, db_rej)
        sha_before_r = _sha256(db_rej)
        out_rej = tmp_path / f"resdef_rej_{mode_tag}_w{workers}.json"
        rc_rej = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(rej_in), "--triage-db", str(db_rej), "--workers", str(workers), "--format", "json", "--json-output", str(out_rej), "--quiet"] + extra)
        assert rc_rej == 1
        c_rej = json.loads(out_rej.read_text(encoding="utf-8"))["counts"]
        assert c_rej["rejected"] == 1
        assert c_rej["deferred"] == 9, f"rej {mode_tag} w={workers}: {c_rej}"
        assert c_rej["deferred_from_input"] == 0, f"rej {mode_tag} w={workers}: {c_rej}"
        if is_ro:
            assert _sha256(db_rej) == sha_before_r


def test_released_or_rejected_seed_records_never_resurrect_across_worker_changes(
    tmp_path: Path,
) -> None:
    bp = tmp_path / "zombie_b.json"
    bp.write_text(json.dumps(_make_deferred_seed_bundle()), encoding="utf-8")

    in_r1 = tmp_path / "r1_seed.jsonl"
    in_r1.write_text(
        "\n".join(
            json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"n{i}"], "dst": [f"n{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    in_r2 = tmp_path / "r2_new.jsonl"
    in_r2.write_text(
        "\n".join(
            json.dumps({"record_id": f"e_new_{i}", "kind": "relation", "type": "edge", "roles": {"src": [f"m{i}"], "dst": [f"m{i + 100}"]}})
            for i in range(100)
        )
        + "\n",
        encoding="utf-8",
    )
    in_r3_release_all = tmp_path / "r3_release_all.jsonl"
    in_r3_release_all.write_text(
        "\n".join(
            [json.dumps({"record_id": f"node_n_{i}", "kind": "entity", "type": "node", "attrs": {"id": f"n{i}"}}) for i in range(200)]
            + [json.dumps({"record_id": f"node_m_{i}", "kind": "entity", "type": "node", "attrs": {"id": f"m{i}"}}) for i in range(200)]
        )
        + "\n",
        encoding="utf-8",
    )
    in_r3_rej10 = tmp_path / "r3_rej10.jsonl"
    in_r3_rej10.write_text(
        "\n".join(
            [json.dumps({"record_id": f"e{i}", "kind": "relation", "type": "edge", "roles": {}}) for i in range(10)]
            + [json.dumps({"record_id": f"node_n_{i}", "kind": "entity", "type": "node", "attrs": {"id": f"n{i}"}}) for i in range(10, 100)]
            + [json.dumps({"record_id": f"node_n_{i + 100}", "kind": "entity", "type": "node", "attrs": {"id": f"n{i + 100}"}}) for i in range(10, 100)]
            + [json.dumps({"record_id": f"node_m_{i}", "kind": "entity", "type": "node", "attrs": {"id": f"m{i}"}}) for i in range(200)]
        )
        + "\n",
        encoding="utf-8",
    )
    in_r4 = tmp_path / "r4_unrelated.jsonl"
    in_r4.write_text(
        json.dumps({"record_id": "unrel_1", "kind": "entity", "type": "node", "attrs": {"id": "U1"}}) + "\n",
        encoding="utf-8",
    )

    def _run(db: Path, inp: Path, w: int, out: Path) -> tuple[int, dict]:
        rc = tgv_main(["--policy-bundle", str(bp), "--ingest-jsonl", str(inp), "--triage-db", str(db), "--workers", str(w), "--format", "json", "--json-output", str(out), "--quiet"])
        return rc, json.loads(out.read_text(encoding="utf-8"))["counts"]

    # Scenario A: Release all 200 in R3, then R4 with w=4, 8, 1
    for r4_w in (4, 8, 1):
        db = tmp_path / f"rel_r4w{r4_w}.sqlite"
        assert _run(db, in_r1, 1, tmp_path / f"rel_{r4_w}_r1.json")[0] == 0
        assert _run(db, in_r2, 4, tmp_path / f"rel_{r4_w}_r2.json")[0] == 0
        rc3, c3 = _run(db, in_r3_release_all, 4, tmp_path / f"rel_{r4_w}_r3.json")
        assert rc3 == 0 and c3["deferred"] == 0 and c3["replayed"] == 200 and c3["accepted"] == 600, f"rel R3 r4_w={r4_w}: {c3}"
        rc4, c4 = _run(db, in_r4, r4_w, tmp_path / f"rel_{r4_w}_r4.json")
        assert rc4 == 0 and c4["deferred"] == 0 and c4["replayed"] == 0 and c4["accepted"] == 1 and c4["deferred_from_input"] == 0, f"rel R4 r4_w={r4_w}: {c4}"

    # Scenario B: Reject 10 seed records + release remaining 190 in R3, then R4 with w=4, 8, 1
    for r4_w in (4, 8, 1):
        db = tmp_path / f"rej_r4w{r4_w}.sqlite"
        assert _run(db, in_r1, 1, tmp_path / f"rej_{r4_w}_r1.json")[0] == 0
        assert _run(db, in_r2, 4, tmp_path / f"rej_{r4_w}_r2.json")[0] == 0
        rc3, c3 = _run(db, in_r3_rej10, 4, tmp_path / f"rej_{r4_w}_r3.json")
        assert rc3 == 1 and c3["rejected"] == 10 and c3["replayed"] == 190 and c3["deferred"] == 0, f"rej R3 r4_w={r4_w}: {c3}"
        rc4, c4 = _run(db, in_r4, r4_w, tmp_path / f"rej_{r4_w}_r4.json")
        assert rc4 == 0 and c4["deferred"] == 0 and c4["replayed"] == 0 and c4["rejected"] == 0 and c4["accepted"] == 1 and c4["deferred_from_input"] == 0, f"rej R4 r4_w={r4_w}: {c4}"
