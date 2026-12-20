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
