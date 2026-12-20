"""Zero-mock tests for the 3 universal P0 upgrades in TGV:
1. --read-only / read_only=True audit mode (forbids live commit, disables auto-replay)
2. Fail-fast OWL guard attribute validation + default_epistemic_level class-only mode + allow_reflexive_relations
3. Fail-closed strict_unknown_owl_forms (both census gate and record-level REJECT)
"""

from __future__ import annotations

import copy
from pathlib import Path

import pytest

from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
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


def _clone_bundle(path: Path) -> PolicyBundle:
    return PolicyBundle.from_dict(copy.deepcopy(load_policy_bundle(path).to_dict()))


def test_read_only_mode_forbids_commit_and_disables_auto_replay(tmp_path: Path) -> None:
    bundle = _clone_bundle(TRAP_BUNDLE_PATH)
    stream = tmp_path / "ro_stream.jsonl"
    stream.write_text('{"id":"c1","kind":"entity","type":"ontology_concept","attrs":{"concept_id":"A"}}\n', encoding="utf-8")

    # 1. CLI refuses --read-only + --commit-live with exit code 2
    rc = tgv_main(
        [
            "--policy-bundle",
            str(TRAP_BUNDLE_PATH),
            "--ingest-jsonl",
            str(stream),
            "--read-only",
            "--commit-live",
            "--quiet",
        ]
    )
    assert rc == 2

    # 2. run_graph_validation refuses commit_live_callback when read_only=True
    with pytest.raises(ValueError, match="--read-only cannot be combined with --commit-live"):
        run_graph_validation(
            bundle,
            stream,
            read_only=True,
            commit_live_callback=lambda _acc: (0, []),
        )

    # 3. DeltaGate(..., read_only=True) parks deferred edges WITHOUT auto-replaying when deps arrive
    store = SQLiteTriageStore(tmp_path / "ro_gate.sqlite")
    gate = DeltaGate(bundle, store=store, read_only=True)
    try:
        v1 = gate.validate_batch(
            DeltaBatch(
                "ro1",
                [
                    DeltaRecord.from_dict(
                        {
                            "id": "rel_early",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "E1", "epistemic_level": "tbox_class", "quantifier": "some"},
                            "roles": {"whole": "Face", "part": "Skin"},
                        }
                    )
                ],
            )
        )
        assert len(v1.deferred) == 1
        assert v1.stats["read_only"] is True

        v2 = gate.validate_batch(
            DeltaBatch(
                "ro2",
                [
                    DeltaRecord.from_dict({"id": "c_face", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Face"}}),
                    DeltaRecord.from_dict({"id": "c_skin", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Skin"}}),
                ],
            )
        )
        assert len(v2.accepted) == 2
        assert v2.replayed_verdicts == []
        assert gate.store.counts()["deferred"] == 1
        assert store.counts()["deferred"] == 0
    finally:
        store.close()


def test_fail_fast_missing_guard_attr_and_class_only_default_mode(tmp_path: Path) -> None:
    # 1. Explicit nonexistent attribute name MUST fail fast with ValueError (never silently no-op)
    bad_bundle = _clone_bundle(TRAP_BUNDLE_PATH)
    bad_bundle.owl_import_guards["epistemic_level_attr"] = "does_not_exist_attr"
    with pytest.raises(ValueError, match="epistemic_level_attr=does_not_exist_attr"):
        DeltaGate(bad_bundle)

    # 2. Schema WITHOUT epistemic_level attribute fails fast unless default_epistemic_level is set
    no_ep_bundle = _clone_bundle(TRAP_BUNDLE_PATH)
    no_ep_bundle.types.pop("epistemic_level", None)
    for owns_map in no_ep_bundle.effective_owns.values():
        owns_map.pop("epistemic_level", None)
    no_ep_bundle.owl_import_guards.pop("epistemic_level_attr", None)
    no_ep_bundle.owl_import_guards.pop("default_epistemic_level", None)
    with pytest.raises(ValueError, match="trap 1 active.*epistemic_level.*not in the schema"):
        DeltaGate(no_ep_bundle)

    # 3. Setting default_epistemic_level="tbox_class" enables class-only mode WITHOUT epistemic_level attr
    no_ep_bundle.owl_import_guards["default_epistemic_level"] = "tbox_class"
    store = SQLiteTriageStore(tmp_path / "class_only.sqlite")
    gate = DeltaGate(no_ep_bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "co1",
                [
                    DeltaRecord.from_dict({"id": "c_face", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Face"}}),
                    DeltaRecord.from_dict({"id": "c_skin", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "Skin"}}),
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_no_ep",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "HP1", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"whole": "Face", "part": "Skin"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_bad_inv",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO1", "quantifier": "some", "provenance_op": "owl_inverse_materialized"},
                            "roles": {"part": "Skin", "whole": "Face"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_mirror",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO2", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"part": "Skin", "whole": "Face"},
                        }
                    ),
                ],
            )
        )
        assert [t.record.record_id for t in v.rejected] == ["po_bad_inv"]
        assert v.rejected[0].reason_code == "tbox_existential_inversion"
        assert [t.record.record_id for t in v.quarantined] == ["po_mirror"]
        assert v.quarantined[0].reason_code == "suspected_existential_inversion"
    finally:
        store.close()


def test_allow_reflexive_part_of_skips_self_loop_but_catches_real_cycle(tmp_path: Path) -> None:
    bundle = _clone_bundle(TRAP_BUNDLE_PATH)
    bundle.owl_import_guards["allow_reflexive_relations"] = ["part_of"]
    store = SQLiteTriageStore(tmp_path / "reflexive.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "ref1",
                [
                    DeltaRecord.from_dict({"id": "c_a", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "NodeA"}}),
                    DeltaRecord.from_dict({"id": "c_b", "kind": "entity", "type": "ontology_concept", "attrs": {"concept_id": "NodeB"}}),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_self_ok",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_SELF", "epistemic_level": "tbox_class", "quantifier": "some"},
                            "roles": {"part": "NodeA", "whole": "NodeA"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_ab",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_AB", "epistemic_level": "tbox_class", "quantifier": "some"},
                            "roles": {"part": "NodeA", "whole": "NodeB"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_ba_cyc",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_BA", "epistemic_level": "tbox_class", "quantifier": "some"},
                            "roles": {"part": "NodeB", "whole": "NodeA"},
                        }
                    ),
                ],
            )
        )
        assert "po_self_ok" in [t.record.record_id for t in v.accepted]
        assert "po_ab" in [t.record.record_id for t in v.accepted]
        assert [t.record.record_id for t in v.rejected] == ["po_ba_cyc"]
        assert v.rejected[0].reason_code == "dag_cycle_violation"
    finally:
        store.close()


def test_strict_unknown_owl_forms_fail_closed_census_and_record(tmp_path: Path) -> None:
    # 1. Fail fast at init if census reports unsupported OWL form under strict_unknown_owl_forms=True
    b1 = _clone_bundle(TRAP_BUNDLE_PATH)
    b1.owl_import_guards["strict_unknown_owl_forms"] = True
    b1.owl_import_guards["owl_axiom_census"] = {"gci_axioms": 2, "cardinality_restrictions": 0}
    with pytest.raises(ValueError, match="gci_axioms"):
        DeltaGate(b1)

    # 2. Allowlisting gci_axioms passes init; unknown record axiom_form is REJECTed immediately (never DEFER/QUARANTINE)
    b2 = _clone_bundle(TRAP_BUNDLE_PATH)
    b2.types["axiom_form"] = {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "ancestors": ["axiom_form"]}
    b2.effective_owns["has_part"]["axiom_form"] = {
        "card": "0..1",
        "min_card": 0,
        "max_card": 1,
        "key": False,
        "unique": False,
        "values": None,
        "regex": None,
        "range": None,
        "value_type": "string",
    }
    b2.owl_import_guards["strict_unknown_owl_forms"] = True
    b2.owl_import_guards["allowed_owl_forms"] = ["gci_axioms"]
    b2.owl_import_guards["owl_axiom_census"] = {"gci_axioms": 2}
    store = SQLiteTriageStore(tmp_path / "strict_forms.sqlite")
    gate = DeltaGate(b2, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "sf1",
                [
                    DeltaRecord.from_dict(
                        {
                            "id": "rel_unknown_form",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {
                                "edge_id": "UF1",
                                "epistemic_level": "tbox_class",
                                "quantifier": "some",
                                "axiom_form": "has_value_restriction",
                            },
                            # Missing players intentionally — MUST still REJECT, never DEFER!
                            "roles": {"whole": "MissingA", "part": "MissingB"},
                        }
                    )
                ],
            )
        )
        assert v.deferred == []
        assert v.quarantined == []
        assert [t.record.record_id for t in v.rejected] == ["rel_unknown_form"]
        assert v.rejected[0].disposition is TriageDisposition.REJECT
        assert v.rejected[0].reason_code == "owl_strict_unknown_form"
    finally:
        store.close()
