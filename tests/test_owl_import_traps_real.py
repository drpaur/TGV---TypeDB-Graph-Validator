"""Zero-mock tests for all 6 OWL/OBO Import-Trap Guards in TGV (real SQLite, Clingo + MUS, live TypeDB 3.14.1)."""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

import pytest

from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
    SQLiteTriageStore,
    TriageDisposition,
    commit_accepted_to_typedb,
    load_policy_bundle,
    verify_live_typedb_schema,
)

ROOT = Path(__file__).resolve().parents[1]
BUNDLE_PATH = ROOT / "examples" / "owl_import_traps" / "policy_bundle.json"
TSV_SCHEMA_PATH = Path(r"E:\AI_P\typedb-schema-validator\examples\owl_import_traps\01_schema.tql")

PORT = 1799
CONTAINER_NAME = "tgv_owl_traps_1799"
DB_NAME = "tgv_owl_traps_tmp"


def _concept(cid: str, label: str = "", okind: str = "class_concept") -> DeltaRecord:
    return DeltaRecord.from_dict(
        {
            "id": f"c_{cid}",
            "kind": "entity",
            "type": "ontology_concept",
            "attrs": {"concept_id": cid, "label": label or cid, "ontological_kind": okind},
        }
    )


def _case(cid: str, okind: str = "individual_instance") -> DeltaRecord:
    return DeltaRecord.from_dict(
        {
            "id": f"e_{cid}",
            "kind": "entity",
            "type": "case_entity",
            "attrs": {"concept_id": cid, "label": cid, "ontological_kind": okind},
        }
    )


def test_trap1_existential_inversion_guard(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap1.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        # Clean existential assertion + rejected materialized inverse + quarantined unconfirmed mirror
        v1 = gate.validate_batch(
            DeltaBatch(
                "t1_b1",
                [
                    _concept("Face"),
                    _concept("Skin"),
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_face_skin",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "HP1", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"whole": "Face", "part": "Skin"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_bad_inv",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_BAD", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "owl_inverse_materialized"},
                            "roles": {"part": "Skin", "whole": "Face"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_mirror_q",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_MIR", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"part": "Skin", "whole": "Face"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_indep_ok",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_OK", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "independently_asserted"},
                            "roles": {"part": "Skin", "whole": "Face"},
                        }
                    ),
                ],
            )
        )
        assert "hp_face_skin" in [t.record.record_id for t in v1.accepted]
        assert "po_indep_ok" in [t.record.record_id for t in v1.accepted]
        assert [t.record.record_id for t in v1.rejected] == ["po_bad_inv"]
        assert v1.rejected[0].reason_code == "tbox_existential_inversion"
        assert [t.record.record_id for t in v1.quarantined] == ["po_mirror_q"]
        assert v1.quarantined[0].reason_code == "suspected_existential_inversion"
        assert v1.quarantined[0].mus
    finally:
        store.close()


def test_trap2_owl_punning_guard(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap2.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "t2",
                [
                    _concept("ReactomeReaction_R1", okind="individual_instance"),  # REJECT: punned URI as individual
                    _concept("ReactomeReaction_R1", okind="punned_dual"),  # ACCEPT as entity
                    _case("mol_a", okind="individual_instance"),
                    _case("mol_b", okind="individual_instance"),
                    DeltaRecord.from_dict(
                        {
                            "id": "sym_bad_pun",
                            "kind": "relation",
                            "type": "instance_symmetric_link",
                            "attrs": {"edge_id": "SY1"},
                            "roles": {"endpoint": ["ReactomeReaction_R1", "mol_a"]},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "sym_ok",
                            "kind": "relation",
                            "type": "instance_symmetric_link",
                            "attrs": {"edge_id": "SY2"},
                            "roles": {"endpoint": ["mol_a", "mol_b"]},
                        }
                    ),
                ],
            )
        )
        assert "sym_ok" in [t.record.record_id for t in v.accepted]
        rej_map = {t.record.record_id: t.reason_code for t in v.rejected}
        assert rej_map["c_ReactomeReaction_R1"] == "owl_punning_violation"
        assert rej_map["sym_bad_pun"] == "owl_punning_violation"
    finally:
        store.close()


def test_trap3_quantifier_and_trivial_satisfaction(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap3.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        # Step A: missing quantifier rejected; PureWaterJet `only` WaterMolecule with NO other edges PASSES (trivial satisfaction!)
        v1 = gate.validate_batch(
            DeltaBatch(
                "t3_b1",
                [
                    _concept("PureWaterJet"),
                    _concept("WaterMolecule"),
                    _concept("OilMolecule"),
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_no_q",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "HP_NOQ", "epistemic_level": "tbox_class"},
                            "roles": {"whole": "PureWaterJet", "part": "WaterMolecule"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_only_water",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "HP_ONLY", "epistemic_level": "tbox_class", "quantifier": "only"},
                            "roles": {"whole": "PureWaterJet", "part": "WaterMolecule"},
                        }
                    ),
                ],
            )
        )
        assert "hp_only_water" in [t.record.record_id for t in v1.accepted]
        assert [t.record.record_id for t in v1.rejected] == ["hp_no_q"]
        assert v1.rejected[0].reason_code == "missing_quantifier"

        # Step B: Adding incompatible OilMolecule part violates `only` restriction -> REJECT + MUS!
        v2 = gate.validate_batch(
            DeltaBatch(
                "t3_b2",
                [
                    DeltaRecord.from_dict(
                        {
                            "id": "hp_bad_oil",
                            "kind": "relation",
                            "type": "has_part",
                            "attrs": {"edge_id": "HP_OIL", "epistemic_level": "tbox_class", "quantifier": "some"},
                            "roles": {"whole": "PureWaterJet", "part": "OilMolecule"},
                        }
                    ),
                ],
            )
        )
        assert [t.record.record_id for t in v2.rejected] == ["hp_bad_oil"]
        assert v2.rejected[0].reason_code == "universal_restriction_violation"
        assert v2.rejected[0].mus
    finally:
        store.close()


def test_trap4_transitivity_and_property_chain_guard(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap4.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "t4",
                [
                    _concept("Nucleus"),
                    _concept("NuclearStructure"),
                    _concept("Cell"),
                    _concept("FacialRegion"),
                    DeltaRecord.from_dict(
                        {
                            "id": "isa_nuc",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "ISA_NUC", "definition_kind": "necessary_only"},
                            "roles": {"subtype": "Nucleus", "supertype": "NuclearStructure"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_only_bad",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_ONLY", "epistemic_level": "tbox_class", "quantifier": "only"},
                            "roles": {"part": "Nucleus", "whole": "Cell"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_ui_bad",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO_UI", "epistemic_level": "abox_instance", "quantifier": "some", "provenance_op": "ui_nav"},
                            "roles": {"part": "Nucleus", "whole": "Cell"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_nuc_cell",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO1", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"part": "Nucleus", "whole": "Cell"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "po_cell_face_bad",
                            "kind": "relation",
                            "type": "part_of",
                            "attrs": {"edge_id": "PO2", "epistemic_level": "tbox_class", "quantifier": "some", "provenance_op": "asserted"},
                            "roles": {"part": "Cell", "whole": "FacialRegion"},
                        }
                    ),
                ],
            )
        )
        rej_map = {t.record.record_id: t for t in v.rejected}
        assert rej_map["po_only_bad"].reason_code == "transitive_non_existential_pollution"
        assert rej_map["po_ui_bad"].reason_code == "transitive_non_existential_pollution"
        assert rej_map["po_cell_face_bad"].reason_code == "property_chain_disjoint_violation"
        assert rej_map["po_cell_face_bad"].mus
    finally:
        store.close()


def test_trap5_negation_disjointness_and_never_in_taxon(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap5.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "t5",
                [
                    _concept("WaterMolecule"),
                    _concept("OilMolecule"),
                    _concept("BadSubstance"),
                    _concept("Prostate"),
                    _concept("SubProstate"),
                    _concept("FemaleOrganism"),
                    DeltaRecord.from_dict(
                        {
                            "id": "tax_bad_pol",
                            "kind": "relation",
                            "type": "in_taxon",
                            "attrs": {"edge_id": "TPOL1", "polarity": "negative"},
                            "roles": {"entity_term": "Prostate", "taxon": "FemaleOrganism"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "ntax_bad_pol",
                            "kind": "relation",
                            "type": "never_in_taxon",
                            "attrs": {"edge_id": "TPOL2", "polarity": "positive"},
                            "roles": {"entity_term": "Prostate", "taxon": "FemaleOrganism"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "isa_bad_w",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "DW1"},
                            "roles": {"subtype": "BadSubstance", "supertype": "WaterMolecule"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "isa_bad_o",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "DW2"},
                            "roles": {"subtype": "BadSubstance", "supertype": "OilMolecule"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "never_prostate_fem",
                            "kind": "relation",
                            "type": "never_in_taxon",
                            "attrs": {"edge_id": "NT1", "polarity": "negative"},
                            "roles": {"entity_term": "Prostate", "taxon": "FemaleOrganism"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "isa_subprostate",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "ISA_SP"},
                            "roles": {"subtype": "SubProstate", "supertype": "Prostate"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "in_taxon_subprostate_fem",
                            "kind": "relation",
                            "type": "in_taxon",
                            "attrs": {"edge_id": "IT_BAD", "polarity": "positive"},
                            "roles": {"entity_term": "SubProstate", "taxon": "FemaleOrganism"},
                        }
                    ),
                ],
            )
        )
        rej_map = {t.record.record_id: t for t in v.rejected}
        assert rej_map["tax_bad_pol"].reason_code == "negative_axiom_polarity_trap"
        assert rej_map["ntax_bad_pol"].reason_code == "negative_axiom_polarity_trap"
        assert rej_map["isa_bad_w"].reason_code == "disjoint_class_violation"
        assert rej_map["isa_bad_w"].mus
        assert rej_map["in_taxon_subprostate_fem"].reason_code == "never_in_taxon_violation"
        assert rej_map["in_taxon_subprostate_fem"].mus
    finally:
        store.close()


def test_trap6_equivalence_preservation_and_classification_gap(tmp_path: Path) -> None:
    bundle = load_policy_bundle(BUNDLE_PATH)
    store = SQLiteTriageStore(tmp_path / "trap6.sqlite")
    gate = DeltaGate(bundle, store=store)
    try:
        v = gate.validate_batch(
            DeltaBatch(
                "t6",
                [
                    _concept("ViralPneumonia"),
                    _concept("Pneumonia"),
                    _concept("Virus"),
                    _case("pat_case_1"),
                    _case("virus_obs_1"),
                    # Flattened equivalentClass -> REJECT
                    DeltaRecord.from_dict(
                        {
                            "id": "vp_flat_bad",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "VP_FLAT", "definition_kind": "necessary_only"},
                            "roles": {"subtype": "ViralPneumonia", "supertype": "Pneumonia"},
                        }
                    ),
                    # N-ary logical_definition preserving genus + differentia -> ACCEPT
                    DeltaRecord.from_dict(
                        {
                            "id": "vp_nary_ok",
                            "kind": "relation",
                            "type": "logical_definition",
                            "attrs": {
                                "edge_id": "VP_LD1",
                                "definition_kind": "necessary_and_sufficient",
                                "property_name": "causative_agent",
                                "quantifier": "some",
                            },
                            "roles": {
                                "defined_class": "ViralPneumonia",
                                "genus": "Pneumonia",
                                "differentia_target": "Virus",
                            },
                        }
                    ),
                    # Patient finding satisfies Pneumonia + causative_agent Virus, lacks ViralPneumonia -> QUARANTINE + MUS
                    DeltaRecord.from_dict(
                        {
                            "id": "pat_is_pneum",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "P_ISA1", "definition_kind": "necessary_only"},
                            "roles": {"subtype": "pat_case_1", "supertype": "Pneumonia"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "obs_is_virus",
                            "kind": "relation",
                            "type": "sub_class_of",
                            "attrs": {"edge_id": "V_ISA1", "definition_kind": "necessary_only"},
                            "roles": {"subtype": "virus_obs_1", "supertype": "Virus"},
                        }
                    ),
                    DeltaRecord.from_dict(
                        {
                            "id": "pat_cause_virus",
                            "kind": "relation",
                            "type": "causative_agent",
                            "attrs": {"edge_id": "CA1", "polarity": "positive"},
                            "roles": {"effect": "pat_case_1", "agent": "virus_obs_1"},
                        }
                    ),
                ],
            )
        )
        assert "vp_nary_ok" in [t.record.record_id for t in v.accepted]
        assert [t.record.record_id for t in v.rejected] == ["vp_flat_bad"]
        assert v.rejected[0].reason_code == "flattened_equivalence_loss"
        assert [t.record.record_id for t in v.quarantined] == ["pat_cause_virus"]
        assert v.quarantined[0].reason_code == "missing_equivalent_classification"
        assert v.quarantined[0].mus
    finally:
        store.close()


@pytest.mark.live
def test_live_owl_import_traps_nary_commit_typedb_3141(tmp_path: Path) -> None:
    from typedb.driver import Credentials, DriverOptions, DriverTlsConfig, TransactionType, TypeDB  # type: ignore[import-untyped]

    bundle = load_policy_bundle(BUNDLE_PATH)
    subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", CONTAINER_NAME, "-p", f"127.0.0.1:{PORT}:1729", "typedb/typedb:3.14.1"],
        check=True,
        capture_output=True,
    )
    try:
        driver = None
        deadline = time.time() + 45.0
        while time.time() < deadline:
            try:
                driver = TypeDB.driver(
                    f"127.0.0.1:{PORT}",
                    Credentials("admin", "password"),
                    DriverOptions(DriverTlsConfig.disabled()),
                )
                break
            except Exception:  # noqa: BLE001
                time.sleep(0.5)
        if driver is None:
            raise RuntimeError(f"TypeDB failed to start on 127.0.0.1:{PORT}")

        try:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.databases.create(DB_NAME)
            with driver.transaction(DB_NAME, TransactionType.SCHEMA) as tx:
                tx.query(TSV_SCHEMA_PATH.read_text(encoding="utf-8")).resolve()
                tx.commit()
            assert verify_live_typedb_schema(driver, DB_NAME, bundle) == []

            store = SQLiteTriageStore(tmp_path / "live_traps.sqlite")
            gate = DeltaGate(bundle, store=store)
            try:
                v = gate.validate_batch(
                    DeltaBatch(
                        "live_nary",
                        [
                            _concept("ViralPneumonia"),
                            _concept("Pneumonia"),
                            _concept("Virus"),
                            _concept("PureWaterJet"),
                            _concept("WaterMolecule"),
                            _concept("Prostate"),
                            _concept("FemaleOrganism"),
                            DeltaRecord.from_dict(
                                {
                                    "id": "ld_vp",
                                    "kind": "relation",
                                    "type": "logical_definition",
                                    "attrs": {
                                        "edge_id": "LD_VP_1",
                                        "definition_kind": "necessary_and_sufficient",
                                        "property_name": "causative_agent",
                                        "quantifier": "some",
                                    },
                                    "roles": {
                                        "defined_class": "ViralPneumonia",
                                        "genus": "Pneumonia",
                                        "differentia_target": "Virus",
                                    },
                                }
                            ),
                            DeltaRecord.from_dict(
                                {
                                    "id": "hp_only_ok",
                                    "kind": "relation",
                                    "type": "has_part",
                                    "attrs": {"edge_id": "HP_ONLY_1", "epistemic_level": "tbox_class", "quantifier": "only"},
                                    "roles": {"whole": "PureWaterJet", "part": "WaterMolecule"},
                                }
                            ),
                            DeltaRecord.from_dict(
                                {
                                    "id": "nt_ok",
                                    "kind": "relation",
                                    "type": "never_in_taxon",
                                    "attrs": {"edge_id": "NT_OK_1", "polarity": "negative"},
                                    "roles": {"entity_term": "Prostate", "taxon": "FemaleOrganism"},
                                }
                            ),
                        ],
                    )
                )
                assert len(v.accepted) == 10
                assert v.rejected == []
                assert v.quarantined == []

                ok_cnt, errs = commit_accepted_to_typedb(driver, DB_NAME, bundle, v.accepted, idempotent=True)
                assert errs == []
                assert ok_cnt == 10
            finally:
                store.close()
        finally:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.close()
    finally:
        subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)
