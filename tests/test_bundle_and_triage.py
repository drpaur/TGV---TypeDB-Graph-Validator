"""Tests for TGV Policy Bundle loading, 5-way triage, dependency auto-replay, SQLite persistence, and throughput."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from typedb_graph_validator import (
    DeltaBatch,
    DeltaGate,
    DeltaRecord,
    InMemoryNeighborhoodFetcher,
    InMemoryTriageStore,
    PolicyBundle,
    SQLiteTriageStore,
    TriageDisposition,
    load_policy_bundle,
    save_policy_bundle,
)


def _sample_bundle_dict() -> dict:
    return {
        "bundle_version": "1.0",
        "schema_hash": "a" * 64,
        "types": {
            "item_id": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": None, "values": None, "range": None, "ancestors": ["item_id"]},
            "code": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": "C[0-9]{3}", "values": None, "range": None, "ancestors": ["code"]},
            "status": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": None, "values": ["draft", "verified", "derived"], "range": None, "ancestors": ["status"]},
            "author": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": None, "values": None, "range": None, "ancestors": ["author"]},
            "notes": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": None, "values": None, "range": None, "ancestors": ["notes"]},
            "lo_val": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "integer", "regex": None, "values": None, "range": "0..1000", "ancestors": ["lo_val"]},
            "hi_val": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "integer", "regex": None, "values": None, "range": "0..1000", "ancestors": ["hi_val"]},
            "ctx": {"kind": "attribute", "abstract": False, "sub": None, "value_type": "string", "regex": None, "values": None, "range": None, "ancestors": ["ctx"]},
            "node": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["node"]},
            "extra_node": {"kind": "entity", "abstract": False, "sub": None, "ancestors": ["extra_node"]},
            "part_of": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["part_of"]},
            "precedes": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["precedes"]},
            "supports": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["supports"]},
            "opposes": {"kind": "relation", "abstract": False, "sub": None, "ancestors": ["opposes"]},
        },
        "effective_owns": {
            "node": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
                "code": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": "C[0-9]{3}", "range": None, "value_type": "string"},
                "status": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": ["draft", "verified", "derived"], "regex": None, "range": None, "value_type": "string"},
                "author": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
                "notes": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
                "lo_val": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": "0..1000", "value_type": "integer"},
                "hi_val": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": "0..1000", "value_type": "integer"},
            },
            "extra_node": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
            },
            "part_of": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
            },
            "precedes": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
            },
            "supports": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
                "ctx": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
            },
            "opposes": {
                "item_id": {"card": "1..1", "min_card": 1, "max_card": 1, "key": True, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
                "ctx": {"card": "0..1", "min_card": 0, "max_card": 1, "key": False, "unique": False, "values": None, "regex": None, "range": None, "value_type": "string"},
            },
        },
        "effective_roles": {
            "part_of": {
                "part": {"declaring_rel": "part_of", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
                "whole": {"declaring_rel": "part_of", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
            },
            "precedes": {
                "before": {"declaring_rel": "precedes", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
                "after": {"declaring_rel": "precedes", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
            },
            "supports": {
                "source": {"declaring_rel": "supports", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
                "target": {"declaring_rel": "supports", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
            },
            "opposes": {
                "source": {"declaring_rel": "opposes", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
                "target": {"declaring_rel": "opposes", "overrides": None, "min_card": 1, "max_card": 1, "allowed_players": ["node"]},
            },
        },
        "role_ancestors": {
            "part_of": {"part": ["part"], "whole": ["whole"]},
            "precedes": {"before": ["before"], "after": ["after"]},
            "supports": {"source": ["source"], "target": ["target"]},
            "opposes": {"source": ["source"], "target": ["target"]},
        },
        "key_attrs": {
            "node": ["item_id"],
            "extra_node": ["item_id"],
            "part_of": ["item_id"],
            "precedes": ["item_id"],
            "supports": ["item_id"],
            "opposes": ["item_id"],
        },
        "rbox_rules": {
            "conditional_owns": [
                {"id": "verified_needs_author", "owner": "node", "when_attr": "status", "when_equals": "verified", "require_attrs": ["author"], "disposition": "REJECT", "message": "Verified nodes must specify author."}
            ],
            "numeric_comparisons": [
                {"id": "lo_le_hi", "owner": "node", "attr_lo": "lo_val", "attr_hi": "hi_val", "op": "<=", "message": "lo_val must be <= hi_val."}
            ],
            "irreflexive_relations": [
                {"id": "no_self_part_of", "relation": "part_of", "roles": ["part", "whole"], "disposition": "REJECT"}
            ],
            "asymmetric_relations": [
                {"id": "precedes_asym", "relation": "precedes", "roles": ["before", "after"], "disposition": "REJECT", "message": "precedes must be asymmetric."}
            ],
            "acyclic_relations": [
                {"id": "part_of_dag", "relation": "part_of", "from_role": "part", "to_role": "whole", "disposition": "REJECT"}
            ],
            "mutually_exclusive_relations": [
                {"id": "supports_vs_opposes", "rel_a": "supports", "rel_b": "opposes", "match_roles": [["source", "source"], ["target", "target"]], "context_attrs": ["ctx"], "disposition": "QUARANTINE", "message": "Conflicting supports/opposes claim in identical context."}
            ],
            "asp_rules": "",
        },
        "attribute_projection": {
            "categorical": ["ctx", "status"],
            "presence_only": ["author"],
            "numeric": ["hi_val", "lo_val"],
            "dropped_for_asp": ["code", "item_id", "notes"],
        },
    }


def test_bundle_roundtrip_and_drift_check(tmp_path: Path) -> None:
    b = PolicyBundle.from_dict(_sample_bundle_dict())
    fp = save_policy_bundle(b, tmp_path / "b.json")
    loaded = load_policy_bundle(fp)
    assert loaded.schema_hash == b.schema_hash
    with pytest.raises(ValueError, match="Schema hash mismatch"):
        loaded.verify_schema_hash("b" * 64)


def test_five_way_triage_auto_replay_and_blocking_deps(tmp_path: Path) -> None:
    bundle = PolicyBundle.from_dict(_sample_bundle_dict())
    store = SQLiteTriageStore(tmp_path / "triage.sqlite")
    gate = DeltaGate(bundle, store=store, fetcher=InMemoryNeighborhoodFetcher())
    try:
        # Batch 0: out-of-order relation waits on A and B
        v0 = gate.validate_batch(
            DeltaBatch(
                "b0",
                [
                    DeltaRecord.from_dict({"id": "rel_sup_ab_early", "kind": "relation", "type": "supports", "attrs": {"item_id": "R_SUP_AB", "ctx": "global"}, "roles": {"source": "A", "target": "B"}}),
                    DeltaRecord.from_dict({"id": "orphan_1", "kind": "relation", "type": "supports", "attrs": {"item_id": "R_O1", "ctx": "global"}, "roles": {"source": "MISSING_HUB", "target": "A"}}),
                    DeltaRecord.from_dict({"id": "orphan_2", "kind": "relation", "type": "supports", "attrs": {"item_id": "R_O2", "ctx": "global"}, "roles": {"source": "MISSING_HUB", "target": "B"}}),
                ],
            )
        )
        assert len(v0.deferred) == 3
        top_deps = gate.top_blocking_dependencies()
        assert top_deps[0] == ("A", 2) or top_deps[0] == ("B", 2) or top_deps[0] == ("MISSING_HUB", 2)

        # Batch 1: A, B, C, EX1 arrive (unblocking rel_sup_ab_early), plus rejects & schema gaps
        v1 = gate.validate_batch(
            DeltaBatch(
                "b1",
                [
                    DeltaRecord.from_dict({"id": "ent_a", "kind": "entity", "type": "node", "attrs": {"item_id": "A", "code": "C001", "status": "verified", "author": "ed", "lo_val": 10, "hi_val": 20}}),
                    DeltaRecord.from_dict({"id": "ent_b", "kind": "entity", "type": "node", "attrs": {"item_id": "B", "code": "C002", "status": "draft"}}),
                    DeltaRecord.from_dict({"id": "ent_c", "kind": "entity", "type": "node", "attrs": {"item_id": "C", "code": "C003", "status": "draft"}}),
                    DeltaRecord.from_dict({"id": "ent_ex", "kind": "entity", "type": "extra_node", "attrs": {"item_id": "EX1"}}),
                    DeltaRecord.from_dict({"id": "rej_rx", "kind": "entity", "type": "node", "attrs": {"item_id": "R1", "code": "BAD"}}),
                    DeltaRecord.from_dict({"id": "rej_cond", "kind": "entity", "type": "node", "attrs": {"item_id": "R2", "status": "verified"}}),
                    DeltaRecord.from_dict({"id": "rej_num", "kind": "entity", "type": "node", "attrs": {"item_id": "R3", "lo_val": 50, "hi_val": 10}}),
                    DeltaRecord.from_dict({"id": "rej_irref", "kind": "relation", "type": "part_of", "attrs": {"item_id": "PO0"}, "roles": {"part": "A", "whole": "A"}}),
                    DeltaRecord.from_dict({"id": "gap_e1", "kind": "entity", "type": "node", "attrs": {"item_id": "G1", "status": "deprecated"}}),
                    DeltaRecord.from_dict({"id": "gap_e2", "kind": "entity", "type": "node", "attrs": {"item_id": "G2", "status": "deprecated"}}),
                    DeltaRecord.from_dict({"id": "gap_owns", "kind": "entity", "type": "extra_node", "attrs": {"item_id": "G3", "notes": "n"}}),
                    DeltaRecord.from_dict({"id": "gap_plays", "kind": "relation", "type": "supports", "attrs": {"item_id": "RP", "ctx": "global"}, "roles": {"source": "EX1", "target": "B"}}),
                    DeltaRecord.from_dict({"id": "po_ab", "kind": "relation", "type": "part_of", "attrs": {"item_id": "PO1"}, "roles": {"part": "A", "whole": "B"}}),
                    DeltaRecord.from_dict({"id": "po_bc", "kind": "relation", "type": "part_of", "attrs": {"item_id": "PO2"}, "roles": {"part": "B", "whole": "C"}}),
                    DeltaRecord.from_dict({"id": "pr_ab", "kind": "relation", "type": "precedes", "attrs": {"item_id": "PR1"}, "roles": {"before": "A", "after": "B"}}),
                ],
            )
        )
        assert "rel_sup_ab_early" in {r.record.record_id for r in v1.replayed_verdicts if r.disposition == TriageDisposition.ACCEPT}
        assert {"rej_rx", "rej_cond", "rej_num", "rej_irref"} == {r.record.record_id for r in v1.rejected}
        assert {"gap_e1", "gap_e2", "gap_owns", "gap_plays"} == {r.record.record_id for r in v1.schema_candidates}
        # Now MISSING_HUB is the sole top blocker for orphan_1 & orphan_2
        assert gate.top_blocking_dependencies() == [("MISSING_HUB", 2)]

        # Batch 2: DAG cycle, asymmetry REJECT, mutex QUARANTINE, and clean non-conflicting context
        v2 = gate.validate_batch(
            DeltaBatch(
                "b2",
                [
                    DeltaRecord.from_dict({"id": "po_ca", "kind": "relation", "type": "part_of", "attrs": {"item_id": "PO3"}, "roles": {"part": "C", "whole": "A"}}),
                    DeltaRecord.from_dict({"id": "pr_ba", "kind": "relation", "type": "precedes", "attrs": {"item_id": "PR2"}, "roles": {"before": "B", "after": "A"}}),
                    DeltaRecord.from_dict({"id": "op_ab", "kind": "relation", "type": "opposes", "attrs": {"item_id": "OP1", "ctx": "global"}, "roles": {"source": "A", "target": "B"}}),
                    DeltaRecord.from_dict({"id": "op_ok", "kind": "relation", "type": "opposes", "attrs": {"item_id": "OP2", "ctx": "other"}, "roles": {"source": "A", "target": "B"}}),
                ],
            )
        )
        assert {r.record.record_id for r in v2.accepted} == {"op_ok"}
        assert {r.record.record_id for r in v2.rejected} == {"po_ca", "pr_ba"}
        assert {r.record.record_id for r in v2.quarantined} == {"op_ab"}
        assert v2.quarantined[0].conflicting_ids == ["rel_sup_ab_early"]
        assert any("op_ab" in a for a in v2.quarantined[0].mus)

        # Batch 3: Multi-Shot Clingo must NOT leak batch 2 conflicts
        v3 = gate.validate_batch(
            DeltaBatch(
                "b3",
                [
                    DeltaRecord.from_dict({"id": "pr_ac", "kind": "relation", "type": "precedes", "attrs": {"item_id": "PR3"}, "roles": {"before": "A", "after": "C"}}),
                ],
            )
        )
        assert [r.record.record_id for r in v3.accepted] == ["pr_ac"]

        flushed = gate.flush_deferred()
        assert {r.record.record_id for r in flushed} == {"orphan_1", "orphan_2"}
        enum_prop = next(p for p in gate.list_schema_gap_proposals() if p.gap_kind == "missing_enum_value")
        assert enum_prop.occurrences == 2
    finally:
        store.close()


def test_sqlite_persistence_and_inmemory_top_blocking(tmp_path: Path) -> None:
    bundle = PolicyBundle.from_dict(_sample_bundle_dict())
    mem = InMemoryTriageStore()
    gm = DeltaGate(bundle, store=mem)
    gm.validate_batch(DeltaBatch("m1", [DeltaRecord.from_dict({"id": "r1", "kind": "relation", "type": "part_of", "attrs": {"item_id": "P1"}, "roles": {"part": "X", "whole": "Y"}})]))
    assert mem.top_blocking_dependencies() == [("X", 1), ("Y", 1)]

    db = tmp_path / "restart.sqlite"
    s1 = SQLiteTriageStore(db)
    g1 = DeltaGate(bundle, store=s1)
    assert len(g1.validate_batch(DeltaBatch("b1", [DeltaRecord.from_dict({"id": "r_wait", "kind": "relation", "type": "part_of", "attrs": {"item_id": "PO1"}, "roles": {"part": "X", "whole": "Y"}})])).deferred) == 1
    s1.close()

    s2 = SQLiteTriageStore(db)
    g2 = DeltaGate(bundle, store=s2)
    try:
        v2 = g2.validate_batch(
            DeltaBatch(
                "b2",
                [
                    DeltaRecord.from_dict({"id": "ex", "kind": "entity", "type": "node", "attrs": {"item_id": "X"}}),
                    DeltaRecord.from_dict({"id": "ey", "kind": "entity", "type": "node", "attrs": {"item_id": "Y"}}),
                ],
            )
        )
        assert "r_wait" in {r.record.record_id for r in v2.accepted}
    finally:
        s2.close()


def test_throughput_10k_microbatches(tmp_path: Path) -> None:
    bundle = PolicyBundle.from_dict(_sample_bundle_dict())
    store = SQLiteTriageStore(tmp_path / "perf.sqlite")
    gate = DeltaGate(bundle, store=store, fetcher=InMemoryNeighborhoodFetcher())
    try:
        records = [
            DeltaRecord(
                record_id=f"n_{i}",
                kind="entity",
                type_name="node",
                attributes={"item_id": [f"N{i}"], "code": [f"C{i % 1000:03d}"], "status": ["draft"], "notes": ["prose dropped by ASP"]},
            )
            for i in range(10000)
        ]
        t0 = time.perf_counter()
        ok = 0
        for s in range(0, 10000, 2000):
            ok += len(gate.validate_batch(DeltaBatch(f"p_{s}", records[s : s + 2000])).accepted)
        dt = time.perf_counter() - t0
        assert ok == 10000
        assert dt < 15.0, f"10k records took {dt:.2f}s"
    finally:
        store.close()
