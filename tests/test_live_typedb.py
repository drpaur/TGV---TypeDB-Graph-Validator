"""Live TypeDB 3.14.1 Docker integration test for TGV (disposable container on 127.0.0.1:1799)."""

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
    TypeDBNeighborhoodFetcher,
    commit_accepted_to_typedb,
    load_policy_bundle,
    verify_live_typedb_schema,
)

PORT = 1799
CONTAINER_NAME = "tgv_live_test_1799"
DB_NAME = "tgv_live_tmp"
TSV_SOCIAL_DIR = Path(r"E:\AI_P\typedb-schema-validator\examples\simple_social")


def _split_blocks(text: str) -> list[str]:
    blocks: list[str] = []
    cur: list[str] = []
    for ln in text.splitlines():
        st = ln.strip()
        if st in ("define", "redefine", "undefine") and cur:
            blocks.append("\n".join(cur))
            cur = [ln]
        else:
            cur.append(ln)
    if cur:
        blocks.append("\n".join(cur))
    return [b for b in blocks if b.strip()]


@pytest.mark.live
def test_live_typedb_schema_verify_fetch_and_conflict(tmp_path: Path) -> None:
    from typedb.driver import Credentials, DriverOptions, DriverTlsConfig, TransactionType, TypeDB  # type: ignore[import-untyped]

    root = Path(__file__).resolve().parents[1]
    bundle = load_policy_bundle(root / "examples" / "simple_social" / "policy_bundle.json")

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

            for fname in ("01_attributes.tql", "02_schema.tql"):
                content = (TSV_SOCIAL_DIR / fname).read_text(encoding="utf-8")
                for blk in _split_blocks(content):
                    with driver.transaction(DB_NAME, TransactionType.SCHEMA) as tx:
                        tx.query(blk).resolve()
                        tx.commit()

            # Verify live catalog matches TSV's compiled policy bundle
            assert verify_live_typedb_schema(driver, DB_NAME, bundle) == []

            fetcher = TypeDBNeighborhoodFetcher(driver, DB_NAME, bundle)
            store1 = SQLiteTriageStore(tmp_path / "live_1.sqlite")
            gate1 = DeltaGate(bundle, store=store1, fetcher=fetcher)
            try:
                v1 = gate1.validate_batch(
                    DeltaBatch(
                        "b1",
                        [
                            DeltaRecord.from_dict({"id": "m1", "kind": "relation", "type": "membership", "attrs": {"link_id": "L1"}, "roles": {"member": "U1", "group": "G1"}}),
                            DeltaRecord.from_dict({"id": "u1", "kind": "entity", "type": "person", "attrs": {"user_id": "U1", "created_at": "2026-01-01T00:00:00", "handle": "@live_1", "email": "live@example.org", "account_tier": "pro"}}),
                            DeltaRecord.from_dict({"id": "g1", "kind": "entity", "type": "community_group", "attrs": {"group_id": "G1", "group_name": "Live Group"}}),
                        ],
                    )
                )
                assert len(v1.accepted) == 3
                c_ok, c_errs = commit_accepted_to_typedb(driver, DB_NAME, bundle, v1.accepted)
                assert c_errs == []
                assert c_ok == 3
            finally:
                store1.close()

            # Fresh gate with empty store resolves U1/G1 AND existing membership directly from live TypeDB!
            store2 = SQLiteTriageStore(tmp_path / "live_2.sqlite")
            gate2 = DeltaGate(bundle, store=store2, fetcher=fetcher)
            try:
                v2 = gate2.validate_batch(
                    DeltaBatch(
                        "b2",
                        [
                            DeltaRecord.from_dict({"id": "adm_c", "kind": "relation", "type": "admin_membership", "attrs": {"link_id": "L2"}, "roles": {"admin": "U1", "group": "G1"}}),
                        ],
                    )
                )
                assert len(v2.quarantined) == 1
                assert v2.stats["db_neighbors_fetched"] == 1
                assert v2.quarantined[0].conflicting_ids == ["L1"]
            finally:
                store2.close()
        finally:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.close()
    finally:
        subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)


def _boot_live_typedb(container_name: str, port: int):
    from typedb.driver import Credentials, DriverOptions, DriverTlsConfig, TypeDB  # type: ignore[import-untyped]

    subprocess.run(["docker", "rm", "-f", container_name], capture_output=True, check=False)
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", container_name, "-p", f"127.0.0.1:{port}:1729", "typedb/typedb:3.14.1"],
        check=True,
        capture_output=True,
    )
    deadline = time.time() + 45.0
    while time.time() < deadline:
        try:
            return TypeDB.driver(
                f"127.0.0.1:{port}",
                Credentials("admin", "password"),
                DriverOptions(DriverTlsConfig.disabled()),
            )
        except Exception:  # noqa: BLE001
            time.sleep(0.5)
    raise RuntimeError(f"TypeDB failed to start on 127.0.0.1:{port}")


def _commit_schema_file(driver, db_name: str, schema_path: Path) -> None:
    from typedb.driver import TransactionType  # type: ignore[import-untyped]

    content = schema_path.read_text(encoding="utf-8")
    for blk in _split_blocks(content):
        with driver.transaction(db_name, TransactionType.SCHEMA) as tx:
            tx.query(blk).resolve()
            tx.commit()


def _count_rows(driver, db_name: str, query: str) -> int:
    from typedb.driver import TransactionType  # type: ignore[import-untyped]

    with driver.transaction(db_name, TransactionType.READ) as tx:
        ans = tx.query(query).resolve()
        return sum(1 for _ in ans.as_concept_rows())


@pytest.mark.live
def test_live_batched_idempotent_put_and_bisect_fallback(tmp_path: Path) -> None:
    from typedb_graph_validator.models import TriageDisposition, TriagedRecord

    root = Path(__file__).resolve().parents[1]
    bundle = load_policy_bundle(root / "examples" / "biomedical_clinical" / "policy_bundle.json")
    bio_schema = Path(r"E:\AI_P\typedb-schema-validator\examples\biomedical_clinical\01_schema.tql")

    driver = _boot_live_typedb(CONTAINER_NAME, PORT)
    try:
        try:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.databases.create(DB_NAME)
            _commit_schema_file(driver, DB_NAME, bio_schema)
            assert verify_live_typedb_schema(driver, DB_NAME, bundle) == []

            ents = [
                DeltaRecord.from_dict(
                    {
                        "id": f"d_{i}",
                        "kind": "entity",
                        "type": "drug",
                        "attrs": {
                            "entity_id": f"DRUG_{i:03d}",
                            "label": f"Drug {i}",
                            "atc_code": f"N06AB{i:02d}",
                        },
                    }
                )
                for i in range(100)
            ]
            conds = [
                DeltaRecord.from_dict(
                    {
                        "id": f"c_{i}",
                        "kind": "entity",
                        "type": "condition",
                        "attrs": {"entity_id": f"COND_{i:03d}", "label": f"Cond {i}"},
                    }
                )
                for i in range(100)
            ]
            rels = [
                DeltaRecord.from_dict(
                    {
                        "id": f"tr_{i}",
                        "kind": "relation",
                        "type": "treats",
                        "attrs": {
                            "edge_id": f"TR_{i:03d}",
                            "population": "adult",
                            "evidence_grade": "high",
                        },
                        "roles": {"agent": f"DRUG_{i:03d}", "target": f"COND_{i:03d}"},
                    }
                )
                for i in range(100)
            ]

            accepted_200 = [
                TriagedRecord(record=r, disposition=TriageDisposition.ACCEPT, reason_code="ok", detail="ok")
                for r in (ents + rels)
            ]
            accepted_conds = [
                TriagedRecord(record=r, disposition=TriageDisposition.ACCEPT, reason_code="ok", detail="ok")
                for r in conds
            ]

            stats_c: dict[str, int] = {}
            ok_c, err_c = commit_accepted_to_typedb(driver, DB_NAME, bundle, accepted_conds, write_batch_size=50, idempotent=True, stats_out=stats_c)
            assert err_c == [] and ok_c == 100

            stats1: dict[str, int] = {}
            ok1, err1 = commit_accepted_to_typedb(driver, DB_NAME, bundle, accepted_200, write_batch_size=50, idempotent=True, stats_out=stats1)
            assert err1 == []
            assert ok1 == 200
            assert stats1["write_tx_count"] <= 6

            # Re-commit exact same 200 records with idempotent `put`: 0 errors and ZERO duplicates in live TypeDB
            stats2: dict[str, int] = {}
            ok2, err2 = commit_accepted_to_typedb(driver, DB_NAME, bundle, accepted_200, write_batch_size=50, idempotent=True, stats_out=stats2)
            assert err2 == []
            assert ok2 == 200
            assert _count_rows(driver, DB_NAME, "match $x isa drug; select $x;") == 100
            assert _count_rows(driver, DB_NAME, "match $r isa treats; select $r;") == 100

            # Bisect fallback test: 20 `insert` (idempotent=False) records with 1 duplicate @key in the middle
            mixed = [
                DeltaRecord.from_dict(
                    {
                        "id": f"new_d_{i}",
                        "kind": "entity",
                        "type": "drug",
                        "attrs": {
                            "entity_id": "DRUG_000" if i == 10 else f"NEW_DRUG_{i:02d}",
                            "label": f"New Drug {i}",
                            "atc_code": f"N05AA{i:02d}",
                        },
                    }
                )
                for i in range(20)
            ]
            mixed_tr = [
                TriagedRecord(record=r, disposition=TriageDisposition.ACCEPT, reason_code="ok", detail="ok")
                for r in mixed
            ]
            stats_b: dict[str, int] = {}
            ok_b, err_b = commit_accepted_to_typedb(
                driver, DB_NAME, bundle, mixed_tr, write_batch_size=20, idempotent=False, stats_out=stats_b
            )
            assert ok_b == 19
            assert len(err_b) == 1
            assert err_b[0][0] == "new_d_10"
            assert stats_b["bisect_fallbacks"] > 0
            assert _count_rows(driver, DB_NAME, "match $x isa drug; select $x;") == 119
        finally:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.close()
    finally:
        subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)


@pytest.mark.live
def test_live_batched_disjunctive_neighborhood_fetcher(tmp_path: Path) -> None:
    from typedb_graph_validator.models import TriageDisposition, TriagedRecord

    root = Path(__file__).resolve().parents[1]
    bundle = load_policy_bundle(root / "examples" / "biomedical_clinical" / "policy_bundle.json")
    bio_schema = Path(r"E:\AI_P\typedb-schema-validator\examples\biomedical_clinical\01_schema.tql")

    driver = _boot_live_typedb(CONTAINER_NAME, PORT)
    try:
        try:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.databases.create(DB_NAME)
            _commit_schema_file(driver, DB_NAME, bio_schema)

            seed_recs: list[DeltaRecord] = []
            for i in range(60):
                seed_recs.append(DeltaRecord.from_dict({"id": f"sd_{i}", "kind": "entity", "type": "drug", "attrs": {"entity_id": f"D_{i:02d}", "label": f"D{i}"}}))
                seed_recs.append(DeltaRecord.from_dict({"id": f"sc_{i}", "kind": "entity", "type": "condition", "attrs": {"entity_id": f"C_{i:02d}", "label": f"C{i}"}}))
                seed_recs.append(
                    DeltaRecord.from_dict(
                        {
                            "id": f"st_{i}",
                            "kind": "relation",
                            "type": "treats",
                            "attrs": {"edge_id": f"ST_{i:02d}", "population": "adult", "evidence_grade": "high"},
                            "roles": {"agent": f"D_{i:02d}", "target": f"C_{i:02d}"},
                        }
                    )
                )
            ok, errs = commit_accepted_to_typedb(
                driver,
                DB_NAME,
                bundle,
                [TriagedRecord(record=r, disposition=TriageDisposition.ACCEPT, reason_code="ok", detail="ok") for r in seed_recs],
                write_batch_size=100,
                idempotent=True,
            )
            assert errs == [] and ok == 180

            fetcher = TypeDBNeighborhoodFetcher(driver, DB_NAME, bundle, chunk_size=100, pair_chunk_size=50)
            store = SQLiteTriageStore(tmp_path / "batched_read.sqlite")
            gate = DeltaGate(bundle, store=store, fetcher=fetcher)
            try:
                incoming = [
                    DeltaRecord.from_dict(
                        {
                            "id": f"contra_{i}",
                            "kind": "relation",
                            "type": "contraindicated_in",
                            "attrs": {"edge_id": f"CO_{i:02d}", "population": "adult", "evidence_grade": "high"},
                            "roles": {"agent": f"D_{i:02d}", "target": f"C_{i:02d}"},
                        }
                    )
                    for i in range(60)
                ]
                # Count ONLY the rule-neighbor batched reads (exclude initial check_existing_keys)
                verdict = gate.validate_batch(DeltaBatch("b_contra_60", incoming))
                assert len(verdict.quarantined) == 60
                assert all(q.mus for q in verdict.quarantined)
                # 60 pairs with pair_chunk_size=50 -> 2 batched disjunctive neighbor reads per relation type
                # plus batched check_existing_keys across 120 keys (6 total instead of 60+ N+1 reads!)
                assert fetcher.read_tx_count <= 6
            finally:
                store.close()
        finally:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.close()
    finally:
        subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)


@pytest.mark.live
def test_live_biomedical_end_to_end_and_patch_commit(tmp_path: Path) -> None:
    import json

    root = Path(__file__).resolve().parents[1]
    bio_dir = root / "examples" / "biomedical_clinical"
    bundle = load_policy_bundle(bio_dir / "policy_bundle.json")
    bio_schema = Path(r"E:\AI_P\typedb-schema-validator\examples\biomedical_clinical\01_schema.tql")
    lines = [ln for ln in (bio_dir / "ingest_stream.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
    all_recs = [DeltaRecord.from_dict(json.loads(ln)) for ln in lines]

    driver = _boot_live_typedb(CONTAINER_NAME, PORT)
    try:
        try:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.databases.create(DB_NAME)
            _commit_schema_file(driver, DB_NAME, bio_schema)

            fetcher = TypeDBNeighborhoodFetcher(driver, DB_NAME, bundle)
            store = SQLiteTriageStore(tmp_path / "bio_live.sqlite")
            gate = DeltaGate(bundle, store=store, fetcher=fetcher)
            try:
                all_accepted = []
                total_replayed = 0
                for idx in range(0, len(all_recs), 12):
                    chunk = all_recs[idx : idx + 12]
                    verdict = gate.validate_batch(DeltaBatch(f"b{idx // 12}", chunk))
                    total_replayed += len(verdict.replayed_verdicts)
                    if verdict.accepted:
                        ok, errs = commit_accepted_to_typedb(
                            driver, DB_NAME, bundle, verdict.accepted, write_batch_size=50, idempotent=True
                        )
                        assert errs == [], f"Live commit errors: {errs}"
                        assert ok == len(verdict.accepted)
                        all_accepted.extend(verdict.accepted)

                assert len(all_accepted) == 18
                assert total_replayed >= 1

                # Commit TGV-emitted proposed_schema_patch.tql directly into live TypeDB 3.14.1!
                proposals = gate.list_schema_gap_proposals()
                assert len(proposals) == 3
                patch_tql = "\n\n".join(p.proposed_tql for p in proposals)
                from typedb.driver import TransactionType  # type: ignore[import-untyped]

                for blk in _split_blocks(patch_tql):
                    with driver.transaction(DB_NAME, TransactionType.SCHEMA) as tx:
                        tx.query(blk).resolve()
                        tx.commit()

                # Now commit the 3 previously schema-gapped records cleanly against the patched live schema!
                gap_ids = {"clm_neonatal_1", "pm_gene_gap_1", "pm_2_card_gap"}
                gap_recs = [r for r in all_recs if r.record_id in gap_ids]
                assert len(gap_recs) == 3
                from typedb_graph_validator.models import TriageDisposition, TriagedRecord

                ok_g, err_g = commit_accepted_to_typedb(
                    driver,
                    DB_NAME,
                    bundle,
                    [TriagedRecord(record=r, disposition=TriageDisposition.ACCEPT, reason_code="ok", detail="ok") for r in gap_recs],
                    idempotent=True,
                )
                assert err_g == []
                assert ok_g == 3
            finally:
                store.close()
        finally:
            if driver.databases.contains(DB_NAME):
                driver.databases.get(DB_NAME).delete()
            driver.close()
    finally:
        subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True, check=False)
