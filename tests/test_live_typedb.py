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
