"""Anchor-key partitioned multi-worker DeltaGate using real OS processes (ProcessPoolExecutor)."""

from __future__ import annotations

import time
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

from typedb_graph_validator.bundle import PolicyBundle
from typedb_graph_validator.dag_index import IncrementalDAGIndex
from typedb_graph_validator.engine import DeltaGate
from typedb_graph_validator.fetcher import InMemoryNeighborhoodFetcher
from typedb_graph_validator.models import (
    DeltaBatch,
    DeltaRecord,
    GateVerdict,
    SchemaGapProposal,
    TriageDisposition,
    TriagedRecord,
)
from typedb_graph_validator.store import InMemoryTriageStore, SQLiteTriageStore


def _shard_for_key(key: str, workers: int) -> int:
    return zlib.crc32(key.encode("utf-8")) % workers


def _primary_anchor_key(rec: DeltaRecord) -> str:
    if rec.kind == "relation" and rec.roles:
        first_role = sorted(rec.roles.keys())[0]
        pkeys = rec.roles[first_role]
        if pkeys:
            return pkeys[0]
    if rec.key_value:
        return rec.key_value
    return rec.record_id


def _worker_run_shard(payload: dict[str, Any]) -> dict[str, Any]:
    """Top-level picklable worker executed inside each ProcessPoolExecutor OS process."""
    bundle = PolicyBundle.from_dict(payload["bundle"])
    records = [DeltaRecord.from_dict(d) for d in payload["records"]]
    batch_id = str(payload["batch_id"])
    known_keys: dict[str, str] = dict(payload.get("known_keys") or {})
    shard_db: str | None = payload.get("shard_db")

    store = SQLiteTriageStore(shard_db) if shard_db else InMemoryTriageStore()
    fetcher = InMemoryNeighborhoodFetcher()
    try:
        if known_keys:
            store.record_known_keys(known_keys.items())
        # Disable per-shard DAG cycle enforcement when coordinator runs global cross-shard DAG check
        if payload.get("disable_local_dag"):
            bundle.rbox_rules = dict(bundle.rbox_rules)
            bundle.rbox_rules["acyclic_relations"] = []
        gate = DeltaGate(bundle, store=store, fetcher=fetcher, read_only=bool(payload.get("read_only", False)))
        verdict = gate.validate_batch(DeltaBatch(batch_id=batch_id, records=records))
        return {
            "accepted": [t.to_dict() for t in verdict.accepted],
            "deferred": [t.to_dict() for t in verdict.deferred],
            "quarantined": [t.to_dict() for t in verdict.quarantined],
            "schema_candidates": [t.to_dict() for t in verdict.schema_candidates],
            "rejected": [t.to_dict() for t in verdict.rejected],
            "replayed_verdicts": [t.to_dict() for t in verdict.replayed_verdicts],
            "proposals": [p.to_dict() for p in gate.list_schema_gap_proposals()],
            "top_blocking": gate.top_blocking_dependencies(limit=50),
            "accepted_keys": [
                (t.record.key_value, t.record.type_name)
                for t in verdict.accepted
                if t.record.key_value
            ],
        }
    finally:
        store.close()


def _reconstruct_triaged(d: dict[str, Any]) -> TriagedRecord:
    return TriagedRecord(
        record=DeltaRecord.from_dict(d["record"]),
        disposition=TriageDisposition(d["disposition"]),
        reason_code=str(d["reason_code"]),
        detail=str(d["detail"]),
        rule_id=d.get("rule_id"),
        missing_deps=list(d.get("missing_deps") or []),
        mus=list(d.get("mus") or []),
        conflicting_ids=list(d.get("conflicting_ids") or []),
        schema_gap_signature=d.get("schema_gap_signature"),
        replayed_count=int(d.get("replayed_count", 0)),
    )


class PartitionedDeltaGate:
    """Multi-process anchor-key partitioned TGV gate with coordinator-level global DAG check."""

    def __init__(
        self,
        bundle: PolicyBundle,
        *,
        workers: int = 2,
        triage_dir: str | Path | None = None,
        read_only: bool = False,
    ) -> None:
        self.bundle = bundle
        self.workers = max(1, int(workers))
        self.read_only = bool(read_only)
        self.triage_dir = Path(triage_dir) if triage_dir is not None else None
        if self.triage_dir is not None:
            self.triage_dir.mkdir(parents=True, exist_ok=True)
        self._coord_store = (
            SQLiteTriageStore(self.triage_dir / "coordinator.sqlite")
            if self.triage_dir is not None
            else InMemoryTriageStore()
        )
        og = bundle.owl_import_guards or bundle.rbox_rules.get("owl_import_guards") or {}
        self._allow_reflexive_rels: frozenset[str] = frozenset(
            str(r) for r in (og.get("allow_reflexive_relations") or ())
        )
        self._dag_index = IncrementalDAGIndex()
        for rel, src, dst in self._coord_store.load_dag_edges():
            self._dag_index.add_edge(rel, src, dst, allow_reflexive=(rel in self._allow_reflexive_rels))
        self._known_keys: dict[str, str] = {}
        self._proposals: dict[str, SchemaGapProposal] = {}
        self._blocking_counter: Counter[str] = Counter()
        self._acyclic_by_rel: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for rule in bundle.rbox_rules.get("acyclic_relations") or []:
            root = str(rule["relation"])
            for tname, info in bundle.types.items():
                if not info.get("abstract", False) and root in (info.get("ancestors") or []):
                    self._acyclic_by_rel[tname].append(rule)

    def _merge_proposal_dicts(self, prop_dicts: list[dict[str, Any]]) -> None:
        for pd in prop_dicts:
            sig = pd["signature"]
            if sig not in self._proposals:
                self._proposals[sig] = SchemaGapProposal(
                    signature=sig,
                    gap_kind=pd["gap_kind"],
                    target=pd["target"],
                    occurrences=int(pd["occurrences"]),
                    sample_record_ids=list(pd["sample_record_ids"][:5]),
                    sample_values=list(pd["sample_values"][:10]),
                    proposed_tql=pd["proposed_tql"],
                    is_relaxing_or_additive=bool(pd.get("is_relaxing_or_additive", True)),
                )
            else:
                ex = self._proposals[sig]
                ex.occurrences += int(pd["occurrences"])
                for sid in pd["sample_record_ids"]:
                    if len(ex.sample_record_ids) < 5 and sid not in ex.sample_record_ids:
                        ex.sample_record_ids.append(sid)
                for sv in pd["sample_values"]:
                    if len(ex.sample_values) < 10 and sv not in ex.sample_values:
                        ex.sample_values.append(sv)

    def _fill_key_value(self, rec: DeltaRecord) -> None:
        if rec.key_value:
            return
        for kattr in self.bundle.key_attrs.get(rec.type_name, []):
            vals = rec.attributes.get(kattr)
            if vals:
                rec.key_value = str(vals[0])
                return

    def validate_batch(self, batch: DeltaBatch) -> GateVerdict:
        """Validate ``batch`` across ``self.workers`` real OS worker processes with global DAG safety."""
        t0 = time.perf_counter()
        verdict = GateVerdict(batch_id=batch.batch_id, schema_hash=self.bundle.schema_hash)
        bundle_dict = self.bundle.to_dict()

        for rec in batch.records:
            self._fill_key_value(rec)

        entities = [r for r in batch.records if r.kind == "entity"]
        relations = [r for r in batch.records if r.kind == "relation"]

        self._proposals.clear()
        self._blocking_counter.clear()

        def _shard_db(idx: int) -> str | None:
            if self.triage_dir is None:
                return None
            return str(self.triage_dir / f"shard_{idx}.sqlite")

        with ProcessPoolExecutor(max_workers=self.workers) as pool:
            # Stage 1: Partition entities by key across OS workers
            if entities:
                ent_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
                for rec in entities:
                    sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                    ent_shards[sid].append(rec.to_dict())
                futures = [
                    pool.submit(
                        _worker_run_shard,
                        {
                            "bundle": bundle_dict,
                            "records": recs,
                            "batch_id": f"{batch.batch_id}:e{sid}",
                            "known_keys": self._known_keys,
                            "shard_db": _shard_db(sid),
                            "disable_local_dag": True,
                            "read_only": self.read_only,
                        },
                    )
                    for sid, recs in sorted(ent_shards.items())
                ]
                for fut in futures:
                    res = fut.result()
                    for k, tname in res["accepted_keys"]:
                        self._known_keys[k] = tname
                    verdict.accepted.extend(_reconstruct_triaged(d) for d in res["accepted"])
                    verdict.deferred.extend(_reconstruct_triaged(d) for d in res["deferred"])
                    verdict.quarantined.extend(_reconstruct_triaged(d) for d in res["quarantined"])
                    verdict.schema_candidates.extend(_reconstruct_triaged(d) for d in res["schema_candidates"])
                    verdict.rejected.extend(_reconstruct_triaged(d) for d in res["rejected"])
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                    self._merge_proposal_dicts(res["proposals"])

            # Stage 2: Partition relations by anchor player key across OS workers (seeing ALL Stage 1 entity keys!)
            rel_accepted_candidates: list[TriagedRecord] = []
            if relations:
                rel_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
                for rec in relations:
                    sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                    rel_shards[sid].append(rec.to_dict())
                futures = [
                    pool.submit(
                        _worker_run_shard,
                        {
                            "bundle": bundle_dict,
                            "records": recs,
                            "batch_id": f"{batch.batch_id}:r{sid}",
                            "known_keys": self._known_keys,
                            "shard_db": _shard_db(sid),
                            "disable_local_dag": True,
                            "read_only": self.read_only,
                        },
                    )
                    for sid, recs in sorted(rel_shards.items())
                ]
                for fut in futures:
                    res = fut.result()
                    rel_accepted_candidates.extend(_reconstruct_triaged(d) for d in res["accepted"])
                    verdict.deferred.extend(_reconstruct_triaged(d) for d in res["deferred"])
                    verdict.quarantined.extend(_reconstruct_triaged(d) for d in res["quarantined"])
                    verdict.schema_candidates.extend(_reconstruct_triaged(d) for d in res["schema_candidates"])
                    verdict.rejected.extend(_reconstruct_triaged(d) for d in res["rejected"])
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                    self._merge_proposal_dicts(res["proposals"])
                    for dep, cnt in res["top_blocking"]:
                        self._blocking_counter[dep] += int(cnt)

            # Coordinator-level GLOBAL acyclic DAG check across ALL shards (persisted in SQLite!)
            dag_edges_by_rel: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
            for tr in rel_accepted_candidates:
                rec = tr.record
                for rule in self._acyclic_by_rel.get(rec.type_name, []):
                    rk = str(rule["relation"])
                    for u in rec.roles.get(str(rule["from_role"])) or []:
                        for v in rec.roles.get(str(rule["to_role"])) or []:
                            dag_edges_by_rel[rk].append((rec.record_id, u, v))

            cyclic_ids: dict[str, tuple[str, list[str]]] = {}
            for rk, edges in dag_edges_by_rel.items():
                allow_ref = rk in self._allow_reflexive_rels
                for bad_id, path in self._dag_index.check_batch(rk, edges, allow_reflexive=allow_ref).items():
                    cyclic_ids[bad_id] = (rk, path)

            new_dag_edges: list[tuple[str, str, str]] = []
            for tr in rel_accepted_candidates:
                rec = tr.record
                if rec.record_id in cyclic_ids:
                    rk, path = cyclic_ids[rec.record_id]
                    rej = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="dag_cycle_violation",
                        detail=f"Adding '{rec.record_id}' introduces cross-shard cycle on '{rk}': {' -> '.join(path)}.",
                        rule_id=f"acyclic_{rk}",
                        replayed_count=tr.replayed_count,
                    )
                    verdict.rejected.append(rej)
                    self._coord_store.record_rejected(rej)
                else:
                    verdict.accepted.append(tr)
                    for rule in self._acyclic_by_rel.get(rec.type_name, []):
                        rk = str(rule["relation"])
                        allow_ref = bool(rule.get("allow_reflexive", False)) or (rk in self._allow_reflexive_rels)
                        for u in rec.roles.get(str(rule["from_role"])) or []:
                            for v in rec.roles.get(str(rule["to_role"])) or []:
                                if allow_ref and u == v:
                                    continue
                                self._dag_index.add_edge(rk, u, v, allow_reflexive=allow_ref)
                                new_dag_edges.append((rk, u, v))
            if new_dag_edges:
                self._coord_store.record_dag_edges(new_dag_edges)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        verdict.stats = {
            "workers": self.workers,
            "read_only": self.read_only,
            "input_records": len(batch.records),
            "elapsed_ms": round(elapsed_ms, 2),
            "edges_per_sec": round(len(batch.records) / max(elapsed_ms / 1000.0, 1e-6), 1),
        }
        return verdict

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        return sorted(
            (p for p in self._proposals.values() if p.occurrences >= min_occurrences),
            key=lambda p: (-p.occurrences, p.signature),
        )

    def top_blocking_dependencies(self, limit: int = 20) -> list[tuple[str, int]]:
        return sorted(self._blocking_counter.items(), key=lambda x: (-x[1], x[0]))[: max(0, int(limit))]

    def close(self) -> None:
        self._coord_store.close()
