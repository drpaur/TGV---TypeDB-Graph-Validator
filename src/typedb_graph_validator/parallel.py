"""Anchor-key partitioned multi-worker DeltaGate with persistent ProcessPoolExecutor workers.

Each OS worker keeps its ``DeltaGate``, warmed Multi-Shot Clingo instance, and shard
``TriageStore`` alive across all batches, receiving only incremental ``delta_known_keys``
updates instead of resending the entire key map on every batch.
"""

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
from typedb_graph_validator.store import InMemoryTriageStore, SQLiteTriageStore, _write_exports

# Per-worker persistent state (initialized once per OS process)
_WORKER_GATE: DeltaGate | None = None
_WORKER_STORE: Any = None
_WORKER_SHARD_ID: int = -1
_WORKER_ACYCLIC_TYPES: frozenset[str] = frozenset()
_WORKER_PLAYABLE_TYPES: frozenset[str] = frozenset()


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


def _init_worker(
    bundle_dict: dict[str, Any],
    shard_db_base: str | None,
    read_only: bool,
    sid: int,
    acyclic_rel_types: set[str],
    playable_types: set[str],
) -> None:
    """Initialize a persistent worker process bound 1-to-1 to shard ``sid``."""
    global _WORKER_GATE, _WORKER_STORE, _WORKER_SHARD_ID, _WORKER_ACYCLIC_TYPES, _WORKER_PLAYABLE_TYPES
    _WORKER_SHARD_ID = int(sid)
    _WORKER_ACYCLIC_TYPES = frozenset(acyclic_rel_types)
    _WORKER_PLAYABLE_TYPES = frozenset(playable_types)
    bundle = PolicyBundle.from_dict(bundle_dict)
    # Disable per-shard DAG cycle enforcement: coordinator enforces global cross-shard DAG
    bundle.rbox_rules = dict(bundle.rbox_rules)
    bundle.rbox_rules["acyclic_relations"] = []
    if shard_db_base is not None:
        shard_path = Path(shard_db_base) / f"shard_{_WORKER_SHARD_ID}.sqlite"
        _WORKER_STORE = SQLiteTriageStore(shard_path, read_only=read_only)
    else:
        _WORKER_STORE = InMemoryTriageStore()
    fetcher = InMemoryNeighborhoodFetcher()
    _WORKER_GATE = DeltaGate(bundle, store=_WORKER_STORE, fetcher=fetcher, read_only=read_only)


def _worker_validate_shard(payload: dict[str, Any]) -> dict[str, Any]:
    """Run one batch slice on the worker's persistent ``DeltaGate`` using delta ``known_keys``."""
    global _WORKER_GATE, _WORKER_STORE
    assert _WORKER_GATE is not None and _WORKER_STORE is not None
    delta_keys: list[tuple[str, str]] = payload.get("delta_known_keys") or []
    if delta_keys:
        _WORKER_STORE.record_known_keys(delta_keys)
    records = [DeltaRecord.from_dict(d) for d in payload["records"]]
    batch_id = str(payload["batch_id"])
    return_accepted = bool(payload.get("return_accepted", True))
    verdict = _WORKER_GATE.validate_batch(DeltaBatch(batch_id=batch_id, records=records))
    if return_accepted:
        acc_list = [t.to_dict() for t in verdict.accepted]
        dag_acc = [t.to_dict() for t in verdict.accepted if t.record.type_name in _WORKER_ACYCLIC_TYPES]
        acc_keys = [
            (t.record.key_value, t.record.type_name)
            for t in verdict.accepted
            if t.record.key_value
        ]
        replayed_list = [t.to_dict() for t in verdict.replayed_verdicts]
    else:
        acc_list = []
        dag_acc = [t.to_dict() for t in verdict.accepted if t.record.type_name in _WORKER_ACYCLIC_TYPES]
        acc_keys = [
            (t.record.key_value, t.record.type_name)
            for t in verdict.accepted
            if t.record.key_value and (t.record.kind == "entity" or t.record.type_name in _WORKER_PLAYABLE_TYPES)
        ]
        replayed_list = []
    return {
        "shard_id": _WORKER_SHARD_ID,
        "accepted": acc_list,
        "accepted_count": len(verdict.accepted),
        "dag_accepted": dag_acc,
        "deferred": [t.to_dict() for t in verdict.deferred],
        "quarantined": [t.to_dict() for t in verdict.quarantined],
        "schema_candidates": [t.to_dict() for t in verdict.schema_candidates],
        "rejected": [t.to_dict() for t in verdict.rejected],
        "replayed_verdicts": replayed_list,
        "replayed_count": len(verdict.replayed_verdicts),
        "proposals": [p.to_dict() for p in _WORKER_GATE.list_schema_gap_proposals()],
        "top_blocking": _WORKER_GATE.top_blocking_dependencies(limit=50),
        "accepted_keys": acc_keys,
    }


def _worker_flush_deferred(_unused: int) -> list[dict[str, Any]]:
    assert _WORKER_GATE is not None
    return [t.to_dict() for t in _WORKER_GATE.flush_deferred()]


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
    """Multi-process persistent-worker TGV gate with coordinator-level global DAG check."""

    def __init__(
        self,
        bundle: PolicyBundle,
        *,
        workers: int = 2,
        triage_dir: str | Path | None = None,
        read_only: bool = False,
        track_exports: bool = True,
    ) -> None:
        self.bundle = bundle
        self.workers = max(1, int(workers))
        self.read_only = bool(read_only)
        self.track_exports = bool(track_exports)
        self.triage_dir = Path(triage_dir) if triage_dir is not None else None
        if self.triage_dir is not None and not self.read_only:
            self.triage_dir.mkdir(parents=True, exist_ok=True)
        self._coord_store = (
            SQLiteTriageStore(self.triage_dir / "coordinator.sqlite", read_only=self.read_only)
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
        self._pending_delta_keys: list[tuple[str, str]] = []
        self._proposals: dict[str, SchemaGapProposal] = {}
        self._blocking_counter: Counter[str] = Counter()
        self._all_deferred: list[TriagedRecord] = []
        self._all_quarantined: list[TriagedRecord] = []
        self._all_rejected: list[TriagedRecord] = []
        self._acyclic_by_rel: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._dag_rule_id_by_rel: dict[str, str] = {}
        for rule in bundle.rbox_rules.get("acyclic_relations") or []:
            root = str(rule["relation"])
            self._dag_rule_id_by_rel.setdefault(root, str(rule.get("id") or f"acyclic_{root}"))
            for tname, info in bundle.types.items():
                if not info.get("abstract", False) and root in (info.get("ancestors") or []):
                    self._acyclic_by_rel[tname].append(rule)

        acyclic_rel_types = set(self._acyclic_by_rel.keys())
        playable_types = {
            tname
            for tname, info in bundle.types.items()
            if info.get("kind") == "entity" or bool(info.get("plays"))
        }
        playable_types.update(bundle.effective_plays_max_cards.keys())
        # Also include any relation type that can appear as a role player in effective_roles
        for rmap in bundle.effective_roles.values():
            for rmeta in rmap.values():
                if isinstance(rmeta, dict):
                    for pt in rmeta.get("players") or ():
                        playable_types.add(str(pt))

        # 1-to-1 persistent worker pools initialized ONCE per PartitionedDeltaGate lifetime
        import multiprocessing

        ctx = multiprocessing.get_context("spawn")
        b_dict = self.bundle.to_dict()
        db_base = str(self.triage_dir) if self.triage_dir is not None else None
        self._pools: list[ProcessPoolExecutor] = [
            ProcessPoolExecutor(
                max_workers=1,
                mp_context=ctx,
                initializer=_init_worker,
                initargs=(b_dict, db_base, self.read_only, sid, acyclic_rel_types, playable_types),
            )
            for sid in range(self.workers)
        ]
        self._key_log: list[tuple[str, str]] = []
        self._worker_cursor: dict[int, int] = {sid: 0 for sid in range(self.workers)}

    def _merge_proposal_dicts(self, prop_dicts: list[dict[str, Any]]) -> None:
        # Replace shard snapshots by tracking max occurrence delta cleanly via signature union
        for pd in prop_dicts:
            sig = pd["signature"]
            occ = int(pd["occurrences"])
            if sig not in self._proposals:
                self._proposals[sig] = SchemaGapProposal(
                    signature=sig,
                    gap_kind=pd["gap_kind"],
                    target=pd["target"],
                    occurrences=occ,
                    sample_record_ids=list(pd["sample_record_ids"][:5]),
                    sample_values=list(pd["sample_values"][:10]),
                    proposed_tql=pd["proposed_tql"],
                    is_relaxing_or_additive=bool(pd.get("is_relaxing_or_additive", True)),
                )
            else:
                ex = self._proposals[sig]
                ex.occurrences = max(ex.occurrences, occ)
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

    def _broadcast_delta_keys(
        self,
        records_by_shard: dict[int, list[dict[str, Any]]],
        batch_tag: str,
        *,
        return_accepted: bool = True,
    ) -> list[dict[str, Any]]:
        """Dispatch slices to their dedicated persistent worker, sending ONLY unseen delta keys."""
        log_len = len(self._key_log)
        futures = []
        for sid, recs in sorted(records_by_shard.items()):
            cur = self._worker_cursor[sid]
            delta = self._key_log[cur:log_len]
            self._worker_cursor[sid] = log_len
            futures.append(
                self._pools[sid].submit(
                    _worker_validate_shard,
                    {
                        "records": recs,
                        "batch_id": f"{batch_tag}:s{sid}",
                        "delta_known_keys": delta,
                        "return_accepted": return_accepted,
                    },
                )
            )
        return [fut.result() for fut in futures]

    def validate_batch(self, batch: DeltaBatch, *, return_accepted: bool = True) -> GateVerdict:
        """Validate ``batch`` across persistent OS worker processes with global DAG safety."""
        t0 = time.perf_counter()
        verdict = GateVerdict(batch_id=batch.batch_id, schema_hash=self.bundle.schema_hash)
        if not return_accepted:
            verdict.accepted_count = 0
            verdict.replayed_count = 0

        for rec in batch.records:
            self._fill_key_value(rec)

        entities = [r for r in batch.records if r.kind == "entity"]
        relations = [r for r in batch.records if r.kind == "relation"]

        # Stage 1: Partition entities across persistent workers
        if entities:
            ent_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for rec in entities:
                sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                ent_shards[sid].append(rec.to_dict())
            for res in self._broadcast_delta_keys(ent_shards, f"{batch.batch_id}:e", return_accepted=return_accepted):
                for k, tname in res["accepted_keys"]:
                    if k not in self._known_keys:
                        self._known_keys[k] = tname
                        self._key_log.append((k, tname))
                if return_accepted:
                    verdict.accepted.extend(_reconstruct_triaged(d) for d in res["accepted"])
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                else:
                    verdict.accepted_count = (verdict.accepted_count or 0) + int(res["accepted_count"])
                    verdict.replayed_count = (verdict.replayed_count or 0) + int(res["replayed_count"])
                d_items = [_reconstruct_triaged(d) for d in res["deferred"]]
                q_items = [_reconstruct_triaged(d) for d in res["quarantined"]]
                r_items = [_reconstruct_triaged(d) for d in res["rejected"]]
                verdict.deferred.extend(d_items)
                verdict.quarantined.extend(q_items)
                verdict.schema_candidates.extend(_reconstruct_triaged(d) for d in res["schema_candidates"])
                verdict.rejected.extend(r_items)
                if self.track_exports:
                    self._all_deferred.extend(d_items)
                    self._all_quarantined.extend(q_items)
                    self._all_rejected.extend(r_items)
                self._merge_proposal_dicts(res["proposals"])
                for dep, cnt in res["top_blocking"]:
                    self._blocking_counter[dep] = max(self._blocking_counter[dep], int(cnt))

        # Stage 2: Partition relations across persistent workers (sending only new delta keys!)
        rel_accepted_candidates: list[TriagedRecord] = []
        rel_dag_candidates: list[TriagedRecord] = []
        if relations:
            rel_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
            for rec in relations:
                sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                rel_shards[sid].append(rec.to_dict())
            for res in self._broadcast_delta_keys(rel_shards, f"{batch.batch_id}:r", return_accepted=return_accepted):
                for k, tname in res["accepted_keys"]:
                    if k not in self._known_keys:
                        self._known_keys[k] = tname
                        self._key_log.append((k, tname))
                if return_accepted:
                    acc_objs = [_reconstruct_triaged(d) for d in res["accepted"]]
                    rel_accepted_candidates.extend(acc_objs)
                    rel_dag_candidates.extend(t for t in acc_objs if t.record.type_name in self._acyclic_by_rel)
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                else:
                    verdict.accepted_count = (verdict.accepted_count or 0) + int(res["accepted_count"])
                    verdict.replayed_count = (verdict.replayed_count or 0) + int(res["replayed_count"])
                    rel_dag_candidates.extend(_reconstruct_triaged(d) for d in res["dag_accepted"])
                d_items = [_reconstruct_triaged(d) for d in res["deferred"]]
                q_items = [_reconstruct_triaged(d) for d in res["quarantined"]]
                r_items = [_reconstruct_triaged(d) for d in res["rejected"]]
                verdict.deferred.extend(d_items)
                verdict.quarantined.extend(q_items)
                verdict.schema_candidates.extend(_reconstruct_triaged(d) for d in res["schema_candidates"])
                verdict.rejected.extend(r_items)
                if self.track_exports:
                    self._all_deferred.extend(d_items)
                    self._all_quarantined.extend(q_items)
                    self._all_rejected.extend(r_items)
                self._merge_proposal_dicts(res["proposals"])
                for dep, cnt in res["top_blocking"]:
                    self._blocking_counter[dep] = max(self._blocking_counter[dep], int(cnt))

        # Coordinator-level GLOBAL acyclic DAG check across ALL shards
        dag_edges_by_rel: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
        for tr in rel_dag_candidates:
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
        if return_accepted:
            for tr in rel_accepted_candidates:
                rec = tr.record
                if rec.record_id in cyclic_ids:
                    rk, path = cyclic_ids[rec.record_id]
                    rej = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="dag_cycle_violation",
                        detail=f"Adding '{rec.record_id}' introduces cross-shard cycle on '{rk}': {' -> '.join(path)}.",
                        rule_id=self._dag_rule_id_by_rel.get(rk, f"acyclic_{rk}"),
                        replayed_count=tr.replayed_count,
                    )
                    verdict.rejected.append(rej)
                    if self.track_exports:
                        self._all_rejected.append(rej)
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
        else:
            for tr in rel_dag_candidates:
                rec = tr.record
                if rec.record_id in cyclic_ids:
                    rk, path = cyclic_ids[rec.record_id]
                    rej = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="dag_cycle_violation",
                        detail=f"Adding '{rec.record_id}' introduces cross-shard cycle on '{rk}': {' -> '.join(path)}.",
                        rule_id=self._dag_rule_id_by_rel.get(rk, f"acyclic_{rk}"),
                        replayed_count=tr.replayed_count,
                    )
                    verdict.accepted_count = max(0, (verdict.accepted_count or 0) - 1)
                    verdict.rejected.append(rej)
                    if self.track_exports:
                        self._all_rejected.append(rej)
                    self._coord_store.record_rejected(rej)
                else:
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

    def flush_deferred(self) -> list[TriagedRecord]:
        if self.read_only:
            raise ValueError("--read-only cannot be combined with --flush-deferred.")
        futs = [self._pools[sid].submit(_worker_flush_deferred, sid) for sid in range(self.workers)]
        flushed: list[TriagedRecord] = []
        for fut in futs:
            for d in fut.result():
                tr = _reconstruct_triaged(d)
                flushed.append(tr)
                self._all_rejected.append(tr)
        self._all_deferred.clear()
        return flushed

    def export_triage(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]:
        return _write_exports(
            out_dir,
            [t.to_dict() for t in self._all_deferred],
            [t.to_dict() for t in self._all_quarantined],
            [t.to_dict() for t in self._all_rejected],
            self.list_schema_gap_proposals(min_occurrences=min_gap_occurrences),
        )

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        return sorted(
            (p for p in self._proposals.values() if p.occurrences >= min_occurrences),
            key=lambda p: (-p.occurrences, p.signature),
        )

    def top_blocking_dependencies(self, limit: int = 20) -> list[tuple[str, int]]:
        return sorted(self._blocking_counter.items(), key=lambda x: (-x[1], x[0]))[: max(0, int(limit))]

    def close(self) -> None:
        for pool in self._pools:
            pool.shutdown(wait=True)
        self._coord_store.close()
