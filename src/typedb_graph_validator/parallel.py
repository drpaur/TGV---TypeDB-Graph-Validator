"""Anchor-key partitioned multi-worker DeltaGate with persistent ProcessPoolExecutor workers.

Each OS worker keeps its ``DeltaGate``, warmed Multi-Shot Clingo instance, and shard
``TriageStore`` alive across all batches, receiving only incremental ``delta_known_keys``
updates instead of resending the entire key map on every batch.
"""

from __future__ import annotations

import json
import time
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any, Iterator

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
from typedb_graph_validator.store import (
    InMemoryTriageStore,
    SQLiteTriageStore,
    _rid_hash,
    _write_exports,
    load_consolidated_shards_state,
)

# Per-worker persistent state (initialized once per OS process)
_WORKER_GATE: DeltaGate | None = None
_WORKER_STORE: Any = None
_WORKER_SHARD_ID: int = -1
_WORKER_ACYCLIC_TYPES: frozenset[str] = frozenset()
_WORKER_PLAYABLE_TYPES: frozenset[str] = frozenset()
_WORKER_PLAYS_GUARDED_RELS: frozenset[str] = frozenset()
_WORKER_PLAYS_MIN_TYPES: frozenset[str] = frozenset()
_WORKER_SAMPLE_SEQS: dict[str, int] = {}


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


def iter_raw_jsonl_batches(jsonl_path: str | Path, batch_size: int = 2000) -> Iterator[list[str]]:
    """Stream raw JSONL line batches without building ``DeltaRecord`` objects on the coordinator."""
    p = Path(jsonl_path)
    if not p.exists():
        raise ValueError(f"Ingestion JSONL file does not exist: {p}")
    bsz = max(1, int(batch_size))
    cur: list[str] = []
    with p.open("r", encoding="utf-8") as fh:
        for raw_line in fh:
            st = raw_line.strip()
            if not st or st.startswith("#"):
                continue
            cur.append(st)
            if len(cur) >= bsz:
                yield cur
                cur = []
    if cur:
        yield cur


def _route_raw_line(raw_line: str, bundle_key_attrs: dict[str, list[str]], workers: int) -> tuple[str, int]:
    d = json.loads(raw_line)
    kind = str(d.get("kind") or "entity").strip().lower()
    if kind == "relation":
        roles = d.get("roles") or {}
        if roles:
            first_role = min(roles.keys())
            pvals = roles[first_role]
            if isinstance(pvals, (list, tuple)) and pvals:
                return kind, _shard_for_key(str(pvals[0]), workers)
            if pvals is not None and not isinstance(pvals, (list, tuple)):
                return kind, _shard_for_key(str(pvals), workers)
    kv = d.get("key_value")
    if kv is not None:
        return kind, _shard_for_key(str(kv), workers)
    tname = str(d.get("type_name") or d.get("type") or "")
    attrs = d.get("attributes") or d.get("attrs") or {}
    for kattr in bundle_key_attrs.get(tname, ()):
        av = attrs.get(kattr)
        if av is not None:
            if isinstance(av, (list, tuple)):
                if av:
                    return kind, _shard_for_key(str(av[0]), workers)
            else:
                return kind, _shard_for_key(str(av), workers)
    rid = str(d.get("record_id") or d.get("id") or "")
    return kind, _shard_for_key(rid, workers)


def _init_worker(
    bundle_dict: dict[str, Any],
    shard_db_base: str | None,
    read_only: bool,
    sid: int,
    acyclic_rel_types: set[str],
    playable_types: set[str],
    seed_state: dict[str, Any] | None = None,
    retain_records: bool = True,
    plays_guarded_rels: set[str] | None = None,
    plays_min_types: set[str] | None = None,
    seed_deferred: list[dict[str, Any]] | None = None,
    ignore_existing_shard_file: bool = False,
) -> None:
    """Initialize a persistent worker process bound 1-to-1 to shard ``sid``."""
    global _WORKER_GATE, _WORKER_STORE, _WORKER_SHARD_ID, _WORKER_ACYCLIC_TYPES, _WORKER_PLAYABLE_TYPES, _WORKER_PLAYS_GUARDED_RELS, _WORKER_PLAYS_MIN_TYPES, _WORKER_SAMPLE_SEQS
    _WORKER_SHARD_ID = int(sid)
    _WORKER_ACYCLIC_TYPES = frozenset(acyclic_rel_types)
    _WORKER_PLAYABLE_TYPES = frozenset(playable_types)
    _WORKER_PLAYS_GUARDED_RELS = frozenset(plays_guarded_rels or ())
    _WORKER_PLAYS_MIN_TYPES = frozenset(plays_min_types or ())
    _WORKER_SAMPLE_SEQS = {}
    bundle = PolicyBundle.from_dict(bundle_dict)
    # Disable per-shard DAG cycle and plays bounds: coordinator enforces globally across all shards
    bundle.rbox_rules = dict(bundle.rbox_rules)
    bundle.rbox_rules["acyclic_relations"] = []
    bundle.effective_plays_max_cards = {}
    bundle.effective_plays_min_cards = {}
    shard_existed = False
    if shard_db_base is not None and not ignore_existing_shard_file:
        shard_path = Path(shard_db_base) / f"shard_{_WORKER_SHARD_ID}.sqlite"
        shard_existed = shard_path.exists()
        _WORKER_STORE = SQLiteTriageStore(shard_path, read_only=read_only, retain_records=retain_records)
    else:
        _WORKER_STORE = InMemoryTriageStore(retain_records=retain_records)
    if seed_state is not None and (read_only or not shard_existed):
        _WORKER_STORE.merge_seed_state(seed_state)
    if seed_deferred and (read_only or not shard_existed):
        for td in seed_deferred:
            _WORKER_STORE.park_deferred(_reconstruct_triaged(td))
    fetcher = InMemoryNeighborhoodFetcher()
    _WORKER_GATE = DeltaGate(bundle, store=_WORKER_STORE, fetcher=fetcher, read_only=read_only)


def _format_worker_verdict(
    verdict: GateVerdict,
    *,
    return_accepted: bool,
    compact_non_accept: bool,
    seq_by_id: dict[str, int],
) -> dict[str, Any]:
    assert _WORKER_GATE is not None and _WORKER_STORE is not None
    if return_accepted:
        acc_list = [t.to_dict() for t in verdict.accepted]
        dag_acc = [
            (seq_by_id.get(t.record.record_id, 10**9), t.to_dict())
            for t in verdict.accepted
            if t.record.type_name in _WORKER_ACYCLIC_TYPES
        ]
        acc_keys = [
            (t.record.key_value, t.record.type_name)
            for t in verdict.accepted
            if t.record.key_value
        ]
        replayed_list = [t.to_dict() for t in verdict.replayed_verdicts]
    else:
        acc_list = []
        dag_acc = [
            (seq_by_id.get(t.record.record_id, 10**9), t.to_dict())
            for t in verdict.accepted
            if t.record.type_name in _WORKER_ACYCLIC_TYPES
        ]
        acc_keys = [
            (t.record.key_value, t.record.type_name)
            for t in verdict.accepted
            if t.record.key_value and (t.record.kind == "entity" or t.record.type_name in _WORKER_PLAYABLE_TYPES)
        ]
        replayed_list = []

    plays_acc = [
        (seq_by_id.get(t.record.record_id, 10**9), t.to_dict())
        for t in verdict.accepted
        if t.record.kind == "relation" and t.record.type_name in _WORKER_PLAYS_GUARDED_RELS
    ]
    plays_min_acc = [
        t.record.to_dict()
        for t in verdict.accepted
        if t.record.type_name in _WORKER_PLAYS_MIN_TYPES
    ]
    for t in verdict.schema_candidates:
        rid = t.record.record_id
        sidx = seq_by_id.get(rid)
        if sidx is not None and rid not in _WORKER_SAMPLE_SEQS:
            _WORKER_SAMPLE_SEQS[rid] = int(sidx)
    prop_list = [p.to_dict() for p in _WORKER_GATE.list_schema_gap_proposals()]
    sample_seqs = {
        rid: _WORKER_SAMPLE_SEQS[rid]
        for pd in prop_list
        for rid in pd["sample_record_ids"]
        if rid in _WORKER_SAMPLE_SEQS
    }
    rem_def = int(_WORKER_STORE.counts()["deferred"])
    def_in_rids = sorted(verdict.deferred_from_input_ids)
    res_rids = [
        t.record.record_id
        for b in (verdict.accepted, verdict.rejected, verdict.quarantined, verdict.schema_candidates)
        for t in b
    ]
    if compact_non_accept:
        return {
            "shard_id": _WORKER_SHARD_ID,
            "accepted": acc_list,
            "accepted_count": len(verdict.accepted),
            "dag_accepted": dag_acc,
            "deferred": [],
            "deferred_count": len(verdict.deferred),
            "deferred_from_input_rids": def_in_rids,
            "resolved_rids": res_rids,
            "remaining_deferred": rem_def,
            "quarantined": [],
            "quarantined_count": len(verdict.quarantined),
            "quarantined_summaries": [
                (t.rule_id or t.reason_code, t.record.record_id, t.detail, t.conflicting_ids, t.mus)
                for t in verdict.quarantined
            ],
            "schema_candidates": [],
            "schema_candidates_count": len(verdict.schema_candidates),
            "rejected": [],
            "rejected_count": len(verdict.rejected),
            "rejected_summaries": [
                (t.reason_code, t.record.record_id, t.detail, t.mus)
                for t in verdict.rejected
            ],
            "replayed_verdicts": replayed_list,
            "replayed_count": len(verdict.replayed_verdicts),
            "proposals": prop_list,
            "proposal_sample_seqs": sample_seqs,
            "accepted_keys": acc_keys,
            "plays_accepted": plays_acc,
            "plays_min_accepted": plays_min_acc,
            "mus_errors": list(verdict.stats.get("mus_errors") or []),
        }

    return {
        "shard_id": _WORKER_SHARD_ID,
        "accepted": acc_list,
        "accepted_count": len(verdict.accepted),
        "dag_accepted": dag_acc,
        "deferred": [t.to_dict() for t in verdict.deferred],
        "deferred_count": len(verdict.deferred),
        "deferred_from_input_rids": def_in_rids,
        "resolved_rids": res_rids,
        "remaining_deferred": rem_def,
        "quarantined": [t.to_dict() for t in verdict.quarantined],
        "quarantined_count": len(verdict.quarantined),
        "schema_candidates": [t.to_dict() for t in verdict.schema_candidates],
        "schema_candidates_count": len(verdict.schema_candidates),
        "rejected": [t.to_dict() for t in verdict.rejected],
        "rejected_count": len(verdict.rejected),
        "replayed_verdicts": replayed_list,
        "replayed_count": len(verdict.replayed_verdicts),
        "proposals": prop_list,
        "proposal_sample_seqs": sample_seqs,
        "accepted_keys": acc_keys,
        "plays_accepted": plays_acc,
        "plays_min_accepted": plays_min_acc,
        "mus_errors": list(verdict.stats.get("mus_errors") or []),
    }


def _worker_validate_shard(payload: dict[str, Any]) -> dict[str, Any]:
    """Run one batch slice on the worker's persistent ``DeltaGate`` using delta ``known_keys``."""
    global _WORKER_GATE, _WORKER_STORE
    assert _WORKER_GATE is not None and _WORKER_STORE is not None
    delta_keys: list[tuple[str, str]] = payload.get("delta_known_keys") or []
    if delta_keys:
        _WORKER_STORE.record_known_keys(delta_keys)
    raw_lines = payload.get("raw_lines")
    if raw_lines is not None:
        records = [DeltaRecord.from_dict(json.loads(s)) for s in raw_lines]
    else:
        records = [DeltaRecord.from_dict(d) for d in payload["records"]]
    seq_indices: list[int] = payload.get("seq_indices") or list(range(len(records)))
    seq_by_id = {rec.record_id: int(seq_indices[i]) for i, rec in enumerate(records)}
    batch_id = str(payload["batch_id"])
    return_accepted = bool(payload.get("return_accepted", True))
    compact_non_accept = bool(payload.get("compact_non_accept", False))
    verdict = _WORKER_GATE.validate_batch(DeltaBatch(batch_id=batch_id, records=records))
    return _format_worker_verdict(
        verdict,
        return_accepted=return_accepted,
        compact_non_accept=compact_non_accept,
        seq_by_id=seq_by_id,
    )


def _worker_replay_delta(payload: dict[str, Any]) -> dict[str, Any] | None:
    """Ingest cross-shard ``delta_known_keys`` and replay any deferred records now unblocked."""
    global _WORKER_GATE, _WORKER_STORE
    assert _WORKER_GATE is not None and _WORKER_STORE is not None
    delta_keys: list[tuple[str, str]] = payload.get("delta_known_keys") or []
    if not delta_keys:
        return None
    _WORKER_STORE.record_known_keys(delta_keys)
    ready_recs = _WORKER_STORE.pop_ready_for_keys([k for k, _ in delta_keys])
    if not ready_recs:
        return None
    seq_by_id = {rec.record_id: i for i, rec in enumerate(ready_recs)}
    batch_id = str(payload["batch_id"])
    return_accepted = bool(payload.get("return_accepted", True))
    compact_non_accept = bool(payload.get("compact_non_accept", False))
    sub = _WORKER_GATE.validate_batch(DeltaBatch(batch_id=batch_id, records=ready_recs))
    # Count every popped record (whether accepted, re-deferred, quarantined, or rejected) as replayed
    if not sub.replayed_verdicts:
        for bkt in (sub.accepted, sub.deferred, sub.quarantined, sub.schema_candidates, sub.rejected):
            sub.replayed_verdicts.extend(bkt)
    return _format_worker_verdict(
        sub,
        return_accepted=return_accepted,
        compact_non_accept=compact_non_accept,
        seq_by_id=seq_by_id,
    )


def _worker_deferred_count(_unused: int) -> int:
    assert _WORKER_STORE is not None
    return int(_WORKER_STORE.counts()["deferred"])


def _worker_top_blocking(_unused: int) -> list[tuple[str, int]]:
    assert _WORKER_STORE is not None
    return _WORKER_STORE.top_blocking_dependencies(limit=None)


def _worker_remove_deferred(rids: list[str]) -> int:
    assert _WORKER_STORE is not None
    _WORKER_STORE.remove_deferred(rids)
    return int(_WORKER_STORE.counts()["deferred"])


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
        seed_db_path: str | Path | None = None,
        max_replay_depth: int = 8,
    ) -> None:
        self.bundle = bundle
        self.workers = max(1, int(workers))
        self.read_only = bool(read_only)
        self.track_exports = bool(track_exports)
        self.max_replay_depth = max(1, int(max_replay_depth))
        self._retain_records = not (self.read_only and not self.track_exports)

        # Point 2: Validate bundle, OWL guards, strict census, forbidden_values, and asp_rules
        # in the MAIN process BEFORE spawning any workers (clean ValueError even on empty input!).
        DeltaGate(bundle, store=InMemoryTriageStore(retain_records=False), read_only=self.read_only)

        self.triage_dir = Path(triage_dir) if triage_dir is not None else None
        seed_str: str | None = None
        if seed_db_path is not None and Path(seed_db_path).exists():
            seed_str = str(Path(seed_db_path))
        coord_existed = False
        if self.triage_dir is not None and not self.read_only:
            self.triage_dir.mkdir(parents=True, exist_ok=True)
        if self.triage_dir is not None:
            coord_path = self.triage_dir / "coordinator.sqlite"
            coord_existed = coord_path.exists()
            self._coord_store: Any = SQLiteTriageStore(
                coord_path,
                read_only=self.read_only,
                retain_records=self._retain_records,
            )
        else:
            self._coord_store = InMemoryTriageStore(retain_records=self._retain_records)
        # Hydrate single-file seed DB ONCE when shards do not yet exist (1 WAL temp copy total, closed before spawning!).
        # Once coordinator.sqlite exists, shards are authoritative — never re-read the stale root seed DB.
        seed_state: dict[str, Any] | None = None
        seed_deferred_by_shard: dict[int, list[dict[str, Any]]] = defaultdict(list)
        ignore_existing_shard_file = False
        self._seed_deferred_shard: dict[str, int] = {}
        self._input_deferred_hashes: set[bytes] = set()
        if not coord_existed:
            if seed_str is not None:
                seed_ro = SQLiteTriageStore(seed_str, read_only=True, retain_records=True)
                try:
                    assert seed_ro._overlay is not None
                    self._coord_store.merge_state_from(seed_ro._overlay)
                    seed_state = seed_ro._overlay.export_seed_state()
                    for tr in seed_ro._overlay._deferred.values():
                        self._fill_key_value(tr.record)
                        target_sid = _shard_for_key(_primary_anchor_key(tr.record), self.workers)
                        seed_deferred_by_shard[target_sid].append(tr.to_dict())
                        self._seed_deferred_shard[tr.record.record_id] = target_sid
                finally:
                    seed_ro.close()
            if not self.read_only and isinstance(self._coord_store, SQLiteTriageStore):
                self._coord_store.set_meta("workers", str(self.workers))
        elif self.triage_dir is not None:
            meta_w = self._coord_store.get_meta("workers") if isinstance(self._coord_store, SQLiteTriageStore) else None
            if meta_w is not None:
                prev_workers = int(meta_w)
            else:
                prev_workers = len(list(self.triage_dir.glob("shard_*.sqlite")))
            if prev_workers != self.workers:
                merged = load_consolidated_shards_state(self.triage_dir)
                seed_state = merged.export_seed_state()
                for tr in merged._deferred.values():
                    self._fill_key_value(tr.record)
                    target_sid = _shard_for_key(_primary_anchor_key(tr.record), self.workers)
                    seed_deferred_by_shard[target_sid].append(tr.to_dict())
                    self._seed_deferred_shard[tr.record.record_id] = target_sid
                if not self.read_only:
                    for old_p in list(self.triage_dir.glob("shard_*.sqlite*")):
                        old_p.unlink(missing_ok=True)
                    if isinstance(self._coord_store, SQLiteTriageStore):
                        self._coord_store.set_meta("workers", str(self.workers))
                else:
                    ignore_existing_shard_file = True
        og = bundle.owl_import_guards or bundle.rbox_rules.get("owl_import_guards") or {}
        self._allow_reflexive_rels: frozenset[str] = frozenset(
            str(r) for r in (og.get("allow_reflexive_relations") or ())
        )
        self._dag_index = IncrementalDAGIndex()
        for rel, src, dst in self._coord_store.load_dag_edges():
            self._dag_index.add_edge(rel, src, dst, allow_reflexive=(rel in self._allow_reflexive_rels))
        self._known_keys: dict[str, str] = {}
        self._pending_delta_keys: list[tuple[str, str]] = []
        self._global_seq: int = 0
        self._shard_proposals: dict[int, dict[str, dict[str, Any]]] = {}
        self._shard_sample_seqs: dict[int, dict[str, int]] = {}
        self._coord_proposals: dict[str, SchemaGapProposal] = {}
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
        playable_types.update(bundle.effective_plays_min_cards.keys())
        self._plays_max_by_type: dict[str, dict[str, int]] = bundle.effective_plays_max_cards
        self._plays_min_by_type: dict[str, dict[str, int]] = bundle.effective_plays_min_cards
        self._plays_tracked_by_type: dict[str, set[str]] = {}
        plays_guarded_rels: set[str] = set()
        for pt, rrmap in self._plays_max_by_type.items():
            self._plays_tracked_by_type.setdefault(pt, set()).update(rrmap.keys())
            for rr in rrmap:
                if ":" in rr:
                    plays_guarded_rels.add(rr.split(":", 1)[0])
        for pt, rrmap in self._plays_min_by_type.items():
            self._plays_tracked_by_type.setdefault(pt, set()).update(rrmap.keys())
            for rr in rrmap:
                if ":" in rr:
                    plays_guarded_rels.add(rr.split(":", 1)[0])
        plays_min_types: set[str] = set(self._plays_min_by_type.keys())
        self._accepted_min_plays_players: dict[str, DeltaRecord] = {}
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
                initargs=(
                    b_dict,
                    db_base,
                    self.read_only,
                    sid,
                    acyclic_rel_types,
                    playable_types,
                    seed_state,
                    self._retain_records,
                    plays_guarded_rels,
                    plays_min_types,
                    seed_deferred_by_shard.get(sid),
                    ignore_existing_shard_file,
                ),
            )
            for sid in range(self.workers)
        ]
        self._key_log: list[tuple[str, str]] = []
        self._worker_cursor: dict[int, int] = {sid: 0 for sid in range(self.workers)}
        self._worker_replay_cursor: dict[int, int] = {sid: 0 for sid in range(self.workers)}
        def_futs = [self._pools[sid].submit(_worker_deferred_count, sid) for sid in range(self.workers)]
        self._worker_deferred: dict[int, int] = {sid: int(def_futs[sid].result()) for sid in range(self.workers)}

    def remaining_deferred_count(self) -> int:
        """Return the exact current count of parked deferred records across all shards."""
        return sum(self._worker_deferred.values())

    def deferred_from_input_count(self) -> int:
        """Return the count of distinct ``record_id``s deferred from the current input stream."""
        return len(self._input_deferred_hashes)

    def _remove_resolved_deferred(self, rids: list[str]) -> None:
        if not rids or not any(self._worker_deferred.values()):
            return
        uniq = list(dict.fromkeys(rids))
        futs = [
            (sid, self._pools[sid].submit(_worker_remove_deferred, uniq))
            for sid in range(self.workers)
            if self._worker_deferred.get(sid, 0) > 0
        ]
        for sid, fut in futs:
            self._worker_deferred[sid] = int(fut.result())

    def _track_shard_deferred_and_resolved(self, res: dict[str, Any], resolved_rids: list[str]) -> None:
        sid = int(res["shard_id"])
        for rid in res.get("deferred_from_input_rids") or ():
            self._input_deferred_hashes.add(_rid_hash(rid))
            old_sid = self._seed_deferred_shard.get(rid)
            if old_sid is not None and old_sid != sid and self._worker_deferred.get(old_sid, 0) > 0:
                fut = self._pools[old_sid].submit(_worker_remove_deferred, [rid])
                self._worker_deferred[old_sid] = int(fut.result())
            self._seed_deferred_shard[rid] = sid
        res_list = res.get("resolved_rids") or ()
        if res_list:
            resolved_rids.extend(res_list)
            for rid in res_list:
                self._seed_deferred_shard.pop(rid, None)

    def _record_shard_snapshots(self, res: dict[str, Any]) -> None:
        sid = int(res["shard_id"])
        self._shard_proposals[sid] = {str(pd["signature"]): pd for pd in res["proposals"]}
        s_seqs = res.get("proposal_sample_seqs") or {}
        if s_seqs:
            cur = self._shard_sample_seqs.setdefault(sid, {})
            for rid, seq_v in s_seqs.items():
                cur.setdefault(str(rid), int(seq_v))
        for rd in res.get("plays_min_accepted") or ():
            rec = DeltaRecord.from_dict(rd)
            self._accepted_min_plays_players.setdefault(rec.key_value or rec.record_id, rec)

    def _enforce_coord_plays_upper_bounds(
        self,
        plays_cands_seq: list[tuple[int, TriagedRecord]],
        *,
        verdict: GateVerdict,
        return_accepted: bool,
        compact: bool,
        rej_summaries: list[tuple[Any, ...]] | None,
    ) -> tuple[set[str], list[TriagedRecord]]:
        """Enforce global cross-shard ``plays @card(..hi)`` upper bounds in deterministic input order."""
        if not plays_cands_seq or not self._plays_max_by_type:
            return set(), [tr for _s, tr in sorted(plays_cands_seq, key=lambda pair: (pair[0], pair[1].record.record_id))]
        ordered = [tr for _s, tr in sorted(plays_cands_seq, key=lambda pair: (pair[0], pair[1].record.record_id))]
        missing_pkeys: set[str] = set()
        for tr in ordered:
            rec = tr.record
            for pkeys in rec.roles.values():
                for pk in pkeys:
                    if pk not in rec.player_types and pk not in self._known_keys:
                        missing_pkeys.add(pk)
        store_pkeys = self._coord_store.has_known_keys(missing_pkeys) if missing_pkeys else {}
        pairs_to_fetch: list[tuple[str, str]] = []
        for tr in ordered:
            rec = tr.record
            for role, pkeys in rec.roles.items():
                rr = f"{rec.type_name}:{role}"
                for pk in pkeys:
                    ptype = rec.player_types.get(pk) or self._known_keys.get(pk) or store_pkeys.get(pk)
                    if ptype and rr in self._plays_max_by_type.get(ptype, {}):
                        pairs_to_fetch.append((pk, rr))
        if not pairs_to_fetch:
            return set(), ordered
        persisted = self._coord_store.get_plays_counts(pairs_to_fetch)
        batch_counts: dict[tuple[str, str], int] = defaultdict(int)
        gap_card_flag = bool(self.bundle.schema_gap_policy.get("classify_card_upper_as_gap", True))
        bad_ids: set[str] = set()
        survivors: list[TriagedRecord] = []
        for tr in ordered:
            rec = tr.record
            hit_info: tuple[str, str, str, int, int] | None = None
            rec_incs: list[tuple[str, str]] = []
            for role, pkeys in rec.roles.items():
                rr = f"{rec.type_name}:{role}"
                for pk in pkeys:
                    ptype = rec.player_types.get(pk) or self._known_keys.get(pk) or store_pkeys.get(pk)
                    if not ptype:
                        continue
                    max_hi = self._plays_max_by_type.get(ptype, {}).get(rr)
                    if max_hi is None:
                        continue
                    cur_total = persisted.get((pk, rr), 0) + batch_counts[(pk, rr)]
                    if cur_total + 1 > max_hi:
                        hit_info = (pk, ptype, role, cur_total + 1, max_hi)
                        break
                    rec_incs.append((pk, rr))
                if hit_info is not None:
                    break
            if hit_info is not None:
                pk, ptype, role, found_cnt, max_hi = hit_info
                bad_ids.add(rec.record_id)
                if rec.type_name in self._plays_min_by_type:
                    self._accepted_min_plays_players.pop(rec.key_value or rec.record_id, None)
                p_kind = (self.bundle.types.get(ptype) or {}).get("kind", "entity")
                msg = (
                    f"Player '{pk}' ({ptype}) would play '{rec.type_name}:{role}' "
                    f"{found_cnt} time(s), exceeding plays @card(..{max_hi})."
                )
                if not return_accepted:
                    verdict.accepted_count = max(0, (verdict.accepted_count or 0) - 1)
                if gap_card_flag:
                    sig = f"plays_card_upper_exceeded:{ptype}:{rec.type_name}:{role}"
                    val_s = f"{pk} ({found_cnt}>{max_hi})"
                    prop = SchemaGapProposal(
                        signature=sig,
                        gap_kind="plays_card_upper_exceeded",
                        target=f"{ptype} plays {rec.type_name}:{role}",
                        occurrences=1,
                        sample_record_ids=[rec.record_id],
                        sample_values=[val_s],
                        proposed_tql=f"redefine\n  {p_kind} {ptype} plays {rec.type_name}:{role} @card(0..);",
                        is_relaxing_or_additive=True,
                    )
                    if sig not in self._coord_proposals:
                        self._coord_proposals[sig] = prop
                    else:
                        ex = self._coord_proposals[sig]
                        ex.occurrences += 1
                        if len(ex.sample_record_ids) < 5 and rec.record_id not in ex.sample_record_ids:
                            ex.sample_record_ids.append(rec.record_id)
                        if len(ex.sample_values) < 10 and val_s not in ex.sample_values:
                            ex.sample_values.append(val_s)
                    sc = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                        reason_code="plays_card_upper_exceeded",
                        detail=msg,
                        schema_gap_signature=sig,
                        replayed_count=tr.replayed_count,
                    )
                    if return_accepted:
                        verdict.schema_candidates.append(sc)
                    elif compact:
                        verdict.schema_candidates_count = (verdict.schema_candidates_count or 0) + 1
                    else:
                        verdict.schema_candidates.append(sc)
                    self._coord_store.record_schema_gap(sc, prop)
                else:
                    rej = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="plays_card_upper_exceeded",
                        detail=msg,
                        replayed_count=tr.replayed_count,
                    )
                    if return_accepted:
                        verdict.rejected.append(rej)
                    elif compact and rej_summaries is not None:
                        verdict.rejected_count = (verdict.rejected_count or 0) + 1
                        rej_summaries.append(("plays_card_upper_exceeded", rec.record_id, msg, []))
                    else:
                        verdict.rejected.append(rej)
                    if self.track_exports:
                        self._all_rejected.append(rej)
                    self._coord_store.record_rejected(rej)
            else:
                for pair in rec_incs:
                    batch_counts[pair] += 1
                survivors.append(tr)
        return bad_ids, survivors

    def _increment_coord_plays_counts(self, surviving_plays: list[TriagedRecord], cyclic_ids: dict[str, Any]) -> None:
        if not surviving_plays or not self._plays_tracked_by_type:
            return
        missing_pkeys: set[str] = set()
        for tr in surviving_plays:
            if tr.record.record_id in cyclic_ids:
                continue
            for pkeys in tr.record.roles.values():
                for pk in pkeys:
                    if pk not in tr.record.player_types and pk not in self._known_keys:
                        missing_pkeys.add(pk)
        store_pkeys = self._coord_store.has_known_keys(missing_pkeys) if missing_pkeys else {}
        inc: dict[tuple[str, str], int] = defaultdict(int)
        for tr in surviving_plays:
            rec = tr.record
            if rec.record_id in cyclic_ids:
                continue
            for role, pkeys in rec.roles.items():
                rr = f"{rec.type_name}:{role}"
                for pk in pkeys:
                    ptype = rec.player_types.get(pk) or self._known_keys.get(pk) or store_pkeys.get(pk)
                    if ptype and rr in self._plays_tracked_by_type.get(ptype, ()):
                        inc[(pk, rr)] += 1
        if inc:
            self._coord_store.increment_plays_counts((pk, rr, cnt) for (pk, rr), cnt in inc.items())

    def check_plays_lower_bounds(self) -> list[TriagedRecord]:
        """Reject accepted players across all shards that violate mandatory ``plays @card(lo..)`` bounds."""
        if not self._plays_min_by_type or not self._accepted_min_plays_players:
            return []
        pairs: list[tuple[str, str]] = []
        for pk, rec in self._accepted_min_plays_players.items():
            for rr in self._plays_min_by_type.get(rec.type_name, {}):
                pairs.append((pk, rr))
        if not pairs:
            return []
        counts = self._coord_store.get_plays_counts(pairs)
        rejected: list[TriagedRecord] = []
        for pk, rec in list(self._accepted_min_plays_players.items()):
            for rr, min_lo in sorted(self._plays_min_by_type.get(rec.type_name, {}).items()):
                got = counts.get((pk, rr), 0)
                if got < int(min_lo):
                    tr = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="plays_card_lower_not_met",
                        detail=(
                            f"Player '{pk}' ({rec.type_name}) plays '{rr}' {got} time(s), "
                            f"below mandatory plays @card({min_lo}..)."
                        ),
                        replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                    )
                    self._coord_store.record_rejected(tr)
                    if self.track_exports:
                        self._all_rejected.append(tr)
                    rejected.append(tr)
                    del self._accepted_min_plays_players[pk]
                    break
        return rejected

    def _fill_key_value(self, rec: DeltaRecord) -> None:
        if rec.key_value:
            return
        for kattr in self.bundle.key_attrs.get(rec.type_name, []):
            vals = rec.attributes.get(kattr)
            if vals:
                rec.key_value = str(vals[0])
                return

    def _run_cross_shard_replay(
        self,
        batch_tag: str,
        *,
        return_accepted: bool,
        compact: bool,
        verdict: GateVerdict,
        rel_accepted_candidates: list[TriagedRecord],
        rel_dag_candidates: list[tuple[int, TriagedRecord]],
        rel_plays_candidates: list[tuple[int, TriagedRecord]],
        rej_summaries: list[tuple[Any, ...]] | None,
        q_summaries: list[tuple[Any, ...]] | None,
        mus_errors: list[str],
        next_seq_base: int,
    ) -> None:
        if self.read_only or self.remaining_deferred_count() == 0:
            return
        seq_cur = next_seq_base
        for depth in range(self.max_replay_depth):
            log_len = len(self._key_log)
            futs = []
            for sid in range(self.workers):
                if self._worker_deferred.get(sid, 0) <= 0:
                    continue
                cur = self._worker_replay_cursor[sid]
                if cur >= log_len:
                    continue
                delta = self._key_log[cur:log_len]
                self._worker_replay_cursor[sid] = log_len
                self._worker_cursor[sid] = max(self._worker_cursor[sid], log_len)
                futs.append(
                    self._pools[sid].submit(
                        _worker_replay_delta,
                        {
                            "batch_id": f"{batch_tag}:xreplay{depth + 1}:s{sid}",
                            "delta_known_keys": delta,
                            "return_accepted": return_accepted,
                            "compact_non_accept": compact,
                        },
                    )
                )
            if not futs:
                break
            grew = False
            for fut in futs:
                res = fut.result()
                if res is None:
                    continue
                self._worker_deferred[int(res["shard_id"])] = int(res["remaining_deferred"])
                if res.get("mus_errors"):
                    mus_errors.extend(res["mus_errors"])
                for k, tname in res["accepted_keys"]:
                    if k not in self._known_keys:
                        self._known_keys[k] = tname
                        self._key_log.append((k, tname))
                        grew = True
                if return_accepted:
                    acc_objs = [_reconstruct_triaged(d) for d in res["accepted"]]
                    rel_accepted_candidates.extend(
                        t for t in acc_objs if t.record.kind == "relation"
                    )
                    verdict.accepted.extend(
                        t for t in acc_objs if t.record.kind != "relation"
                    )
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                else:
                    verdict.accepted_count = (verdict.accepted_count or 0) + int(res["accepted_count"])
                    verdict.replayed_count = (verdict.replayed_count or 0) + int(res["replayed_count"])
                for sidx, d in res["dag_accepted"]:
                    rel_dag_candidates.append((seq_cur + int(sidx), _reconstruct_triaged(d)))
                for sidx, d in res.get("plays_accepted") or ():
                    rel_plays_candidates.append((seq_cur + int(sidx), _reconstruct_triaged(d)))
                seq_cur += 10000
                if compact and rej_summaries is not None and q_summaries is not None:
                    verdict.quarantined_count = (verdict.quarantined_count or 0) + int(res["quarantined_count"])
                    verdict.rejected_count = (verdict.rejected_count or 0) + int(res["rejected_count"])
                    verdict.schema_candidates_count = (verdict.schema_candidates_count or 0) + int(res["schema_candidates_count"])
                    rej_summaries.extend(res["rejected_summaries"])
                    q_summaries.extend(res["quarantined_summaries"])
                else:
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
                self._record_shard_snapshots(res)
            if not grew or self.remaining_deferred_count() == 0:
                break

    def _broadcast_delta_keys(
        self,
        records_by_shard: dict[int, list[dict[str, Any]]],
        batch_tag: str,
        *,
        return_accepted: bool = True,
        seq_by_shard: dict[int, list[int]] | None = None,
    ) -> list[dict[str, Any]]:
        """Dispatch slices to their dedicated persistent worker, sending ONLY unseen delta keys."""
        log_len = len(self._key_log)
        futures = []
        for sid, recs in sorted(records_by_shard.items()):
            cur = self._worker_cursor[sid]
            delta = self._key_log[cur:log_len]
            self._worker_cursor[sid] = log_len
            pl: dict[str, Any] = {
                "records": recs,
                "batch_id": f"{batch_tag}:s{sid}",
                "delta_known_keys": delta,
                "return_accepted": return_accepted,
            }
            if seq_by_shard is not None:
                pl["seq_indices"] = seq_by_shard[sid]
            futures.append(self._pools[sid].submit(_worker_validate_shard, pl))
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

        base_seq = self._global_seq
        self._global_seq += len(batch.records)
        entities = [(base_seq + i, r) for i, r in enumerate(batch.records) if r.kind == "entity"]
        relations = [(base_seq + i, r) for i, r in enumerate(batch.records) if r.kind == "relation"]
        mus_errors: list[str] = []
        resolved_rids: list[str] = []

        # Stage 1: Partition entities across persistent workers
        if entities:
            ent_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
            ent_seqs: dict[int, list[int]] = defaultdict(list)
            for seq_i, rec in entities:
                sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                ent_shards[sid].append(rec.to_dict())
                ent_seqs[sid].append(seq_i)
            for res in self._broadcast_delta_keys(
                ent_shards,
                f"{batch.batch_id}:e",
                return_accepted=return_accepted,
                seq_by_shard=ent_seqs,
            ):
                self._worker_deferred[int(res["shard_id"])] = int(res["remaining_deferred"])
                self._track_shard_deferred_and_resolved(res, resolved_rids)
                if res.get("mus_errors"):
                    mus_errors.extend(res["mus_errors"])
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
                self._record_shard_snapshots(res)

        # Stage 2: Partition relations across persistent workers (sending only new delta keys!)
        rel_accepted_candidates: list[TriagedRecord] = []
        rel_dag_candidates_seq: list[tuple[int, TriagedRecord]] = []
        rel_plays_candidates_seq: list[tuple[int, TriagedRecord]] = []
        if relations:
            rel_shards: dict[int, list[dict[str, Any]]] = defaultdict(list)
            rel_seqs: dict[int, list[int]] = defaultdict(list)
            for seq_i, rec in relations:
                sid = _shard_for_key(_primary_anchor_key(rec), self.workers)
                rel_shards[sid].append(rec.to_dict())
                rel_seqs[sid].append(seq_i)
            for res in self._broadcast_delta_keys(
                rel_shards,
                f"{batch.batch_id}:r",
                return_accepted=return_accepted,
                seq_by_shard=rel_seqs,
            ):
                self._worker_deferred[int(res["shard_id"])] = int(res["remaining_deferred"])
                self._track_shard_deferred_and_resolved(res, resolved_rids)
                if res.get("mus_errors"):
                    mus_errors.extend(res["mus_errors"])
                for k, tname in res["accepted_keys"]:
                    if k not in self._known_keys:
                        self._known_keys[k] = tname
                        self._key_log.append((k, tname))
                if return_accepted:
                    acc_objs = [_reconstruct_triaged(d) for d in res["accepted"]]
                    rel_accepted_candidates.extend(acc_objs)
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                else:
                    verdict.accepted_count = (verdict.accepted_count or 0) + int(res["accepted_count"])
                    verdict.replayed_count = (verdict.replayed_count or 0) + int(res["replayed_count"])
                for sidx, d in res["dag_accepted"]:
                    rel_dag_candidates_seq.append((int(sidx), _reconstruct_triaged(d)))
                for sidx, d in res.get("plays_accepted") or ():
                    rel_plays_candidates_seq.append((int(sidx), _reconstruct_triaged(d)))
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
                self._record_shard_snapshots(res)

        self._remove_resolved_deferred(resolved_rids)

        # Cross-shard replay for deferred records unblocked by keys accepted in other shards!
        self._run_cross_shard_replay(
            batch.batch_id,
            return_accepted=return_accepted,
            compact=False,
            verdict=verdict,
            rel_accepted_candidates=rel_accepted_candidates,
            rel_dag_candidates=rel_dag_candidates_seq,
            rel_plays_candidates=rel_plays_candidates_seq,
            rej_summaries=None,
            q_summaries=None,
            mus_errors=mus_errors,
            next_seq_base=self._global_seq,
        )

        # Coordinator-level GLOBAL plays @card(..hi) upper bound check (before DAG!)
        plays_bad_ids, surviving_plays = self._enforce_coord_plays_upper_bounds(
            rel_plays_candidates_seq,
            verdict=verdict,
            return_accepted=return_accepted,
            compact=False,
            rej_summaries=None,
        )
        if plays_bad_ids:
            rel_dag_candidates_seq = [(s, tr) for s, tr in rel_dag_candidates_seq if tr.record.record_id not in plays_bad_ids]
            rel_accepted_candidates = [tr for tr in rel_accepted_candidates if tr.record.record_id not in plays_bad_ids]

        # Deterministic input-order sorting before global DAG cycle check (Point 8)
        rel_dag_candidates_seq.sort(key=lambda pair: (pair[0], pair[1].record.record_id))
        rel_dag_candidates = [tr for _s, tr in rel_dag_candidates_seq]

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
        self._increment_coord_plays_counts(surviving_plays, cyclic_ids)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        verdict.stats = {
            "workers": self.workers,
            "read_only": self.read_only,
            "input_records": len(batch.records),
            "elapsed_ms": round(elapsed_ms, 2),
            "edges_per_sec": round(len(batch.records) / max(elapsed_ms / 1000.0, 1e-6), 1),
        }
        if mus_errors:
            verdict.stats["mus_errors"] = mus_errors
        return verdict

    def _broadcast_raw_lines(
        self,
        lines_by_shard: dict[int, list[str]],
        batch_tag: str,
        *,
        return_accepted: bool,
        compact_non_accept: bool,
        seq_by_shard: dict[int, list[int]] | None = None,
    ) -> list[dict[str, Any]]:
        log_len = len(self._key_log)
        futures = []
        for sid, rlines in sorted(lines_by_shard.items()):
            cur = self._worker_cursor[sid]
            delta = self._key_log[cur:log_len]
            self._worker_cursor[sid] = log_len
            pl: dict[str, Any] = {
                "raw_lines": rlines,
                "batch_id": f"{batch_tag}:s{sid}",
                "delta_known_keys": delta,
                "return_accepted": return_accepted,
                "compact_non_accept": compact_non_accept,
            }
            if seq_by_shard is not None:
                pl["seq_indices"] = seq_by_shard[sid]
            futures.append(self._pools[sid].submit(_worker_validate_shard, pl))
        return [fut.result() for fut in futures]

    def validate_raw_lines(
        self,
        raw_lines: list[str],
        batch_id: str,
        *,
        return_accepted: bool = False,
    ) -> GateVerdict:
        """Route raw JSONL strings to persistent workers that parse JSON in parallel."""
        t0 = time.perf_counter()
        compact = (not return_accepted) and (not self.track_exports)
        verdict = GateVerdict(batch_id=batch_id, schema_hash=self.bundle.schema_hash)
        verdict.accepted_count = 0 if not return_accepted else None
        verdict.replayed_count = 0 if not return_accepted else None
        if compact:
            verdict.deferred_count = 0
            verdict.quarantined_count = 0
            verdict.rejected_count = 0
            verdict.schema_candidates_count = 0

        ent_shards: dict[int, list[str]] = defaultdict(list)
        ent_seqs: dict[int, list[int]] = defaultdict(list)
        rel_shards: dict[int, list[str]] = defaultdict(list)
        rel_seqs: dict[int, list[int]] = defaultdict(list)
        base_seq = self._global_seq
        self._global_seq += len(raw_lines)
        for seq_i, line in enumerate(raw_lines):
            kind, sid = _route_raw_line(line, self.bundle.key_attrs, self.workers)
            if kind == "relation":
                rel_shards[sid].append(line)
                rel_seqs[sid].append(base_seq + seq_i)
            else:
                ent_shards[sid].append(line)
                ent_seqs[sid].append(base_seq + seq_i)

        rej_summaries: list[tuple[Any, ...]] = []
        q_summaries: list[tuple[Any, ...]] = []
        mus_errors: list[str] = []
        resolved_rids: list[str] = []

        if ent_shards:
            for res in self._broadcast_raw_lines(
                ent_shards,
                f"{batch_id}:e",
                return_accepted=return_accepted,
                compact_non_accept=compact,
                seq_by_shard=ent_seqs,
            ):
                self._worker_deferred[int(res["shard_id"])] = int(res["remaining_deferred"])
                self._track_shard_deferred_and_resolved(res, resolved_rids)
                if res.get("mus_errors"):
                    mus_errors.extend(res["mus_errors"])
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
                if compact:
                    verdict.deferred_count = (verdict.deferred_count or 0) + int(res["deferred_count"])
                    verdict.quarantined_count = (verdict.quarantined_count or 0) + int(res["quarantined_count"])
                    verdict.rejected_count = (verdict.rejected_count or 0) + int(res["rejected_count"])
                    verdict.schema_candidates_count = (verdict.schema_candidates_count or 0) + int(res["schema_candidates_count"])
                    rej_summaries.extend(res["rejected_summaries"])
                    q_summaries.extend(res["quarantined_summaries"])
                else:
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
                self._record_shard_snapshots(res)

        rel_dag_candidates_seq: list[tuple[int, TriagedRecord]] = []
        rel_plays_candidates_seq: list[tuple[int, TriagedRecord]] = []
        rel_accepted_candidates: list[TriagedRecord] = []
        if rel_shards:
            for res in self._broadcast_raw_lines(
                rel_shards,
                f"{batch_id}:r",
                return_accepted=return_accepted,
                compact_non_accept=compact,
                seq_by_shard=rel_seqs,
            ):
                self._worker_deferred[int(res["shard_id"])] = int(res["remaining_deferred"])
                self._track_shard_deferred_and_resolved(res, resolved_rids)
                if res.get("mus_errors"):
                    mus_errors.extend(res["mus_errors"])
                for k, tname in res["accepted_keys"]:
                    if k not in self._known_keys:
                        self._known_keys[k] = tname
                        self._key_log.append((k, tname))
                if return_accepted:
                    acc_objs = [_reconstruct_triaged(d) for d in res["accepted"]]
                    rel_accepted_candidates.extend(acc_objs)
                    verdict.replayed_verdicts.extend(_reconstruct_triaged(d) for d in res["replayed_verdicts"])
                else:
                    verdict.accepted_count = (verdict.accepted_count or 0) + int(res["accepted_count"])
                    verdict.replayed_count = (verdict.replayed_count or 0) + int(res["replayed_count"])
                for sidx, d in res["dag_accepted"]:
                    rel_dag_candidates_seq.append((int(sidx), _reconstruct_triaged(d)))
                for sidx, d in res.get("plays_accepted") or ():
                    rel_plays_candidates_seq.append((int(sidx), _reconstruct_triaged(d)))
                if compact:
                    verdict.deferred_count = (verdict.deferred_count or 0) + int(res["deferred_count"])
                    verdict.quarantined_count = (verdict.quarantined_count or 0) + int(res["quarantined_count"])
                    verdict.rejected_count = (verdict.rejected_count or 0) + int(res["rejected_count"])
                    verdict.schema_candidates_count = (verdict.schema_candidates_count or 0) + int(res["schema_candidates_count"])
                    rej_summaries.extend(res["rejected_summaries"])
                    q_summaries.extend(res["quarantined_summaries"])
                else:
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
                self._record_shard_snapshots(res)

        self._remove_resolved_deferred(resolved_rids)

        # Cross-shard replay for deferred records unblocked by keys accepted in other shards!
        self._run_cross_shard_replay(
            batch_id,
            return_accepted=return_accepted,
            compact=compact,
            verdict=verdict,
            rel_accepted_candidates=rel_accepted_candidates,
            rel_dag_candidates=rel_dag_candidates_seq,
            rel_plays_candidates=rel_plays_candidates_seq,
            rej_summaries=rej_summaries,
            q_summaries=q_summaries,
            mus_errors=mus_errors,
            next_seq_base=self._global_seq,
        )

        # Coordinator-level GLOBAL plays @card(..hi) upper bound check (before DAG!)
        plays_bad_ids, surviving_plays = self._enforce_coord_plays_upper_bounds(
            rel_plays_candidates_seq,
            verdict=verdict,
            return_accepted=return_accepted,
            compact=compact,
            rej_summaries=rej_summaries,
        )
        if plays_bad_ids:
            rel_dag_candidates_seq = [(s, tr) for s, tr in rel_dag_candidates_seq if tr.record.record_id not in plays_bad_ids]
            rel_accepted_candidates = [tr for tr in rel_accepted_candidates if tr.record.record_id not in plays_bad_ids]

        # Deterministic input-order sorting before global DAG cycle check (Point 8)
        rel_dag_candidates_seq.sort(key=lambda pair: (pair[0], pair[1].record.record_id))
        rel_dag_candidates = [tr for _s, tr in rel_dag_candidates_seq]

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
        iter_cands = rel_accepted_candidates if return_accepted else rel_dag_candidates
        for tr in iter_cands:
            rec = tr.record
            if rec.record_id in cyclic_ids:
                rk, path = cyclic_ids[rec.record_id]
                detail_msg = f"Adding '{rec.record_id}' introduces cross-shard cycle on '{rk}': {' -> '.join(path)}."
                rule_id = self._dag_rule_id_by_rel.get(rk, f"acyclic_{rk}")
                rej = TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.REJECT,
                    reason_code="dag_cycle_violation",
                    detail=detail_msg,
                    rule_id=rule_id,
                    replayed_count=tr.replayed_count,
                )
                if return_accepted:
                    verdict.rejected.append(rej)
                else:
                    verdict.accepted_count = max(0, (verdict.accepted_count or 0) - 1)
                    if compact:
                        verdict.rejected_count = (verdict.rejected_count or 0) + 1
                        rej_summaries.append(("dag_cycle_violation", rec.record_id, detail_msg, []))
                    else:
                        verdict.rejected.append(rej)
                if self.track_exports:
                    self._all_rejected.append(rej)
                self._coord_store.record_rejected(rej)
            else:
                if return_accepted:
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
        self._increment_coord_plays_counts(surviving_plays, cyclic_ids)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        verdict.stats = {
            "workers": self.workers,
            "read_only": self.read_only,
            "input_records": len(raw_lines),
            "elapsed_ms": round(elapsed_ms, 2),
            "edges_per_sec": round(len(raw_lines) / max(elapsed_ms / 1000.0, 1e-6), 1),
        }
        if compact:
            verdict.stats["rejected_summaries"] = rej_summaries
            verdict.stats["quarantined_summaries"] = q_summaries
        if mus_errors:
            verdict.stats["mus_errors"] = mus_errors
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
        self._worker_deferred = {sid: 0 for sid in range(self.workers)}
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
        seq_lookup: dict[str, int] = {}
        for s_map in self._shard_sample_seqs.values():
            for rid, sv in s_map.items():
                if rid not in seq_lookup or sv < seq_lookup[rid]:
                    seq_lookup[rid] = sv
        merged_occ: dict[str, int] = {}
        merged_meta: dict[str, dict[str, Any]] = {}
        merged_sids: dict[str, set[str]] = defaultdict(set)
        merged_svals: dict[str, list[str]] = defaultdict(list)

        def _add_prop(sig: str, gap_kind: str, target: str, occ: int, sids: list[str], svals: list[str], tql: str, relax: bool) -> None:
            merged_occ[sig] = merged_occ.get(sig, 0) + occ
            if sig not in merged_meta:
                merged_meta[sig] = {
                    "signature": sig,
                    "gap_kind": gap_kind,
                    "target": target,
                    "proposed_tql": tql,
                    "is_relaxing_or_additive": relax,
                }
            for rid in sids:
                merged_sids[sig].add(str(rid))
            sv_list = merged_svals[sig]
            for sv in svals:
                if len(sv_list) < 10 and sv not in sv_list:
                    sv_list.append(sv)

        for sid in sorted(self._shard_proposals):
            for sig, pd in self._shard_proposals[sid].items():
                _add_prop(
                    sig,
                    pd["gap_kind"],
                    pd["target"],
                    int(pd["occurrences"]),
                    list(pd["sample_record_ids"]),
                    list(pd["sample_values"]),
                    pd["proposed_tql"],
                    bool(pd.get("is_relaxing_or_additive", True)),
                )
        for sig, cp in sorted(self._coord_proposals.items()):
            _add_prop(
                sig,
                cp.gap_kind,
                cp.target,
                int(cp.occurrences),
                list(cp.sample_record_ids),
                list(cp.sample_values),
                cp.proposed_tql,
                bool(cp.is_relaxing_or_additive),
            )

        out: list[SchemaGapProposal] = []
        for sig, occ in merged_occ.items():
            if occ < min_occurrences:
                continue
            m = merged_meta[sig]
            ordered_sids = sorted(merged_sids[sig], key=lambda rid: (seq_lookup.get(rid, 10**12), rid))[:5]
            out.append(
                SchemaGapProposal(
                    signature=sig,
                    gap_kind=m["gap_kind"],
                    target=m["target"],
                    occurrences=occ,
                    sample_record_ids=ordered_sids,
                    sample_values=merged_svals[sig][:10],
                    proposed_tql=m["proposed_tql"],
                    is_relaxing_or_additive=m["is_relaxing_or_additive"],
                )
            )
        return sorted(out, key=lambda p: (-p.occurrences, p.signature))

    def top_blocking_dependencies(self, limit: int = 20) -> list[tuple[str, int]]:
        totals: Counter[str] = Counter()
        futs = [self._pools[sid].submit(_worker_top_blocking, sid) for sid in range(self.workers)]
        for fut in futs:
            for dep, cnt in fut.result():
                totals[str(dep)] += int(cnt)
        return sorted(totals.items(), key=lambda x: (-x[1], x[0]))[: max(0, int(limit))]

    def close(self) -> None:
        for pool in self._pools:
            pool.shutdown(wait=True)
        self._coord_store.close()
