"""Pluggable TriageStore implementations (InMemory + WAL-mode SQLite indexed by missing dependencies)."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import tempfile
from collections import Counter
from pathlib import Path
from typing import Iterable, Protocol

from typedb_graph_validator.models import (
    DeltaRecord,
    SchemaGapProposal,
    TriageDisposition,
    TriagedRecord,
)

_SQLITE_IN_CHUNK = 500


def _rid_hash(rid: str) -> bytes:
    """Return a compact 16-byte BLAKE2b digest for distinct ``record_id`` tracking."""
    return hashlib.blake2b(str(rid).encode("utf-8"), digest_size=16).digest()


class TriageStore(Protocol):
    """Persistence interface for known keys, deferred records, conflicts, rejects, and schema-gap proposals."""

    def record_known_keys(self, entries: Iterable[tuple[str, str]]) -> None: ...
    def has_known_keys(self, keys: Iterable[str]) -> dict[str, str]: ...
    def record_dag_edges(self, edges: Iterable[tuple[str, str, str]]) -> None: ...
    def load_dag_edges(self) -> list[tuple[str, str, str]]: ...
    def check_unique_conflicts(self, checks: Iterable[tuple[str, str, str, str]]) -> dict[tuple[str, str, str], str]: ...
    def record_unique_values(self, entries: Iterable[tuple[str, str, str, str]]) -> None: ...
    def get_plays_counts(self, pairs: Iterable[tuple[str, str]]) -> dict[tuple[str, str], int]: ...
    def increment_plays_counts(self, increments: Iterable[tuple[str, str, int]]) -> None: ...
    def park_deferred(self, triaged: TriagedRecord) -> None: ...
    def remove_deferred(self, record_ids: Iterable[str]) -> int: ...
    def pop_ready_for_keys(self, available_keys: Iterable[str]) -> list[DeltaRecord]: ...
    def flush_expired_deferred(self, reason: str = "unresolved_dependency_at_flush") -> list[TriagedRecord]: ...
    def top_blocking_dependencies(self, limit: int | None = 20) -> list[tuple[str, int]]: ...
    def record_quarantined(self, triaged: TriagedRecord) -> None: ...
    def record_rejected(self, triaged: TriagedRecord) -> None: ...
    def record_schema_gap(self, triaged: TriagedRecord, proposal: SchemaGapProposal) -> None: ...
    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]: ...
    def counts(self) -> dict[str, int]: ...
    def export_jsonl(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]: ...
    def close(self) -> None: ...


def _write_exports(
    out_dir: str | Path,
    deferred_rows: list[dict],
    quarantined_rows: list[dict],
    rejected_rows: list[dict],
    proposals: list[SchemaGapProposal],
) -> dict[str, Path]:
    dest = Path(out_dir)
    dest.mkdir(parents=True, exist_ok=True)
    paths: dict[str, Path] = {}

    for fname, rows in (
        ("deferred.jsonl", deferred_rows),
        ("quarantined.jsonl", quarantined_rows),
        ("rejected.jsonl", rejected_rows),
    ):
        fp = dest / fname
        with fp.open("w", encoding="utf-8") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        paths[fname] = fp

    prop_json = dest / "schema_gap_proposals.json"
    prop_json.write_text(
        json.dumps([p.to_dict() for p in proposals], indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    paths["schema_gap_proposals.json"] = prop_json

    tql_path = dest / "proposed_schema_patch.tql"
    lines: list[str] = [
        "# Candidate additive/relaxing TypeQL 3 schema changes synthesized by TGV (typedb-graph-validator).",
        "# Validate back through TSV before applying:",
        "#   typeql-validator <schema_dir> proposed_schema_patch.tql --diff-base-path <schema_dir> --require-additive --require-new-min-zero",
        "",
    ]
    if proposals:
        for p in proposals:
            lines.append(
                f"# [{p.gap_kind}] target={p.target} occurrences={p.occurrences} "
                f"relaxing_or_additive={p.is_relaxing_or_additive}"
            )
            lines.append(p.proposed_tql.rstrip())
            lines.append("")
    else:
        lines.append("# No schema-gap proposals recorded.")
    tql_path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
    paths["proposed_schema_patch.tql"] = tql_path
    return paths


class InMemoryTriageStore:
    """Fast in-memory ``TriageStore`` for tests and single-process ephemeral runs."""

    def __init__(self, *, retain_records: bool = True) -> None:
        self.retain_records = bool(retain_records)
        self._known_keys: dict[str, str] = {}
        self._key_payload_hashes: dict[str, bytes | str] = {}
        self._dag_edges: set[tuple[str, str, str]] = set()
        self._unique_values: dict[tuple[str, str, str], str] = {}
        self._plays_counts: dict[tuple[str, str], int] = {}
        self._deferred: dict[str, TriagedRecord] = {}
        self._deferred_id_hashes: set[bytes] = set()
        self._dep_counts: dict[str, int] = {}
        self._deps_to_rec: dict[str, set[str]] = {}
        self._rec_to_deps: dict[str, set[str]] = {}
        self._quarantined: list[TriagedRecord] = []
        self._quarantined_count: int = 0
        self._rejected: list[TriagedRecord] = []
        self._rejected_count: int = 0
        self._schema_candidates: list[TriagedRecord] = []
        self._schema_candidates_count: int = 0
        self._proposals: dict[str, SchemaGapProposal] = {}
        self._owl_edges: dict[str, DeltaRecord] = {}
        self._owl_player_to_rids: dict[str, set[str]] = {}

    def record_known_keys(self, entries: Iterable[tuple[str, str]]) -> None:
        for k, tname in entries:
            self._known_keys[k] = tname

    def has_known_keys(self, keys: Iterable[str]) -> dict[str, str]:
        return {k: self._known_keys[k] for k in keys if k in self._known_keys}

    def get_key_payload_hashes(self, keys: Iterable[str]) -> dict[str, str]:
        out: dict[str, str] = {}
        for k in keys:
            v = self._key_payload_hashes.get(k)
            if v is not None:
                out[k] = v.hex() if isinstance(v, bytes) else v
        return out

    def record_key_payload_hashes(self, entries: Iterable[tuple[str, str]]) -> None:
        for k, h in entries:
            hs = str(h)
            if len(hs) == 32:
                try:
                    self._key_payload_hashes[str(k)] = bytes.fromhex(hs)
                    continue
                except ValueError:
                    pass
            self._key_payload_hashes[str(k)] = hs

    def record_known_keys_and_hashes(
        self,
        keys: Iterable[tuple[str, str]],
        key_hashes: Iterable[tuple[str, str]],
    ) -> None:
        self.record_known_keys(keys)
        self.record_key_payload_hashes(key_hashes)

    def record_owl_guard_edges(self, records: Iterable[DeltaRecord]) -> None:
        for rec in records:
            self._owl_edges[rec.record_id] = rec
            for pkeys in rec.roles.values():
                for pk in pkeys:
                    self._owl_player_to_rids.setdefault(str(pk), set()).add(rec.record_id)

    def fetch_owl_guard_neighbors(self, player_keys: Iterable[str], *, hops: int = 1) -> list[DeltaRecord]:
        frontier = {str(pk) for pk in player_keys if pk}
        seen_pkeys = set(frontier)
        found_rids: set[str] = set()
        out: list[DeltaRecord] = []
        max_hops = max(1, int(hops))
        for hop_i in range(max_hops):
            if not frontier:
                break
            next_frontier: set[str] = set()
            for pk in frontier:
                for rid in self._owl_player_to_rids.get(pk, ()):
                    if rid in found_rids:
                        continue
                    found_rids.add(rid)
                    rec = self._owl_edges.get(rid)
                    if rec is None:
                        continue
                    out.append(rec)
                    if hop_i + 1 < max_hops:
                        for pkeys in rec.roles.values():
                            for npk in pkeys:
                                s_npk = str(npk)
                                if s_npk not in seen_pkeys:
                                    seen_pkeys.add(s_npk)
                                    next_frontier.add(s_npk)
            frontier = next_frontier
        return out

    def merge_state_from(self, src: "InMemoryTriageStore") -> None:
        """Copy state dictionaries (keys, hashes, DAG, unique, plays, OWL guard edges) into self."""
        self._known_keys.update(src._known_keys)
        self._key_payload_hashes.update(src._key_payload_hashes)
        self._dag_edges.update(src._dag_edges)
        self._unique_values.update(src._unique_values)
        for k, cnt in src._plays_counts.items():
            self._plays_counts[k] = max(self._plays_counts.get(k, 0), cnt)
        if src._owl_edges:
            self.record_owl_guard_edges(src._owl_edges.values())

    def export_seed_state(self) -> dict[str, Any]:
        """Serialize core state dicts for single-copy hydration across spawned worker processes."""
        return {
            "known_keys": dict(self._known_keys),
            "key_payload_hashes": {
                k: (v.hex() if isinstance(v, bytes) else v)
                for k, v in self._key_payload_hashes.items()
            },
            "dag_edges": list(self._dag_edges),
            "unique_values": list(self._unique_values.items()),
            "plays_counts": list(self._plays_counts.items()),
            "owl_edges": [rec.to_dict() for rec in self._owl_edges.values()],
        }

    def merge_seed_state(self, state: dict[str, Any]) -> None:
        """Merge a serialized state dict produced by ``export_seed_state`` into self."""
        if state.get("known_keys"):
            self._known_keys.update(state["known_keys"])
        if state.get("key_payload_hashes"):
            self.record_key_payload_hashes(state["key_payload_hashes"].items())
        if state.get("dag_edges"):
            self.record_dag_edges(state["dag_edges"])
        if state.get("unique_values"):
            self.record_unique_values((ot, an, av, ok) for (ot, an, av), ok in state["unique_values"])
        for (pk, rr), cnt in state.get("plays_counts") or ():
            k = (str(pk), str(rr))
            self._plays_counts[k] = max(self._plays_counts.get(k, 0), int(cnt))
        owl_dicts = state.get("owl_edges") or ()
        if owl_dicts:
            self.record_owl_guard_edges(DeltaRecord.from_dict(d) for d in owl_dicts)

    def record_dag_edges(self, edges: Iterable[tuple[str, str, str]]) -> None:
        for e in edges:
            self._dag_edges.add((str(e[0]), str(e[1]), str(e[2])))

    def load_dag_edges(self) -> list[tuple[str, str, str]]:
        return sorted(self._dag_edges)

    def check_unique_conflicts(self, checks: Iterable[tuple[str, str, str, str]]) -> dict[tuple[str, str, str], str]:
        conflicts: dict[tuple[str, str, str], str] = {}
        for otype, attr, val, owner_key in checks:
            k = (str(otype), str(attr), str(val))
            existing = self._unique_values.get(k)
            if existing is not None and existing != owner_key:
                conflicts[k] = existing
        return conflicts

    def record_unique_values(self, entries: Iterable[tuple[str, str, str, str]]) -> None:
        for otype, attr, val, owner_key in entries:
            self._unique_values[(str(otype), str(attr), str(val))] = str(owner_key)

    def get_plays_counts(self, pairs: Iterable[tuple[str, str]]) -> dict[tuple[str, str], int]:
        out: dict[tuple[str, str], int] = {}
        for pk, rr in pairs:
            k = (str(pk), str(rr))
            if k in self._plays_counts:
                out[k] = self._plays_counts[k]
        return out

    def increment_plays_counts(self, increments: Iterable[tuple[str, str, int]]) -> None:
        for pk, rr, delta in increments:
            k = (str(pk), str(rr))
            self._plays_counts[k] = self._plays_counts.get(k, 0) + int(delta)

    def park_deferred(self, triaged: TriagedRecord) -> None:
        rid = triaged.record.record_id
        if not self.retain_records:
            h = _rid_hash(rid)
            is_new = h not in self._deferred_id_hashes
            self._deferred_id_hashes.add(h)
            if is_new:
                for d in triaged.missing_deps:
                    if d not in self._known_keys:
                        self._dep_counts[d] = self._dep_counts.get(d, 0) + 1
            return
        old_deps = self._rec_to_deps.pop(rid, set())
        for d in old_deps:
            s = self._deps_to_rec.get(d)
            if s:
                s.discard(rid)
                if not s:
                    del self._deps_to_rec[d]
        deps = {d for d in triaged.missing_deps if d not in self._known_keys}
        self._deferred[rid] = triaged
        self._rec_to_deps[rid] = deps
        for d in deps:
            self._deps_to_rec.setdefault(d, set()).add(rid)

    def remove_deferred(self, record_ids: Iterable[str]) -> int:
        removed = 0
        if not self.retain_records:
            for rid in record_ids:
                h = _rid_hash(rid)
                if h in self._deferred_id_hashes:
                    self._deferred_id_hashes.discard(h)
                    removed += 1
            return removed
        for rid in record_ids:
            if rid in self._deferred:
                self._deferred.pop(rid, None)
                removed += 1
            old_deps = self._rec_to_deps.pop(rid, set())
            for d in old_deps:
                s = self._deps_to_rec.get(d)
                if s:
                    s.discard(rid)
                    if not s:
                        del self._deps_to_rec[d]
        return removed

    def pop_ready_for_keys(self, available_keys: Iterable[str]) -> list[DeltaRecord]:
        out: list[DeltaRecord] = []
        touched: set[str] = set()
        for k in available_keys:
            rids = self._deps_to_rec.pop(k, None)
            if not rids:
                continue
            for rid in rids:
                rec_deps = self._rec_to_deps.get(rid)
                if rec_deps is not None:
                    rec_deps.discard(k)
                    touched.add(rid)
        for rid in sorted(touched):
            if not self._rec_to_deps.get(rid):
                self._rec_to_deps.pop(rid, None)
                tr = self._deferred.pop(rid, None)
                if tr is not None:
                    tr.record.metadata["_replayed_count"] = tr.replayed_count + 1
                    out.append(tr.record)
        return out

    def top_blocking_dependencies(self, limit: int | None = 20) -> list[tuple[str, int]]:
        if not self.retain_records:
            items = sorted(self._dep_counts.items(), key=lambda x: (-x[1], x[0]))
            return items if limit is None else items[: max(0, int(limit))]
        counter = Counter({dep: len(rids) for dep, rids in self._deps_to_rec.items() if rids})
        items = sorted(counter.items(), key=lambda x: (-x[1], x[0]))
        return items if limit is None else items[: max(0, int(limit))]

    def record_quarantined(self, triaged: TriagedRecord) -> None:
        if not self.retain_records:
            self._quarantined_count += 1
            return
        self._quarantined.append(triaged)

    def record_rejected(self, triaged: TriagedRecord) -> None:
        if not self.retain_records:
            self._rejected_count += 1
            return
        self._rejected.append(triaged)

    def record_schema_gap(self, triaged: TriagedRecord, proposal: SchemaGapProposal) -> None:
        if self.retain_records:
            self._schema_candidates.append(triaged)
        else:
            self._schema_candidates_count += 1
        existing = self._proposals.get(proposal.signature)
        if existing is None:
            self._proposals[proposal.signature] = SchemaGapProposal(
                signature=proposal.signature,
                gap_kind=proposal.gap_kind,
                target=proposal.target,
                occurrences=1,
                sample_record_ids=list(proposal.sample_record_ids[:5]),
                sample_values=list(proposal.sample_values[:10]),
                proposed_tql=proposal.proposed_tql,
                is_relaxing_or_additive=proposal.is_relaxing_or_additive,
            )
        else:
            existing.occurrences += 1
            for sid in proposal.sample_record_ids:
                if len(existing.sample_record_ids) < 5 and sid not in existing.sample_record_ids:
                    existing.sample_record_ids.append(sid)
            for sv in proposal.sample_values:
                if len(existing.sample_values) < 10 and sv not in existing.sample_values:
                    existing.sample_values.append(sv)

    def flush_expired_deferred(self, reason: str = "unresolved_dependency_at_flush") -> list[TriagedRecord]:
        flushed: list[TriagedRecord] = []
        for rid in sorted(self._deferred):
            tr = self._deferred[rid]
            rem = sorted(self._rec_to_deps.get(rid, set()))
            rej = TriagedRecord(
                record=tr.record,
                disposition=TriageDisposition.REJECT,
                reason_code=reason,
                detail=f"Deferred record expired with unresolved dependencies: {', '.join(rem)}.",
                missing_deps=rem,
                replayed_count=tr.replayed_count,
            )
            self._rejected.append(rej)
            flushed.append(rej)
        self._deferred.clear()
        self._deferred_id_hashes.clear()
        self._deps_to_rec.clear()
        self._rec_to_deps.clear()
        return flushed

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        return sorted(
            (p for p in self._proposals.values() if p.occurrences >= min_occurrences),
            key=lambda p: (-p.occurrences, p.signature),
        )

    def counts(self) -> dict[str, int]:
        return {
            "known_keys": len(self._known_keys),
            "dag_edges": len(self._dag_edges),
            "unique_values": len(self._unique_values),
            "plays_counts": len(self._plays_counts),
            "deferred": len(self._deferred) if self.retain_records else len(self._deferred_id_hashes),
            "quarantined": len(self._quarantined) if self.retain_records else self._quarantined_count,
            "schema_candidates": len(self._schema_candidates) if self.retain_records else self._schema_candidates_count,
            "schema_gap_proposals": len(self._proposals),
            "rejected": len(self._rejected) if self.retain_records else self._rejected_count,
        }

    def export_jsonl(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]:
        return _write_exports(
            out_dir,
            [t.to_dict() for t in self._deferred.values()],
            [t.to_dict() for t in self._quarantined],
            [t.to_dict() for t in self._rejected],
            self.list_schema_gap_proposals(min_occurrences=min_gap_occurrences),
        )

    def close(self) -> None:
        return None


def _hydrate_overlay_from_conn(conn: sqlite3.Connection, overlay: InMemoryTriageStore) -> None:
    """Populate an in-memory overlay from an open SQLite connection using SELECTs only."""
    tables = {
        str(r[0])
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if "known_keys" in tables:
        overlay.record_known_keys(conn.execute("SELECT key_val, type_name FROM known_keys").fetchall())
    if "key_payload_hashes" in tables:
        overlay.record_key_payload_hashes(
            conn.execute("SELECT key_val, payload_hash FROM key_payload_hashes").fetchall()
        )
    if "dag_edges" in tables:
        overlay.record_dag_edges(conn.execute("SELECT relation, src, dst FROM dag_edges").fetchall())
    if "unique_values" in tables:
        overlay.record_unique_values(
            conn.execute("SELECT owner_type, attr_name, attr_val, owner_key FROM unique_values").fetchall()
        )
    if "plays_counts" in tables:
        overlay.increment_plays_counts(
            conn.execute("SELECT player_key, rel_role, count FROM plays_counts").fetchall()
        )
    if "owl_guard_edges" in tables:
        owl_recs = [
            DeltaRecord.from_dict(json.loads(rjson))
            for (rjson,) in conn.execute("SELECT record_json FROM owl_guard_edges").fetchall()
        ]
        if owl_recs:
            overlay.record_owl_guard_edges(owl_recs)
    if "deferred_records" in tables and "deferred_deps" in tables:
        deps_by_rec: dict[str, list[str]] = {}
        for dep_k, rid in conn.execute("SELECT dep_key, record_id FROM deferred_deps").fetchall():
            deps_by_rec.setdefault(str(rid), []).append(str(dep_k))
        for rid, rjson, rcode, detail, rcnt in conn.execute(
            "SELECT record_id, record_json, reason_code, detail, replayed_count FROM deferred_records"
        ).fetchall():
            rec = DeltaRecord.from_dict(json.loads(rjson))
            overlay.park_deferred(
                TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.DEFER,
                    reason_code=str(rcode),
                    detail=str(detail),
                    missing_deps=deps_by_rec.get(str(rid), []),
                    replayed_count=int(rcnt),
                )
            )


class SQLiteTriageStore:
    """Crash-safe WAL-mode SQLite ``TriageStore`` indexed by missing dependency keys.

    When ``read_only=True``, an existing SQLite file is opened strictly with
    ``mode=ro`` (plus ``immutable=1`` when no non-empty ``-wal`` sidecar exists)
    to hydrate an in-memory overlay and closed immediately;
    no directories or bytes are ever written to disk.
    """

    def __init__(self, path: str | Path, *, read_only: bool = False, retain_records: bool = True) -> None:
        self.path = Path(path)
        self.read_only = bool(read_only)
        self.retain_records = bool(retain_records)
        self._overlay: InMemoryTriageStore | None = None
        self._conn: sqlite3.Connection | None = None
        self._has_deferred: bool = False
        if self.read_only:
            self._overlay = InMemoryTriageStore(retain_records=self.retain_records)
            if self.path.exists():
                self._hydrate_overlay_readonly()
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.path))
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA synchronous=NORMAL;")
        self._init_schema()
        self._has_deferred = bool(
            self._conn.execute("SELECT 1 FROM deferred_records LIMIT 1").fetchone()
        )

    def _hydrate_overlay_readonly(self) -> None:
        assert self._overlay is not None
        wal_path = Path(f"{self.path}-wal")
        try:
            has_wal = wal_path.exists() and wal_path.stat().st_size > 0
        except OSError as exc:
            raise OSError(
                exc.errno,
                f"Failed to inspect read-only WAL sidecar '{wal_path}' for '{self.path}': {exc.strerror or exc}",
                str(wal_path),
            ) from exc
        if has_wal:
            # Always hydrate non-empty WAL via a private temp copy so SQLite NEVER creates or mutates -shm in source dir!
            try:
                with tempfile.TemporaryDirectory(prefix="tgv_ro_wal_") as td:
                    tmp_db = Path(td) / "db.sqlite"
                    shutil.copy2(self.path, tmp_db)
                    shutil.copy2(wal_path, Path(f"{tmp_db}-wal"))
                    uri = f"{tmp_db.resolve().as_uri()}?mode=ro"
                    conn = sqlite3.connect(uri, uri=True)
                    try:
                        _hydrate_overlay_from_conn(conn, self._overlay)
                    finally:
                        conn.close()
            except OSError as exc:
                raise OSError(
                    exc.errno,
                    f"Failed to create read-only WAL copy for '{self.path}' (WAL '{wal_path}'): {exc.strerror or exc}",
                    str(self.path),
                ) from exc
            return
        try:
            uri = f"{self.path.resolve().as_uri()}?mode=ro&immutable=1"
            conn = sqlite3.connect(uri, uri=True)
            try:
                _hydrate_overlay_from_conn(conn, self._overlay)
            finally:
                conn.close()
        except OSError as exc:
            raise OSError(
                exc.errno,
                f"Failed to open read-only SQLite store '{self.path}': {exc.strerror or exc}",
                str(self.path),
            ) from exc

    def to_readonly_overlay(self) -> InMemoryTriageStore:
        """Return an in-memory overlay hydrated via SELECTs only, guaranteeing zero disk writes."""
        if self._overlay is not None:
            return self._overlay
        overlay = InMemoryTriageStore()
        if self._conn is not None:
            _hydrate_overlay_from_conn(self._conn, overlay)
        return overlay

    def _init_schema(self) -> None:
        assert self._conn is not None
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS known_keys (
                key_val TEXT PRIMARY KEY,
                type_name TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS key_payload_hashes (
                key_val TEXT PRIMARY KEY,
                payload_hash TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dag_edges (
                relation TEXT NOT NULL,
                src TEXT NOT NULL,
                dst TEXT NOT NULL,
                PRIMARY KEY (relation, src, dst)
            );
            CREATE TABLE IF NOT EXISTS unique_values (
                owner_type TEXT NOT NULL,
                attr_name TEXT NOT NULL,
                attr_val TEXT NOT NULL,
                owner_key TEXT NOT NULL,
                PRIMARY KEY (owner_type, attr_name, attr_val)
            );
            CREATE TABLE IF NOT EXISTS plays_counts (
                player_key TEXT NOT NULL,
                rel_role TEXT NOT NULL,
                count INTEGER NOT NULL,
                PRIMARY KEY (player_key, rel_role)
            );
            CREATE TABLE IF NOT EXISTS deferred_records (
                record_id TEXT PRIMARY KEY,
                record_json TEXT NOT NULL,
                reason_code TEXT NOT NULL,
                detail TEXT NOT NULL,
                replayed_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS deferred_deps (
                dep_key TEXT NOT NULL,
                record_id TEXT NOT NULL,
                PRIMARY KEY (dep_key, record_id)
            );
            CREATE INDEX IF NOT EXISTS idx_deferred_deps_key ON deferred_deps(dep_key);
            CREATE INDEX IF NOT EXISTS idx_deferred_deps_rec ON deferred_deps(record_id);
            CREATE TABLE IF NOT EXISTS quarantined_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_id TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rejected_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_id TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS schema_candidates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                record_id TEXT NOT NULL,
                signature TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS schema_gap_proposals (
                signature TEXT PRIMARY KEY,
                gap_kind TEXT NOT NULL,
                target TEXT NOT NULL,
                occurrences INTEGER NOT NULL,
                sample_record_ids_json TEXT NOT NULL,
                sample_values_json TEXT NOT NULL,
                proposed_tql TEXT NOT NULL,
                is_relaxing_or_additive INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS owl_guard_edges (
                record_id TEXT PRIMARY KEY,
                rel_type TEXT NOT NULL,
                record_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS owl_guard_edge_players (
                player_key TEXT NOT NULL,
                record_id TEXT NOT NULL,
                PRIMARY KEY (player_key, record_id)
            );
            CREATE INDEX IF NOT EXISTS idx_owl_guard_players_key ON owl_guard_edge_players(player_key);
            CREATE TABLE IF NOT EXISTS shard_meta (
                key TEXT PRIMARY KEY,
                val TEXT NOT NULL
            );
            """
        )
        self._conn.commit()

    def get_meta(self, key: str) -> str | None:
        if self._overlay is not None:
            return None
        assert self._conn is not None
        row = self._conn.execute("SELECT val FROM shard_meta WHERE key = ?", (str(key),)).fetchone()
        return str(row[0]) if row is not None else None

    def set_meta(self, key: str, val: str) -> None:
        if self._overlay is not None:
            return
        assert self._conn is not None
        self._conn.execute(
            "INSERT OR REPLACE INTO shard_meta (key, val) VALUES (?, ?)",
            (str(key), str(val)),
        )
        self._conn.commit()

    def replace_state_from(self, src: InMemoryTriageStore) -> None:
        """Merge non-deferred state and replace all deferred rows with ``src._deferred``."""
        self.merge_state_from(src)
        if self._overlay is not None:
            self._overlay._deferred.clear()
            self._overlay._deferred_id_hashes.clear()
            self._overlay._rec_to_deps.clear()
            self._overlay._deps_to_rec.clear()
            self._overlay._dep_counts.clear()
            for tr in src._deferred.values():
                self._overlay.park_deferred(tr)
            return
        assert self._conn is not None
        self._conn.execute("DELETE FROM deferred_deps")
        self._conn.execute("DELETE FROM deferred_records")
        self._has_deferred = False
        self._conn.commit()
        for tr in src._deferred.values():
            self.park_deferred(tr)

    def record_known_keys(self, entries: Iterable[tuple[str, str]]) -> None:
        if self._overlay is not None:
            self._overlay.record_known_keys(entries)
            return
        rows = list(entries)
        if not rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            "INSERT OR REPLACE INTO known_keys (key_val, type_name) VALUES (?, ?)",
            rows,
        )
        self._conn.commit()

    def has_known_keys(self, keys: Iterable[str]) -> dict[str, str]:
        if self._overlay is not None:
            return self._overlay.has_known_keys(keys)
        unique_keys = list({str(k) for k in keys})
        found: dict[str, str] = {}
        assert self._conn is not None
        for i in range(0, len(unique_keys), _SQLITE_IN_CHUNK):
            chunk = unique_keys[i : i + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            cur = self._conn.execute(
                f"SELECT key_val, type_name FROM known_keys WHERE key_val IN ({ph})",
                chunk,
            )
            for kv, tn in cur.fetchall():
                found[kv] = tn
        return found

    def get_key_payload_hashes(self, keys: Iterable[str]) -> dict[str, str]:
        if self._overlay is not None:
            return self._overlay.get_key_payload_hashes(keys)
        unique_keys = list({str(k) for k in keys})
        found: dict[str, str] = {}
        assert self._conn is not None
        for i in range(0, len(unique_keys), _SQLITE_IN_CHUNK):
            chunk = unique_keys[i : i + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            cur = self._conn.execute(
                f"SELECT key_val, payload_hash FROM key_payload_hashes WHERE key_val IN ({ph})",
                chunk,
            )
            for kv, phash in cur.fetchall():
                found[str(kv)] = str(phash)
        return found

    def record_key_payload_hashes(self, entries: Iterable[tuple[str, str]]) -> None:
        if self._overlay is not None:
            self._overlay.record_key_payload_hashes(entries)
            return
        rows = [(str(k), str(h)) for k, h in entries]
        if not rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            "INSERT OR IGNORE INTO key_payload_hashes (key_val, payload_hash) VALUES (?, ?)",
            rows,
        )
        self._conn.commit()

    def record_known_keys_and_hashes(
        self,
        keys: Iterable[tuple[str, str]],
        key_hashes: Iterable[tuple[str, str]],
    ) -> None:
        if self._overlay is not None:
            self._overlay.record_known_keys_and_hashes(keys, key_hashes)
            return
        k_rows = list(keys)
        h_rows = [(str(k), str(h)) for k, h in key_hashes]
        if not k_rows and not h_rows:
            return
        assert self._conn is not None
        if k_rows:
            self._conn.executemany(
                "INSERT OR REPLACE INTO known_keys (key_val, type_name) VALUES (?, ?)",
                k_rows,
            )
        if h_rows:
            self._conn.executemany(
                "INSERT OR IGNORE INTO key_payload_hashes (key_val, payload_hash) VALUES (?, ?)",
                h_rows,
            )
        self._conn.commit()

    def record_owl_guard_edges(self, records: Iterable[DeltaRecord]) -> None:
        if self._overlay is not None:
            self._overlay.record_owl_guard_edges(records)
            return
        edge_rows: list[tuple[str, str, str]] = []
        player_rows: list[tuple[str, str]] = []
        for rec in records:
            edge_rows.append((rec.record_id, rec.type_name, json.dumps(rec.to_dict(), separators=(",", ":"))))
            for pkeys in rec.roles.values():
                for pk in pkeys:
                    player_rows.append((str(pk), rec.record_id))
        if not edge_rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            "INSERT OR REPLACE INTO owl_guard_edges (record_id, rel_type, record_json) VALUES (?, ?, ?)",
            edge_rows,
        )
        if player_rows:
            self._conn.executemany(
                "INSERT OR IGNORE INTO owl_guard_edge_players (player_key, record_id) VALUES (?, ?)",
                player_rows,
            )
        self._conn.commit()

    def fetch_owl_guard_neighbors(self, player_keys: Iterable[str], *, hops: int = 1) -> list[DeltaRecord]:
        if self._overlay is not None:
            return self._overlay.fetch_owl_guard_neighbors(player_keys, hops=hops)
        assert self._conn is not None
        frontier = {str(pk) for pk in player_keys if pk}
        seen_pkeys = set(frontier)
        found_rids: set[str] = set()
        out: list[DeltaRecord] = []
        max_hops = max(1, int(hops))
        for hop_i in range(max_hops):
            if not frontier:
                break
            f_list = list(frontier)
            new_rids: list[str] = []
            for i in range(0, len(f_list), _SQLITE_IN_CHUNK):
                chunk = f_list[i : i + _SQLITE_IN_CHUNK]
                ph = ",".join("?" for _ in chunk)
                cur = self._conn.execute(
                    f"SELECT DISTINCT record_id FROM owl_guard_edge_players WHERE player_key IN ({ph})",
                    chunk,
                )
                for (rid,) in cur.fetchall():
                    s_rid = str(rid)
                    if s_rid not in found_rids:
                        found_rids.add(s_rid)
                        new_rids.append(s_rid)
            next_frontier: set[str] = set()
            for i in range(0, len(new_rids), _SQLITE_IN_CHUNK):
                chunk = new_rids[i : i + _SQLITE_IN_CHUNK]
                ph = ",".join("?" for _ in chunk)
                cur = self._conn.execute(
                    f"SELECT record_json FROM owl_guard_edges WHERE record_id IN ({ph})",
                    chunk,
                )
                for (rjson,) in cur.fetchall():
                    rec = DeltaRecord.from_dict(json.loads(rjson))
                    out.append(rec)
                    if hop_i + 1 < max_hops:
                        for pkeys in rec.roles.values():
                            for npk in pkeys:
                                s_npk = str(npk)
                                if s_npk not in seen_pkeys:
                                    seen_pkeys.add(s_npk)
                                    next_frontier.add(s_npk)
            frontier = next_frontier
        return out

    def merge_state_from(self, src: InMemoryTriageStore) -> None:
        """Seed this SQLite store (or its read-only overlay) from an in-memory overlay."""
        if self._overlay is not None:
            self._overlay.merge_state_from(src)
            return
        self.record_known_keys_and_hashes(src._known_keys.items(), src._key_payload_hashes.items())
        if src._dag_edges:
            self.record_dag_edges(src._dag_edges)
        if src._unique_values:
            self.record_unique_values((ot, an, av, ok) for (ot, an, av), ok in src._unique_values.items())
        if src._plays_counts:
            self.increment_plays_counts((pk, rr, cnt) for (pk, rr), cnt in src._plays_counts.items())
        if src._owl_edges:
            self.record_owl_guard_edges(src._owl_edges.values())

    def merge_seed_state(self, state: dict[str, Any]) -> None:
        """Seed this SQLite store (or its read-only overlay) from a serialized seed state dict."""
        if self._overlay is not None:
            self._overlay.merge_seed_state(state)
            return
        tmp = InMemoryTriageStore(retain_records=False)
        tmp.merge_seed_state(state)
        self.merge_state_from(tmp)

    def record_dag_edges(self, edges: Iterable[tuple[str, str, str]]) -> None:
        if self._overlay is not None:
            self._overlay.record_dag_edges(edges)
            return
        rows = [(str(r), str(s), str(d)) for r, s, d in edges]
        if not rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            "INSERT OR IGNORE INTO dag_edges (relation, src, dst) VALUES (?, ?, ?)",
            rows,
        )
        self._conn.commit()

    def load_dag_edges(self) -> list[tuple[str, str, str]]:
        if self._overlay is not None:
            return self._overlay.load_dag_edges()
        assert self._conn is not None
        cur = self._conn.execute("SELECT relation, src, dst FROM dag_edges ORDER BY relation, src, dst")
        return [(str(r[0]), str(r[1]), str(r[2])) for r in cur.fetchall()]

    def check_unique_conflicts(self, checks: Iterable[tuple[str, str, str, str]]) -> dict[tuple[str, str, str], str]:
        if self._overlay is not None:
            return self._overlay.check_unique_conflicts(checks)
        items = list(checks)
        conflicts: dict[tuple[str, str, str], str] = {}
        assert self._conn is not None
        for otype, attr, val, owner_key in items:
            row = self._conn.execute(
                "SELECT owner_key FROM unique_values WHERE owner_type = ? AND attr_name = ? AND attr_val = ?",
                (str(otype), str(attr), str(val)),
            ).fetchone()
            if row is not None and str(row[0]) != str(owner_key):
                conflicts[(str(otype), str(attr), str(val))] = str(row[0])
        return conflicts

    def record_unique_values(self, entries: Iterable[tuple[str, str, str, str]]) -> None:
        if self._overlay is not None:
            self._overlay.record_unique_values(entries)
            return
        rows = [(str(t), str(a), str(v), str(ok)) for t, a, v, ok in entries]
        if not rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            "INSERT OR REPLACE INTO unique_values (owner_type, attr_name, attr_val, owner_key) VALUES (?, ?, ?, ?)",
            rows,
        )
        self._conn.commit()

    def get_plays_counts(self, pairs: Iterable[tuple[str, str]]) -> dict[tuple[str, str], int]:
        if self._overlay is not None:
            return self._overlay.get_plays_counts(pairs)
        uniq = list({(str(pk), str(rr)) for pk, rr in pairs})
        found: dict[tuple[str, str], int] = {}
        assert self._conn is not None
        for pk, rr in uniq:
            row = self._conn.execute(
                "SELECT count FROM plays_counts WHERE player_key = ? AND rel_role = ?",
                (pk, rr),
            ).fetchone()
            if row is not None:
                found[(pk, rr)] = int(row[0])
        return found

    def increment_plays_counts(self, increments: Iterable[tuple[str, str, int]]) -> None:
        if self._overlay is not None:
            self._overlay.increment_plays_counts(increments)
            return
        rows = [(str(pk), str(rr), int(d)) for pk, rr, d in increments if int(d) != 0]
        if not rows:
            return
        assert self._conn is not None
        self._conn.executemany(
            """
            INSERT INTO plays_counts (player_key, rel_role, count) VALUES (?, ?, ?)
            ON CONFLICT(player_key, rel_role) DO UPDATE SET count = count + excluded.count
            """,
            rows,
        )
        self._conn.commit()

    def park_deferred(self, triaged: TriagedRecord) -> None:
        if self._overlay is not None:
            self._overlay.park_deferred(triaged)
            return
        assert self._conn is not None
        rid = triaged.record.record_id
        known = self.has_known_keys(triaged.missing_deps)
        rem_deps = sorted({d for d in triaged.missing_deps if d not in known})
        self._conn.execute("DELETE FROM deferred_deps WHERE record_id = ?", (rid,))
        self._conn.execute(
            """
            INSERT OR REPLACE INTO deferred_records
                (record_id, record_json, reason_code, detail, replayed_count)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                rid,
                json.dumps(triaged.record.to_dict(), ensure_ascii=False),
                triaged.reason_code,
                triaged.detail,
                int(triaged.replayed_count),
            ),
        )
        if rem_deps:
            self._conn.executemany(
                "INSERT OR IGNORE INTO deferred_deps (dep_key, record_id) VALUES (?, ?)",
                [(d, rid) for d in rem_deps],
            )
        self._has_deferred = True
        self._conn.commit()

    def remove_deferred(self, record_ids: Iterable[str]) -> int:
        if self._overlay is not None:
            return self._overlay.remove_deferred(record_ids)
        if not self._has_deferred:
            return 0
        rids = list({str(r) for r in record_ids if r})
        if not rids:
            return 0
        assert self._conn is not None
        removed = 0
        for i in range(0, len(rids), _SQLITE_IN_CHUNK):
            chunk = rids[i : i + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            self._conn.execute(f"DELETE FROM deferred_deps WHERE record_id IN ({ph})", chunk)
            cur = self._conn.execute(f"DELETE FROM deferred_records WHERE record_id IN ({ph})", chunk)
            removed += int(cur.rowcount or 0)
        if removed:
            self._conn.commit()
            self._has_deferred = bool(
                self._conn.execute("SELECT 1 FROM deferred_records LIMIT 1").fetchone()
            )
        return removed

    def pop_ready_for_keys(self, available_keys: Iterable[str]) -> list[DeltaRecord]:
        if self._overlay is not None:
            return self._overlay.pop_ready_for_keys(available_keys)
        assert self._conn is not None
        avail = list({str(k) for k in available_keys})
        if not avail:
            return []
        affected: set[str] = set()
        for i in range(0, len(avail), _SQLITE_IN_CHUNK):
            chunk = avail[i : i + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            cur = self._conn.execute(
                f"SELECT DISTINCT record_id FROM deferred_deps WHERE dep_key IN ({ph})",
                chunk,
            )
            for (rid,) in cur.fetchall():
                affected.add(rid)
            self._conn.execute(
                f"DELETE FROM deferred_deps WHERE dep_key IN ({ph})",
                chunk,
            )
        if not affected:
            return []

        ready_records: list[DeltaRecord] = []
        aff_list = sorted(affected)
        for i in range(0, len(aff_list), _SQLITE_IN_CHUNK):
            chunk = aff_list[i : i + _SQLITE_IN_CHUNK]
            ph = ",".join("?" for _ in chunk)
            cur = self._conn.execute(
                f"""
                SELECT d.record_id, d.record_json, d.replayed_count
                FROM deferred_records d
                WHERE d.record_id IN ({ph})
                  AND NOT EXISTS (
                      SELECT 1 FROM deferred_deps x WHERE x.record_id = d.record_id
                  )
                ORDER BY d.record_id
                """,
                chunk,
            )
            rows = cur.fetchall()
            if not rows:
                continue
            done_ids = [r[0] for r in rows]
            done_ph = ",".join("?" for _ in done_ids)
            self._conn.execute(f"DELETE FROM deferred_records WHERE record_id IN ({done_ph})", done_ids)
            for _rid, rjson, rcnt in rows:
                rec = DeltaRecord.from_dict(json.loads(rjson))
                rec.metadata["_replayed_count"] = int(rcnt) + 1
                ready_records.append(rec)
        self._conn.commit()
        return ready_records

    def top_blocking_dependencies(self, limit: int | None = 20) -> list[tuple[str, int]]:
        if self._overlay is not None:
            return self._overlay.top_blocking_dependencies(limit=limit)
        assert self._conn is not None
        if limit is None:
            cur = self._conn.execute(
                """
                SELECT dep_key, COUNT(DISTINCT record_id) AS cnt
                FROM deferred_deps
                GROUP BY dep_key
                ORDER BY cnt DESC, dep_key ASC
                """
            )
        else:
            cur = self._conn.execute(
                """
                SELECT dep_key, COUNT(DISTINCT record_id) AS cnt
                FROM deferred_deps
                GROUP BY dep_key
                ORDER BY cnt DESC, dep_key ASC
                LIMIT ?
                """,
                (max(0, int(limit)),),
            )
        return [(str(r[0]), int(r[1])) for r in cur.fetchall()]

    def flush_expired_deferred(self, reason: str = "unresolved_dependency_at_flush") -> list[TriagedRecord]:
        if self._overlay is not None:
            return self._overlay.flush_expired_deferred(reason=reason)
        assert self._conn is not None
        cur = self._conn.execute(
            "SELECT record_id, record_json, replayed_count FROM deferred_records ORDER BY record_id"
        )
        rows = cur.fetchall()
        flushed: list[TriagedRecord] = []
        for rid, rjson, rcnt in rows:
            dep_cur = self._conn.execute(
                "SELECT dep_key FROM deferred_deps WHERE record_id = ? ORDER BY dep_key",
                (rid,),
            )
            rem = [d[0] for d in dep_cur.fetchall()]
            rec = DeltaRecord.from_dict(json.loads(rjson))
            rej = TriagedRecord(
                record=rec,
                disposition=TriageDisposition.REJECT,
                reason_code=reason,
                detail=f"Deferred record expired with unresolved dependencies: {', '.join(rem)}.",
                missing_deps=rem,
                replayed_count=int(rcnt),
            )
            self._conn.execute(
                "INSERT INTO rejected_records (record_id, payload_json) VALUES (?, ?)",
                (rid, json.dumps(rej.to_dict(), ensure_ascii=False)),
            )
            flushed.append(rej)
        self._conn.execute("DELETE FROM deferred_deps")
        self._conn.execute("DELETE FROM deferred_records")
        self._has_deferred = False
        self._conn.commit()
        return flushed

    def record_quarantined(self, triaged: TriagedRecord) -> None:
        if self._overlay is not None:
            self._overlay.record_quarantined(triaged)
            return
        assert self._conn is not None
        self._conn.execute(
            "INSERT INTO quarantined_records (record_id, payload_json) VALUES (?, ?)",
            (triaged.record.record_id, json.dumps(triaged.to_dict(), ensure_ascii=False)),
        )
        self._conn.commit()

    def record_rejected(self, triaged: TriagedRecord) -> None:
        if self._overlay is not None:
            self._overlay.record_rejected(triaged)
            return
        assert self._conn is not None
        self._conn.execute(
            "INSERT INTO rejected_records (record_id, payload_json) VALUES (?, ?)",
            (triaged.record.record_id, json.dumps(triaged.to_dict(), ensure_ascii=False)),
        )
        self._conn.commit()

    def record_schema_gap(self, triaged: TriagedRecord, proposal: SchemaGapProposal) -> None:
        if self._overlay is not None:
            self._overlay.record_schema_gap(triaged, proposal)
            return
        assert self._conn is not None
        self._conn.execute(
            "INSERT INTO schema_candidates (record_id, signature, payload_json) VALUES (?, ?, ?)",
            (
                triaged.record.record_id,
                proposal.signature,
                json.dumps(triaged.to_dict(), ensure_ascii=False),
            ),
        )
        cur = self._conn.execute(
            """
            SELECT occurrences, sample_record_ids_json, sample_values_json
            FROM schema_gap_proposals WHERE signature = ?
            """,
            (proposal.signature,),
        )
        row = cur.fetchone()
        if row is None:
            self._conn.execute(
                """
                INSERT INTO schema_gap_proposals
                    (signature, gap_kind, target, occurrences, sample_record_ids_json,
                     sample_values_json, proposed_tql, is_relaxing_or_additive)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    proposal.signature,
                    proposal.gap_kind,
                    proposal.target,
                    1,
                    json.dumps(proposal.sample_record_ids[:5], ensure_ascii=False),
                    json.dumps(proposal.sample_values[:10], ensure_ascii=False),
                    proposal.proposed_tql,
                    1 if proposal.is_relaxing_or_additive else 0,
                ),
            )
        else:
            occ, sids_json, svals_json = row
            sids = list(json.loads(sids_json))
            svals = list(json.loads(svals_json))
            for sid in proposal.sample_record_ids:
                if len(sids) < 5 and sid not in sids:
                    sids.append(sid)
            for sv in proposal.sample_values:
                if len(svals) < 10 and sv not in svals:
                    svals.append(sv)
            self._conn.execute(
                """
                UPDATE schema_gap_proposals
                SET occurrences = ?, sample_record_ids_json = ?, sample_values_json = ?
                WHERE signature = ?
                """,
                (int(occ) + 1, json.dumps(sids, ensure_ascii=False), json.dumps(svals, ensure_ascii=False), proposal.signature),
            )
        self._conn.commit()

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        if self._overlay is not None:
            return self._overlay.list_schema_gap_proposals(min_occurrences=min_occurrences)
        assert self._conn is not None
        cur = self._conn.execute(
            """
            SELECT signature, gap_kind, target, occurrences, sample_record_ids_json,
                   sample_values_json, proposed_tql, is_relaxing_or_additive
            FROM schema_gap_proposals
            WHERE occurrences >= ?
            ORDER BY occurrences DESC, signature ASC
            """,
            (int(min_occurrences),),
        )
        return [
            SchemaGapProposal(
                signature=r[0],
                gap_kind=r[1],
                target=r[2],
                occurrences=int(r[3]),
                sample_record_ids=list(json.loads(r[4])),
                sample_values=list(json.loads(r[5])),
                proposed_tql=r[6],
                is_relaxing_or_additive=bool(r[7]),
            )
            for r in cur.fetchall()
        ]

    def counts(self) -> dict[str, int]:
        if self._overlay is not None:
            return self._overlay.counts()
        assert self._conn is not None

        def _cnt(tbl: str) -> int:
            assert self._conn is not None
            return int(self._conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])

        return {
            "known_keys": _cnt("known_keys"),
            "dag_edges": _cnt("dag_edges"),
            "unique_values": _cnt("unique_values"),
            "plays_counts": _cnt("plays_counts"),
            "deferred": _cnt("deferred_records"),
            "quarantined": _cnt("quarantined_records"),
            "schema_candidates": _cnt("schema_candidates"),
            "schema_gap_proposals": _cnt("schema_gap_proposals"),
            "rejected": _cnt("rejected_records"),
        }

    def export_jsonl(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]:
        if self._overlay is not None:
            return self._overlay.export_jsonl(out_dir, min_gap_occurrences=min_gap_occurrences)
        assert self._conn is not None
        def_rows = [
            {
                "record_id": r[0],
                "reason_code": r[2],
                "detail": r[3],
                "replayed_count": int(r[4]),
                "record": json.loads(r[1]),
            }
            for r in self._conn.execute(
                "SELECT record_id, record_json, reason_code, detail, replayed_count FROM deferred_records ORDER BY record_id"
            ).fetchall()
        ]
        q_rows = [json.loads(r[0]) for r in self._conn.execute("SELECT payload_json FROM quarantined_records ORDER BY id").fetchall()]
        rej_rows = [json.loads(r[0]) for r in self._conn.execute("SELECT payload_json FROM rejected_records ORDER BY id").fetchall()]
        return _write_exports(
            out_dir,
            def_rows,
            q_rows,
            rej_rows,
            self.list_schema_gap_proposals(min_occurrences=min_gap_occurrences),
        )

    def close(self) -> None:
        if self._conn is not None:
            if not self.read_only:
                try:
                    self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                except sqlite3.Error:
                    pass
            self._conn.close()
            self._conn = None


def load_consolidated_shards_state(shards_dir: str | Path) -> InMemoryTriageStore:
    """Read ``coordinator.sqlite`` and all ``shard_*.sqlite`` files read-only into one in-memory store."""
    sdir = Path(shards_dir)
    merged = InMemoryTriageStore(retain_records=True)
    db_files: list[Path] = []
    coord = sdir / "coordinator.sqlite"
    if coord.exists():
        db_files.append(coord)
    db_files.extend(sorted(sdir.glob("shard_*.sqlite")))
    for dbp in db_files:
        ro = SQLiteTriageStore(dbp, read_only=True, retain_records=True)
        try:
            assert ro._overlay is not None
            merged.merge_state_from(ro._overlay)
            for tr in ro._overlay._deferred.values():
                merged.park_deferred(tr)
        finally:
            ro.close()
    return merged
