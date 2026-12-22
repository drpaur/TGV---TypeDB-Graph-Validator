"""Data models for TGV continuous-import validation, 5-way triage, and issue resolution."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class TriageDisposition(str, Enum):
    """Five-way triage outcome for each incoming ingestion record."""

    ACCEPT = "ACCEPT"
    DEFER = "DEFER"
    QUARANTINE = "QUARANTINE"
    SCHEMA_CHANGE_CANDIDATE = "SCHEMA_CHANGE_CANDIDATE"
    REJECT = "REJECT"


@dataclass
class DeltaRecord:
    """Single incoming entity or relation instance in an ingestion micro-batch."""

    record_id: str
    kind: str  # "entity" | "relation"
    type_name: str
    key_value: str | None = None
    attributes: dict[str, list[Any]] = field(default_factory=dict)
    roles: dict[str, list[str]] = field(default_factory=dict)
    player_types: dict[str, str] = field(default_factory=dict)
    source_batch: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DeltaRecord:
        if not isinstance(data, dict):
            raise ValueError("DeltaRecord input must be a mapping.")
        record_id = str(data.get("record_id") or data.get("id") or "")
        if not record_id:
            raise ValueError("DeltaRecord requires a non-empty 'record_id' (or 'id').")
        kind = str(data.get("kind") or "").strip().lower()
        if kind not in ("entity", "relation"):
            raise ValueError(f"DeltaRecord {record_id!r} has invalid kind {kind!r} (expected 'entity' or 'relation').")
        type_name = str(data.get("type_name") or data.get("type") or "").strip()
        if not type_name:
            raise ValueError(f"DeltaRecord {record_id!r} requires a non-empty 'type_name' (or 'type').")

        raw_attrs = data.get("attributes") or data.get("attrs") or {}
        norm_attrs: dict[str, list[Any]] = {}
        for k, v in raw_attrs.items():
            if v is None:
                continue
            norm_attrs[str(k)] = list(v) if isinstance(v, (list, tuple)) else [v]

        raw_roles = data.get("roles") or {}
        norm_roles: dict[str, list[str]] = {}
        for k, v in raw_roles.items():
            if v is None:
                continue
            vals = list(v) if isinstance(v, (list, tuple)) else [v]
            norm_roles[str(k)] = [str(x) for x in vals]

        raw_ptypes = data.get("player_types") or {}
        norm_ptypes = {str(k): str(v) for k, v in raw_ptypes.items()}

        key_val = data.get("key_value")
        return cls(
            record_id=record_id,
            kind=kind,
            type_name=type_name,
            key_value=str(key_val) if key_val is not None else None,
            attributes=norm_attrs,
            roles=norm_roles,
            player_types=norm_ptypes,
            source_batch=str(data["source_batch"]) if data.get("source_batch") is not None else None,
            metadata=dict(data.get("metadata") or {}),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "kind": self.kind,
            "type_name": self.type_name,
            "key_value": self.key_value,
            "attributes": {k: list(v) for k, v in self.attributes.items()},
            "roles": {k: list(v) for k, v in self.roles.items()},
            "player_types": dict(self.player_types),
            "source_batch": self.source_batch,
            "metadata": dict(self.metadata),
        }


@dataclass
class DeltaBatch:
    """Micro-batch of incoming ``DeltaRecord`` instances."""

    batch_id: str
    records: list[DeltaRecord]
    source: str | None = None


@dataclass
class TriagedRecord:
    """Result of triaging one ``DeltaRecord`` through TGV."""

    record: DeltaRecord
    disposition: TriageDisposition
    reason_code: str
    detail: str
    rule_id: str | None = None
    missing_deps: list[str] = field(default_factory=list)
    mus: list[str] = field(default_factory=list)
    conflicting_ids: list[str] = field(default_factory=list)
    schema_gap_signature: str | None = None
    replayed_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record.record_id,
            "type_name": self.record.type_name,
            "kind": self.record.kind,
            "key_value": self.record.key_value,
            "disposition": self.disposition.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "rule_id": self.rule_id,
            "missing_deps": list(self.missing_deps),
            "mus": list(self.mus),
            "conflicting_ids": list(self.conflicting_ids),
            "schema_gap_signature": self.schema_gap_signature,
            "replayed_count": self.replayed_count,
            "record": self.record.to_dict(),
        }


@dataclass
class SchemaGapProposal:
    """Aggregated candidate schema-change proposal synthesized from systematic data gaps."""

    signature: str
    gap_kind: str
    target: str
    occurrences: int
    sample_record_ids: list[str]
    sample_values: list[str]
    proposed_tql: str
    is_relaxing_or_additive: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "signature": self.signature,
            "gap_kind": self.gap_kind,
            "target": self.target,
            "occurrences": self.occurrences,
            "sample_record_ids": list(self.sample_record_ids),
            "sample_values": list(self.sample_values),
            "proposed_tql": self.proposed_tql,
            "is_relaxing_or_additive": self.is_relaxing_or_additive,
        }


@dataclass
class ResolutionItem:
    """Actionable remediation guidance item attached to TGV reports."""

    category: str  # "REJECT" | "DEFER" | "QUARANTINE" | "SCHEMA_CHANGE_CANDIDATE"
    code: str
    affected_count: int
    summary: str
    recommended_action: str
    sample_record_ids: list[str] = field(default_factory=list)
    evidence: list[str] = field(default_factory=list)
    proposed_tql: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "code": self.code,
            "affected_count": self.affected_count,
            "summary": self.summary,
            "recommended_action": self.recommended_action,
            "sample_record_ids": list(self.sample_record_ids),
            "evidence": list(self.evidence),
            "proposed_tql": self.proposed_tql,
        }


@dataclass
class GateVerdict:
    """Structured outcome of validating one micro-batch through ``DeltaGate``."""

    batch_id: str
    schema_hash: str
    accepted: list[TriagedRecord] = field(default_factory=list)
    deferred: list[TriagedRecord] = field(default_factory=list)
    quarantined: list[TriagedRecord] = field(default_factory=list)
    schema_candidates: list[TriagedRecord] = field(default_factory=list)
    rejected: list[TriagedRecord] = field(default_factory=list)
    replayed_verdicts: list[TriagedRecord] = field(default_factory=list)
    accepted_count: int | None = None
    deferred_count: int | None = None
    deferred_from_input_count: int | None = None
    deferred_from_input_ids: set[str] = field(default_factory=set)
    replayed_count: int | None = None
    rejected_count: int | None = None
    quarantined_count: int | None = None
    schema_candidates_count: int | None = None
    stats: dict[str, Any] = field(default_factory=dict)

    @property
    def total_accepted(self) -> int:
        return self.accepted_count if self.accepted_count is not None else len(self.accepted)

    @property
    def total_deferred(self) -> int:
        return self.deferred_count if self.deferred_count is not None else len(self.deferred)

    @property
    def total_deferred_from_input(self) -> int:
        if self.deferred_from_input_count is not None:
            return self.deferred_from_input_count
        if self.deferred_from_input_ids:
            return len(self.deferred_from_input_ids)
        return len(self.deferred)

    @property
    def total_replayed(self) -> int:
        return self.replayed_count if self.replayed_count is not None else len(self.replayed_verdicts)

    @property
    def total_rejected(self) -> int:
        return self.rejected_count if self.rejected_count is not None else len(self.rejected)

    @property
    def total_quarantined(self) -> int:
        return self.quarantined_count if self.quarantined_count is not None else len(self.quarantined)

    @property
    def total_schema_candidates(self) -> int:
        return (
            self.schema_candidates_count
            if self.schema_candidates_count is not None
            else len(self.schema_candidates)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "schema_hash": self.schema_hash,
            "counts": {
                "accepted": self.total_accepted,
                "deferred": self.total_deferred,
                "deferred_from_input": self.total_deferred_from_input,
                "quarantined": self.total_quarantined,
                "schema_change_candidates": self.total_schema_candidates,
                "rejected": self.total_rejected,
                "replayed": self.total_replayed,
            },
            "stats": dict(self.stats),
            "accepted": [r.to_dict() for r in self.accepted],
            "deferred": [r.to_dict() for r in self.deferred],
            "quarantined": [r.to_dict() for r in self.quarantined],
            "schema_candidates": [r.to_dict() for r in self.schema_candidates],
            "rejected": [r.to_dict() for r in self.rejected],
            "replayed_verdicts": [r.to_dict() for r in self.replayed_verdicts],
        }
