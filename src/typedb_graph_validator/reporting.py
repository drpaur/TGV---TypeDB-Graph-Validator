"""Actionable Markdown & JSON Issue Resolution Reporting for TGV (typedb-graph-validator)."""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from typedb_graph_validator.models import (
    GateVerdict,
    ResolutionItem,
    SchemaGapProposal,
    TriagedRecord,
)

_REJECT_ACTION_MAP: dict[str, str] = {
    "unknown_type": "Map incoming type label to an existing TypeDB type in your ETL adapter, or enable `classify_unknown_type_as_gap` if a new type is intended.",
    "kind_mismatch": "Fix ETL record classification (`kind`: `'entity'` vs `'relation'`) to match the TypeDB schema declaration.",
    "abstract_type_instantiation": "Map this record to a concrete subtype of the `@abstract` type before ingestion.",
    "unknown_attribute": "Remove or rename the undeclared attribute in your ETL mapping, or enable `classify_unknown_attr_as_gap`.",
    "undeclared_owns": "Remove this attribute from the ETL record or declare `owns` in the schema (re-validate with TSV).",
    "value_type_mismatch": "Cast or coerce the attribute value in your ETL pipeline to match the TypeDB value type (`string`, `integer`, `double`, `boolean`, `datetime`).",
    "regex_violation": "Normalize or clean malformed strings in your ETL pipeline so they satisfy the TypeDB `@regex` constraint verbatim.",
    "enum_violation": "Normalize incoming literals to one of the declared `@values(...)` entries.",
    "range_violation": "Fix out-of-bounds numeric/temporal values at the source or filter corrupted records.",
    "missing_mandatory_attribute": "Enrich the record with the missing `@key` or `@card(1..)` attribute before re-ingesting.",
    "conditional_owns_violation": "Supply the required provenance/context attributes triggered by this RBox rule (or downgrade the record's status).",
    "numeric_comparison_violation": "Verify and swap/correct inverted lower/upper bounds in the source payload.",
    "unknown_role": "Update the relation role label in your ETL mapping to match the declared/inherited effective role names.",
    "missing_mandatory_role": "Populate all mandatory `@card(1..)` role players before sending the relation to TGV.",
    "irreflexivity_violation": "Drop or fix the self-loop record where the same instance plays both ends of an irreflexive relation.",
    "disallowed_role_player": "Use a player subtype allowed to play this role, or add a `plays` declaration in the schema.",
    "dag_cycle_violation": "Break the cycle in the source data (inspect the reported node path) before re-ingesting the edge.",
    "unique_value_collision": "Deduplicate or merge the conflicting entity/relation records sharing the `@unique` attribute value.",
    "plays_card_upper_exceeded": "Remove duplicate role participation for this player, or widen the `plays ... @card(..)` upper bound in the schema (re-validate with TSV).",
    "plays_card_lower_not_met": "Ingest the required relation(s) so this player satisfies its mandatory `plays ... @card(lo..)` lower bound before committing.",
    "unresolved_dependency_at_flush": "Ingest the missing referenced entity/relation keys first and re-run TGV, or remove dangling references from the source feed.",
    "tbox_existential_inversion": "Do not materialize `owl:inverseOf` on TBox existential restrictions (`A subClassOf some R B`). Emit a UI-navigation edge or assert the inverse axiom explicitly in the source ontology.",
    "owl_punning_violation": "Keep punned OWL 2 IRIs (`owl:Class` + `owl:NamedIndividual`) segregated from instance-only symmetric/inverse relations and tag their `ontological_kind` accurately.",
    "missing_quantifier": "Tag every `tbox_class` relation with an explicit `quantifier` (`some`, `only`, or `exact`) instead of flattening restrictions into untyped edges.",
    "universal_restriction_violation": "A universal (`allValuesFrom` / `only`) restriction forbids any filler outside the allowed target class hierarchy. Remove the violating edge or fix the restriction quantifier in the source ontology.",
    "transitive_non_existential_pollution": "Exclude `only` (`allValuesFrom`), `ui_nav`, and `owl_inverse_materialized` edges from transitive/DAG relations so transitivity never leaks across reversed or universal paths.",
    "property_chain_disjoint_violation": "Break the invalid `owl:propertyChainAxiom` path or correct the inverted/misdirected link whose composition connects disjoint classes.",
    "negative_axiom_polarity_trap": "Store negative axioms (e.g. `never_in_taxon`) under dedicated negative relation types with `polarity='negative'`, never under positive relation types.",
    "disjoint_class_violation": "Resolve the conflicting class assertions so the same instance/concept is not assigned to mutually disjoint OWL classes.",
    "never_in_taxon_violation": "Remove the conflicting `in_taxon` assertion (or the erroneous `is_a` / `part_of` link propagating the taxon exclusion).",
    "flattened_equivalence_loss": "Preserve `owl:equivalentClass` conjunctions as an n-ary `logical_definition` (`definition_kind='necessary_and_sufficient'`) instead of flattening them into `necessary_only` `subClassOf` edges.",
    "unsupported_owl_axiom_form": "Under `strict_unknown_owl_forms=True`, this OWL axiom form is outside the configured guards. Extend your importer/guards or explicitly allowlist the form in `allowed_owl_forms`.",
    "owl_strict_unknown_form": "Under `strict_unknown_owl_forms=True`, this OWL axiom form is outside the configured guards. Extend your importer/guards or explicitly allowlist the form in `allowed_owl_forms`.",
    "forbidden_value_violation": "Replace or filter the prohibited attribute value configured by the `forbidden_values` RBox rule before re-ingesting.",
    "key_payload_conflict": "An earlier record already owns this `@key` value with different attributes or role players. Exact duplicates are idempotent (`ACCEPT`); conflicting payloads must be deduplicated or assigned a distinct `@key`.",
}


class StreamingIssueStats:
    """Bounded-memory aggregator for REJECT and QUARANTINE report playbooks."""

    def __init__(self) -> None:
        self.rej_counts: dict[str, int] = defaultdict(int)
        self.rej_samples: dict[str, list[str]] = defaultdict(list)
        self.rej_first_detail: dict[str, str] = {}
        self.rej_first_mus: dict[str, list[str]] = {}
        self.q_counts: dict[str, int] = defaultdict(int)
        self.q_samples: dict[str, list[str]] = defaultdict(list)
        self.q_first_detail: dict[str, str] = {}
        self.q_first_mus: dict[str, list[str]] = {}
        self.q_first_conflicts: dict[str, list[str]] = {}

    def add_rejected_summary(
        self,
        reason_code: str,
        record_id: str,
        detail: str,
        mus: list[str] | None = None,
    ) -> None:
        self.rej_counts[reason_code] += 1
        samples = self.rej_samples[reason_code]
        if len(samples) < 5:
            samples.append(record_id)
        if reason_code not in self.rej_first_detail:
            self.rej_first_detail[reason_code] = detail
            self.rej_first_mus[reason_code] = list(mus or [])

    def add_quarantined_summary(
        self,
        rule_or_code: str,
        record_id: str,
        detail: str,
        conflicting_ids: list[str] | None = None,
        mus: list[str] | None = None,
    ) -> None:
        self.q_counts[rule_or_code] += 1
        samples = self.q_samples[rule_or_code]
        if len(samples) < 5:
            samples.append(record_id)
        if rule_or_code not in self.q_first_detail:
            self.q_first_detail[rule_or_code] = detail
            self.q_first_conflicts[rule_or_code] = list(conflicting_ids or [])
            self.q_first_mus[rule_or_code] = list(mus or [])

    def add_rejected(self, tr: TriagedRecord) -> None:
        self.add_rejected_summary(tr.reason_code, tr.record.record_id, tr.detail, tr.mus)

    def add_quarantined(self, tr: TriagedRecord) -> None:
        self.add_quarantined_summary(
            tr.rule_id or tr.reason_code,
            tr.record.record_id,
            tr.detail,
            tr.conflicting_ids,
            tr.mus,
        )


def build_resolution_playbook(
    verdict: GateVerdict,
    proposals: list[SchemaGapProposal],
    top_blocking_deps: list[tuple[str, int]],
    *,
    schema_hint: str = "<schema_dir>",
    export_dir: str = "<export_dir>",
    issue_stats: StreamingIssueStats | None = None,
) -> list[ResolutionItem]:
    """Build grouped, actionable remediation items covering all 4 non-ACCEPT triage buckets."""
    items: list[ResolutionItem] = []

    # 1. REJECT groups
    if issue_stats is not None:
        for code, cnt in sorted(issue_stats.rej_counts.items(), key=lambda kv: (-kv[1], kv[0])):
            action = _REJECT_ACTION_MAP.get(code)
            if action is None and code.startswith("rbox_"):
                action = "Inspect the conflicting record pair and decoded MUS trace; fix the invalid edge in the source feed or revise the RBox rule if too strict."
            elif action is None:
                action = "Review the rejected payload in `rejected.jsonl` and correct the offending field or relation before re-ingesting."
            evidence = [issue_stats.rej_first_detail.get(code, "")]
            mus0 = issue_stats.rej_first_mus.get(code) or []
            if mus0:
                evidence.append("MUS: " + "; ".join(mus0[:8]))
            items.append(
                ResolutionItem(
                    category="REJECT",
                    code=code,
                    affected_count=cnt,
                    summary=f"{cnt} record(s) rejected due to `{code}`.",
                    recommended_action=action,
                    sample_record_ids=list(issue_stats.rej_samples.get(code, [])),
                    evidence=evidence,
                )
            )
    else:
        rej_by_code: dict[str, list[TriagedRecord]] = defaultdict(list)
        for tr in verdict.rejected:
            rej_by_code[tr.reason_code].append(tr)
        for code, recs in sorted(rej_by_code.items(), key=lambda kv: (-len(kv[1]), kv[0])):
            action = _REJECT_ACTION_MAP.get(code)
            if action is None and code.startswith("rbox_"):
                action = "Inspect the conflicting record pair and decoded MUS trace; fix the invalid edge in the source feed or revise the RBox rule if too strict."
            elif action is None:
                action = "Review the rejected payload in `rejected.jsonl` and correct the offending field or relation before re-ingesting."
            evidence = [recs[0].detail]
            if recs[0].mus:
                evidence.append("MUS: " + "; ".join(recs[0].mus[:8]))
            items.append(
                ResolutionItem(
                    category="REJECT",
                    code=code,
                    affected_count=len(recs),
                    summary=f"{len(recs)} record(s) rejected due to `{code}`.",
                    recommended_action=action,
                    sample_record_ids=[r.record.record_id for r in recs[:5]],
                    evidence=evidence,
                )
            )

    # 2. DEFER (out-of-order / missing dependencies)
    if verdict.total_deferred or top_blocking_deps:
        dep_cnt = verdict.total_deferred
        evidence = [f"`{dep}` blocks {cnt} record(s)" for dep, cnt in top_blocking_deps[:10]]
        items.append(
            ResolutionItem(
                category="DEFER",
                code="missing_dependency",
                affected_count=dep_cnt,
                summary=f"{dep_cnt} record(s) parked awaiting missing dependency keys.",
                recommended_action=(
                    "Ingest the highest-impact blocking keys listed above to auto-replay waiting records from the SQLite triage store; "
                    "if those keys will never arrive, re-run with `--flush-deferred` to convert remaining entries into `REJECT`."
                ),
                sample_record_ids=[r.record.record_id for r in verdict.deferred[:5] if not r.record.record_id.startswith("deferred_")],
                evidence=evidence,
            )
        )

    # 3. QUARANTINE (epistemic / empirical conflicts)
    if issue_stats is not None:
        for rid, cnt in sorted(issue_stats.q_counts.items(), key=lambda kv: (-kv[1], kv[0])):
            evidence = [issue_stats.q_first_detail.get(rid, "")]
            conf0 = issue_stats.q_first_conflicts.get(rid) or []
            if conf0:
                evidence.append("Conflicts with: " + ", ".join(conf0[:5]))
            mus0 = issue_stats.q_first_mus.get(rid) or []
            if mus0:
                evidence.append("MUS: " + "; ".join(mus0[:8]))
            items.append(
                ResolutionItem(
                    category="QUARANTINE",
                    code=rid,
                    affected_count=cnt,
                    summary=f"{cnt} record(s) quarantined by rule `{rid}` (structurally valid, conflicting assertion).",
                    recommended_action=(
                        "Do NOT drop blindly: adjudicate in curation by qualifying context attributes, "
                        "linking explicit contradiction/refutation relations, or updating the superseded assertion."
                    ),
                    sample_record_ids=list(issue_stats.q_samples.get(rid, [])),
                    evidence=evidence,
                )
            )
    else:
        q_by_rule: dict[str, list[TriagedRecord]] = defaultdict(list)
        for tr in verdict.quarantined:
            q_by_rule[tr.rule_id or tr.reason_code].append(tr)
        for rid, recs in sorted(q_by_rule.items(), key=lambda kv: (-len(kv[1]), kv[0])):
            evidence = [recs[0].detail]
            if recs[0].conflicting_ids:
                evidence.append("Conflicts with: " + ", ".join(recs[0].conflicting_ids[:5]))
            if recs[0].mus:
                evidence.append("MUS: " + "; ".join(recs[0].mus[:8]))
            items.append(
                ResolutionItem(
                    category="QUARANTINE",
                    code=rid,
                    affected_count=len(recs),
                    summary=f"{len(recs)} record(s) quarantined by rule `{rid}` (structurally valid, conflicting assertion).",
                    recommended_action=(
                        "Do NOT drop blindly: adjudicate in curation by qualifying context attributes, "
                        "linking explicit contradiction/refutation relations, or updating the superseded assertion."
                    ),
                    sample_record_ids=[r.record.record_id for r in recs[:5]],
                    evidence=evidence,
                )
            )

    # 4. SCHEMA_CHANGE_CANDIDATE proposals
    for prop in proposals:
        backcheck_cmd = (
            f"typeql-validator {schema_hint} {export_dir}/proposed_schema_patch.tql "
            f"--diff-base-path {schema_hint} --require-additive --require-new-min-zero"
        )
        items.append(
            ResolutionItem(
                category="SCHEMA_CHANGE_CANDIDATE",
                code=prop.gap_kind,
                affected_count=prop.occurrences,
                summary=f"Systematic gap `{prop.gap_kind}` on `{prop.target}` ({prop.occurrences} occurrence(s)).",
                recommended_action=f"Review the proposed TypeQL 3 change and validate it with TSV before applying:\n  `{backcheck_cmd}`",
                sample_record_ids=list(prop.sample_record_ids),
                evidence=[f"Sample values: {', '.join(prop.sample_values[:5])}"] if prop.sample_values else [],
                proposed_tql=prop.proposed_tql,
            )
        )

    return items


@dataclass
class GraphValidationReport:
    """Complete TGV continuous-import validation and issue-resolution report."""

    schema_hash: str
    source: str
    verdict: GateVerdict
    proposals: list[SchemaGapProposal] = field(default_factory=list)
    top_blocking_deps: list[tuple[str, int]] = field(default_factory=list)
    resolution_items: list[ResolutionItem] = field(default_factory=list)
    missing_live_types: list[str] = field(default_factory=list)
    exported_files: dict[str, str] = field(default_factory=dict)
    schema_hint: str = "<schema_dir>"
    export_dir_hint: str = "<export_dir>"
    generated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    )

    @property
    def overall_status(self) -> str:
        if self.missing_live_types or self.verdict.total_rejected or self.verdict.stats.get("mus_errors"):
            return "FAIL"
        if self.verdict.total_quarantined or self.verdict.total_schema_candidates or self.verdict.total_deferred:
            return "WARN"
        return "PASS"

    def exit_code(self, *, strict: bool = False) -> int:
        if self.missing_live_types or self.verdict.total_rejected or self.verdict.stats.get("mus_errors"):
            return 1
        if strict and (self.verdict.total_quarantined or self.verdict.total_schema_candidates):
            return 1
        return 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "report_format_version": "1.0",
            "tool": "typedb-graph-validator (TGV)",
            "generated_at": self.generated_at,
            "schema_hash": self.schema_hash,
            "source": self.source,
            "overall_status": self.overall_status,
            "counts": {
                "input_records": int(self.verdict.stats.get("input_records", 0)),
                "accepted": self.verdict.total_accepted,
                "deferred": self.verdict.total_deferred,
                "deferred_from_input": self.verdict.total_deferred_from_input,
                "quarantined": self.verdict.total_quarantined,
                "schema_change_candidates": self.verdict.total_schema_candidates,
                "rejected": self.verdict.total_rejected,
                "replayed": self.verdict.total_replayed,
                "schema_gap_proposals": len(self.proposals),
            },
            "stats": dict(self.verdict.stats),
            "missing_live_types": list(self.missing_live_types),
            "top_blocking_dependencies": [
                {"dep_key": k, "blocked_records": c} for k, c in self.top_blocking_deps
            ],
            "schema_gap_proposals": [p.to_dict() for p in self.proposals],
            "resolution_playbook": [r.to_dict() for r in self.resolution_items],
            "exported_files": dict(self.exported_files),
        }


def render_json(report: GraphValidationReport) -> str:
    return json.dumps(report.to_dict(), indent=2, ensure_ascii=False) + "\n"


def render_markdown(report: GraphValidationReport) -> str:
    v = report.verdict
    lines: list[str] = [
        f"# TypeDB Graph Validation & Issue Resolution Report (`{report.overall_status}`)",
        "",
        f"- **Generated:** {report.generated_at}",
        f"- **Source:** `{report.source}`",
        f"- **Policy Bundle `schema_hash`:** `{report.schema_hash}`",
        f"- **Throughput:** {v.stats.get('edges_per_sec', 0)} records/s ({v.stats.get('elapsed_ms', 0)} ms across {v.stats.get('batches_processed', 1)} batch(es))",
        "",
        "## Five-Way Triage Summary",
        "",
        "| Disposition | Count | Meaning |",
        "| :--- | ---: | :--- |",
        f"| **`ACCEPT`** | {v.total_accepted} | Valid under TBox, DAG, and RBox rules (ready to commit / committed) |",
        f"| **`DEFER`** | {v.total_deferred} | Waiting on missing referenced entity/relation keys (auto-replayed on arrival) |",
        f"| **`QUARANTINE`** | {v.total_quarantined} | Structurally valid, conflicting epistemic assertion requiring review |",
        f"| **`SCHEMA_CHANGE_CANDIDATE`** | {v.total_schema_candidates} | Systematic gap against current TBox ({len(report.proposals)} deduplicated proposal(s)) |",
        f"| **`REJECT`** | {v.total_rejected} | Genuinely invalid data, hard RBox/DAG violation, or unresolved at flush |",
        f"| *(Auto-Replayed)* | {v.total_replayed} | Deferred records automatically re-evaluated after dependencies arrived |",
        "",
    ]

    if report.missing_live_types:
        lines.extend([
            "## Live Database Schema Drift (`ERROR`)",
            "",
            "The live TypeDB database is missing types declared in the Policy Bundle:",
            "",
            "- " + ", ".join(f"`{t}`" for t in report.missing_live_types),
            "",
        ])

    # Section 1: REJECT
    rej_items = [r for r in report.resolution_items if r.category == "REJECT"]
    lines.extend(["---", "## 1 · Genuine Data Errors (`REJECT`) — How to Fix", ""])
    if rej_items:
        lines.extend([
            "| Reason Code | Count | Sample IDs | Evidence | Recommended Fix |",
            "| :--- | ---: | :--- | :--- | :--- |",
        ])
        for it in rej_items:
            s_ids = ", ".join(f"`{x}`" for x in it.sample_record_ids) or "—"
            ev = " / ".join(it.evidence).replace("|", "\\|")
            act = it.recommended_action.replace("|", "\\|").replace("\n", " ")
            lines.append(f"| `{it.code}` | {it.affected_count} | {s_ids} | {ev} | {act} |")
        lines.append("")
    else:
        lines.extend(["_No rejected records._", ""])

    # Section 2: DEFER
    lines.extend(["---", "## 2 · Waiting / Out-of-Order Imports (`DEFER`) — Top Blocking Dependencies", ""])
    if report.top_blocking_deps:
        lines.extend([
            "Ingesting the following missing keys unblocks the most waiting records via automatic replay:",
            "",
            "| Missing Dependency Key | Blocked Records |",
            "| :--- | ---: |",
        ])
        for dep, cnt in report.top_blocking_deps:
            lines.append(f"| `{dep}` | {cnt} |")
        lines.extend([
            "",
            "> **Resolution:** Ingest batches containing the keys above (auto-replay runs automatically from the SQLite triage store), "
            "or pass `--flush-deferred` at end-of-ingestion to reject dangling references.",
            "",
        ])
    elif v.total_deferred:
        lines.extend([f"_{v.total_deferred} record(s) remain deferred._", ""])
    else:
        lines.extend(["_No deferred records waiting on dependencies._", ""])

    # Section 3: QUARANTINE
    q_items = [r for r in report.resolution_items if r.category == "QUARANTINE"]
    lines.extend(["---", "## 3 · Epistemic / Empirical Conflicts (`QUARANTINE`) — Curation Queue", ""])
    if q_items:
        lines.extend([
            "| Rule ID | Count | Sample IDs | Conflict & MUS Evidence | Recommended Resolution |",
            "| :--- | ---: | :--- | :--- | :--- |",
        ])
        for it in q_items:
            s_ids = ", ".join(f"`{x}`" for x in it.sample_record_ids) or "—"
            ev = " / ".join(it.evidence).replace("|", "\\|")
            act = it.recommended_action.replace("|", "\\|").replace("\n", " ")
            lines.append(f"| `{it.code}` | {it.affected_count} | {s_ids} | {ev} | {act} |")
        lines.append("")
    else:
        lines.extend(["_No quarantined conflicts._", ""])

    # Section 4: SCHEMA_CHANGE_CANDIDATE
    lines.extend(["---", "## 4 · Schema-Change Candidates (`SCHEMA_CHANGE_CANDIDATE`) — TSV Back-Check", ""])
    if report.proposals:
        lines.extend([
            "| Gap Kind | Target | Occurrences | Sample Values | Relaxing / Additive |",
            "| :--- | :--- | ---: | :--- | :---: |",
        ])
        for p in report.proposals:
            sv = ", ".join(f"`{x}`" for x in p.sample_values[:5]) or "—"
            lines.append(
                f"| `{p.gap_kind}` | `{p.target}` | {p.occurrences} | {sv} | {'Yes' if p.is_relaxing_or_additive else 'No'} |"
            )
        lines.extend([
            "",
            "### Proposed TypeQL 3 Patch (`proposed_schema_patch.tql`)",
            "",
            "```typeql",
        ])
        for p in report.proposals:
            lines.append(f"# [{p.gap_kind}] target={p.target} occurrences={p.occurrences}")
            lines.append(p.proposed_tql.rstrip())
            lines.append("")
        lines.extend([
            "```",
            "",
            "### Validate Proposed Patch Through TSV Before Applying",
            "",
            "```bash",
            f"typeql-validator {report.schema_hint} {report.export_dir_hint}/proposed_schema_patch.tql \\",
            f"  --diff-base-path {report.schema_hint} \\",
            "  --require-additive --require-new-min-zero",
            "```",
            "",
        ])
    else:
        lines.extend(["_No schema-gap proposals generated._", ""])

    if report.exported_files:
        lines.extend(["---", "## Exported Artifacts", ""])
        for k, fp in sorted(report.exported_files.items()):
            lines.append(f"- `{k}`: `{fp}`")
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"
