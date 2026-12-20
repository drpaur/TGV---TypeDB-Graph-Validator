"""TGV Core Engine: Real-Time 3-Tier Continuous-Import Validator & 5-Way Issue Triage."""

from __future__ import annotations

import json
import re
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import clingo
from clingexplaid.preprocessors import AssumptionPreprocessor, FilterSignature
from clingexplaid.unsat import SubsetComputer

from typedb_graph_validator.bundle import PolicyBundle
from typedb_graph_validator.dag_index import IncrementalDAGIndex, StringInterner
from typedb_graph_validator.fetcher import InMemoryNeighborhoodFetcher, NeighborhoodFetcher
from typedb_graph_validator.models import (
    DeltaBatch,
    DeltaRecord,
    GateVerdict,
    SchemaGapProposal,
    TriageDisposition,
    TriagedRecord,
)
from typedb_graph_validator.reporting import GraphValidationReport, build_resolution_playbook
from typedb_graph_validator.store import InMemoryTriageStore, TriageStore


def _asp_quote(s: str) -> str:
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _parse_range(range_str: str | None) -> tuple[str | None, str | None]:
    if range_str is None:
        return (None, None)
    s = str(range_str).strip()
    if not s:
        return (None, None)
    if ".." in s:
        lo_s, hi_s = s.split("..", 1)
        return (lo_s.strip() or None, hi_s.strip() or None)
    return (s, s)


def _parse_temporal(raw: Any) -> datetime | None:
    if isinstance(raw, datetime):
        return raw
    if isinstance(raw, date):
        return datetime(raw.year, raw.month, raw.day)
    s = str(raw).strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def _check_value_type(val: Any, value_type: str | None) -> tuple[bool, str]:
    if value_type is None:
        return True, ""
    vt = value_type.lower()
    if vt == "string":
        if isinstance(val, bool) or not isinstance(val, str):
            return False, f"expected string, got {type(val).__name__}"
        return True, ""
    if vt in ("integer", "long"):
        if isinstance(val, bool) or not isinstance(val, int):
            return False, f"expected integer, got {type(val).__name__}"
        return True, ""
    if vt == "double":
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            return False, f"expected double, got {type(val).__name__}"
        return True, ""
    if vt == "boolean":
        if not isinstance(val, bool):
            return False, f"expected boolean, got {type(val).__name__}"
        return True, ""
    if vt in ("datetime", "datetime-tz", "date"):
        if _parse_temporal(val) is None:
            return False, f"expected ISO {vt}, got {val!r}"
        return True, ""
    return True, ""


def _to_comparable(val: Any, value_type: str | None) -> Any:
    vt = (value_type or "").lower()
    if vt in ("integer", "long"):
        return int(val)
    if vt == "double":
        return float(val)
    if vt in ("datetime", "datetime-tz", "date"):
        return _parse_temporal(val)
    return val


def _check_range(val: Any, range_str: str, value_type: str | None) -> bool:
    lo_s, hi_s = _parse_range(range_str)
    cur = _to_comparable(val, value_type)
    if cur is None:
        return False
    if lo_s is not None:
        lo_v = _to_comparable(lo_s, value_type)
        if lo_v is not None and cur < lo_v:
            return False
    if hi_s is not None:
        hi_v = _to_comparable(hi_s, value_type)
        if hi_v is not None and cur > hi_v:
            return False
    return True


def _compile_fullmatch_regex(pattern: str) -> re.Pattern[str]:
    # TypeDB 3 passes raw @regex text verbatim and anchors it full-string.
    try:
        return re.compile(rf"\A(?:{pattern})\Z")
    except re.error:
        return re.compile(pattern)


class DeltaGate:
    """Real-time, high-throughput TypeDB 3.x continuous-import validator & 5-way triage engine."""

    def __init__(
        self,
        bundle: PolicyBundle,
        *,
        store: TriageStore | None = None,
        fetcher: NeighborhoodFetcher | None = None,
        max_replay_depth: int = 8,
    ) -> None:
        self.bundle = bundle
        self.store: TriageStore = store if store is not None else InMemoryTriageStore()
        self.fetcher: NeighborhoodFetcher = fetcher if fetcher is not None else InMemoryNeighborhoodFetcher()
        self.max_replay_depth = max(1, int(max_replay_depth))
        self.dag_index = IncrementalDAGIndex()
        for _rel, _src, _dst in self.store.load_dag_edges():
            self.dag_index.add_edge(_rel, _src, _dst)

        # Pre-index @unique (non-@key) attributes and finite plays @card(..hi) bounds
        self._unique_attrs_by_type: dict[str, list[str]] = {}
        for tname, owns_map in bundle.effective_owns.items():
            uniq_attrs = sorted(
                a for a, meta in owns_map.items() if bool(meta.get("unique")) and not bool(meta.get("key"))
            )
            if uniq_attrs:
                self._unique_attrs_by_type[tname] = uniq_attrs
        self._plays_max_by_type: dict[str, dict[str, int]] = bundle.effective_plays_max_cards

        # Pre-compiled Tier 0 caches
        self._regex_cache: dict[tuple[str, str], re.Pattern[str]] = {}
        self._enum_cache: dict[tuple[str, str], frozenset[str]] = {}
        self._attr_regex_cache: dict[str, re.Pattern[str]] = {}
        self._attr_enum_cache: dict[str, frozenset[str]] = {}
        for tname, info in bundle.types.items():
            if info.get("kind") == "attribute":
                if info.get("regex"):
                    self._attr_regex_cache[tname] = _compile_fullmatch_regex(str(info["regex"]))
                if info.get("values"):
                    self._attr_enum_cache[tname] = frozenset(str(v) for v in info["values"])
        for owner, owns_map in bundle.effective_owns.items():
            for attr, meta in owns_map.items():
                if meta.get("regex"):
                    self._regex_cache[(owner, attr)] = _compile_fullmatch_regex(str(meta["regex"]))
                if meta.get("values"):
                    self._enum_cache[(owner, attr)] = frozenset(str(v) for v in meta["values"])

        # Pre-index RBox rules by concrete subtype for O(1) Tier 0 lookup
        self._cond_owns_by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._irreflexive_by_rel: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._acyclic_by_rel: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._numeric_by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)

        self._concrete_subtypes: dict[str, list[str]] = {}
        for root_t in bundle.types:
            self._concrete_subtypes[root_t] = [
                tname
                for tname, info in bundle.types.items()
                if not info.get("abstract", False) and root_t in (info.get("ancestors") or [])
            ]

        rbox = bundle.rbox_rules
        for rule in rbox.get("conditional_owns") or []:
            for ct in self._concrete_subtypes.get(str(rule["owner"]), []):
                self._cond_owns_by_type[ct].append(rule)
        for rule in rbox.get("irreflexive_relations") or []:
            for ct in self._concrete_subtypes.get(str(rule["relation"]), []):
                self._irreflexive_by_rel[ct].append(rule)
        for rule in rbox.get("acyclic_relations") or []:
            for ct in self._concrete_subtypes.get(str(rule["relation"]), []):
                self._acyclic_by_rel[ct].append(rule)
        for rule in rbox.get("numeric_comparisons") or []:
            for ct in self._concrete_subtypes.get(str(rule["owner"]), []):
                self._numeric_by_type[ct].append(rule)

        proj = bundle.attribute_projection
        self._proj_categorical = frozenset(proj.get("categorical") or ())
        self._proj_presence = frozenset(proj.get("presence_only") or ())

        # Lazy warmed Multi-Shot Clingo state
        self._ctl: clingo.Control | None = None
        self._batch_counter = 0
        self._rule_meta: dict[str, dict[str, Any]] = {}
        self._type_interner = StringInterner()
        self._role_interner = StringInterner()
        self._attr_interner = StringInterner()
        self._val_interner = StringInterner()

    def _compile_cross_edge_rules(self, *, batch_param: str) -> str:
        b = batch_param
        lines: list[str] = []
        rbox = self.bundle.rbox_rules

        for idx, rule in enumerate(rbox.get("asymmetric_relations") or [], start=1):
            rid = str(rule.get("id") or f"asym_{idx}")
            self._rule_meta[rid] = {
                "disposition": str(rule.get("disposition") or "REJECT").upper(),
                "message": str(rule.get("message") or f"Asymmetry violation on {rule['relation']}"),
                "kind": "asymmetry",
                "rule": rule,
            }
            rel_i = self._type_interner.intern(str(rule["relation"]))
            r1_i = self._role_interner.intern(str(rule["roles"][0]))
            r2_i = self._role_interner.intern(str(rule["roles"][1]))
            emit = "gate_quarantine" if self._rule_meta[rid]["disposition"] == "QUARANTINE" else "gate_reject"
            guard = f"active({b}), " if b == "b" else ""
            lines.append(
                f"{emit}({b}, {_asp_quote(rid)}, R1, R2) :- {guard}"
                f"b_inst({b}, R1, T1, 1), type_anc(T1, {rel_i}), "
                f"b_inst({b}, R2, T2, _), type_anc(T2, {rel_i}), R1 != R2, "
                f"b_plays({b}, R1, {r1_i}, A), b_plays({b}, R1, {r2_i}, B), A != B, "
                f"b_plays({b}, R2, {r1_i}, B), b_plays({b}, R2, {r2_i}, A)."
            )

        for idx, rule in enumerate(rbox.get("mutually_exclusive_relations") or [], start=1):
            rid = str(rule.get("id") or f"mutex_{idx}")
            self._rule_meta[rid] = {
                "disposition": str(rule.get("disposition") or "QUARANTINE").upper(),
                "message": str(rule.get("message") or f"Mutual exclusion between {rule['rel_a']} and {rule['rel_b']}"),
                "kind": "mutex",
                "rule": rule,
            }
            pairs = rule.get("match_roles") or []
            if len(pairs) < 2:
                continue
            ra_i = self._type_interner.intern(str(rule["rel_a"]))
            rb_i = self._type_interner.intern(str(rule["rel_b"]))
            (ra1, rb1), (ra2, rb2) = pairs[0], pairs[1]
            ra1_i = self._role_interner.intern(str(ra1))
            rb1_i = self._role_interner.intern(str(rb1))
            ra2_i = self._role_interner.intern(str(ra2))
            rb2_i = self._role_interner.intern(str(rb2))
            ctx_attrs = [str(a) for a in (rule.get("context_attrs") or [])]
            ctx_clauses = ""
            for ci, ca in enumerate(ctx_attrs):
                ca_i = self._attr_interner.intern(ca)
                ctx_clauses += f", b_attr({b}, RA, {ca_i}, CV{ci}), b_attr({b}, RB, {ca_i}, CV{ci})"
            emit = "gate_quarantine" if self._rule_meta[rid]["disposition"] == "QUARANTINE" else "gate_reject"
            guard = f"active({b}), " if b == "b" else ""
            lines.append(
                f"{emit}({b}, {_asp_quote(rid)}, RA, RB) :- {guard}"
                f"b_inst({b}, RA, TA, 1), type_anc(TA, {ra_i}), "
                f"b_inst({b}, RB, TB, _), type_anc(TB, {rb_i}), RA != RB, "
                f"b_plays({b}, RA, {ra1_i}, P1), b_plays({b}, RB, {rb1_i}, P1), "
                f"b_plays({b}, RA, {ra2_i}, P2), b_plays({b}, RB, {rb2_i}, P2)"
                f"{ctx_clauses}."
            )
            lines.append(
                f"{emit}({b}, {_asp_quote(rid)}, RB, RA) :- {guard}"
                f"b_inst({b}, RB, TB, 1), type_anc(TB, {rb_i}), "
                f"b_inst({b}, RA, TA, _), type_anc(TA, {ra_i}), RA != RB, "
                f"b_plays({b}, RA, {ra1_i}, P1), b_plays({b}, RB, {rb1_i}, P1), "
                f"b_plays({b}, RA, {ra2_i}, P2), b_plays({b}, RB, {rb2_i}, P2)"
                f"{ctx_clauses}."
            )

        custom_asp = (rbox.get("asp_rules") or "").strip()
        if custom_asp:
            lines.append(custom_asp)

        return "\n".join(lines)

    def _ensure_clingo(self) -> clingo.Control:
        if self._ctl is not None:
            return self._ctl
        ctl = clingo.Control(logger=lambda _code, _msg: None)
        base_lines: list[str] = []
        for tname, info in sorted(self.bundle.types.items()):
            ti = self._type_interner.intern(tname)
            for anc in info.get("ancestors") or [tname]:
                ai = self._type_interner.intern(anc)
                base_lines.append(f"type_anc({ti}, {ai}).")
        for rel, role_map in sorted(self.bundle.role_ancestors.items()):
            rel_i = self._type_interner.intern(rel)
            for role, ancs in sorted(role_map.items()):
                r_i = self._role_interner.intern(role)
                for arole in ancs:
                    ar_i = self._role_interner.intern(arole)
                    base_lines.append(f"role_anc({rel_i}, {r_i}, {ar_i}).")

        ctl.add("base", [], "\n".join(base_lines))
        delta_rules = self._compile_cross_edge_rules(batch_param="b")
        program_delta = (
            "#external active(b).\n"
            + delta_rules
            + "\n#show gate_reject/4.\n#show gate_quarantine/4.\n"
        )
        ctl.add("delta", ["b"], program_delta)
        ctl.ground([("base", [])])
        self._ctl = ctl
        return ctl

    def _encode_records_asp(
        self,
        batch_num: int,
        new_records: list[DeltaRecord],
        db_records: list[DeltaRecord],
    ) -> tuple[str, dict[int, DeltaRecord]]:
        rec_interner = StringInterner()
        id_to_rec: dict[int, DeltaRecord] = {}
        facts: list[str] = []

        def _emit(rec: DeltaRecord, src_flag: int) -> None:
            rid_i = rec_interner.intern(rec.record_id)
            id_to_rec[rid_i] = rec
            t_i = self._type_interner.intern(rec.type_name)
            facts.append(f"b_inst({batch_num}, {rid_i}, {t_i}, {src_flag}).")
            if rec.kind == "relation":
                role_anc_map = self.bundle.role_ancestors.get(rec.type_name, {})
                for role, pkeys in rec.roles.items():
                    anc_roles = role_anc_map.get(role) or [role]
                    for pk in pkeys:
                        pk_i = rec_interner.intern(f"key:{pk}")
                        for arole in anc_roles:
                            r_i = self._role_interner.intern(arole)
                            facts.append(f"b_plays({batch_num}, {rid_i}, {r_i}, {pk_i}).")
            for attr, vals in rec.attributes.items():
                if not vals:
                    continue
                if attr in self._proj_categorical:
                    a_i = self._attr_interner.intern(attr)
                    for v in vals:
                        v_i = self._val_interner.intern(str(v))
                        facts.append(f"b_attr({batch_num}, {rid_i}, {a_i}, {v_i}).")
                elif attr in self._proj_presence:
                    a_i = self._attr_interner.intern(attr)
                    facts.append(f"b_has_attr({batch_num}, {rid_i}, {a_i}).")
                    facts.append(f"b_attr_count({batch_num}, {rid_i}, {a_i}, {len(vals)}).")

        for rec in db_records:
            _emit(rec, 0)
        for rec in new_records:
            _emit(rec, 1)
        return "\n".join(facts), id_to_rec

    def _extract_mus_for_conflict(
        self,
        rule_id: str,
        rec: DeltaRecord,
        conflict_rec: DeltaRecord | None,
        batch_num: int,
    ) -> list[str]:
        meta = self._rule_meta.get(rule_id)
        if not meta:
            return []
        subset_recs = [rec] + ([conflict_rec] if conflict_rec and conflict_rec.record_id != rec.record_id else [])
        facts: list[str] = []
        base_lines: list[str] = []
        seen_t: set[str] = set()
        for r in subset_recs:
            for anc in self.bundle.types.get(r.type_name, {}).get("ancestors") or [r.type_name]:
                ti = self._type_interner.intern(r.type_name)
                ai = self._type_interner.intern(anc)
                k = f"{ti},{ai}"
                if k not in seen_t:
                    seen_t.add(k)
                    base_lines.append(f"type_anc({ti}, {ai}).")

        rec_int = StringInterner()
        for r in subset_recs:
            src_flag = 1 if r.record_id == rec.record_id else 0
            ri = rec_int.intern(r.record_id)
            ti = self._type_interner.intern(r.type_name)
            facts.append(f"b_inst({batch_num}, {ri}, {ti}, {src_flag}).")
            for role, pkeys in r.roles.items():
                for pk in pkeys:
                    pi = rec_int.intern(f"key:{pk}")
                    for arole in (self.bundle.role_ancestors.get(r.type_name, {}).get(role) or [role]):
                        facts.append(f"b_plays({batch_num}, {ri}, {self._role_interner.intern(arole)}, {pi}).")
            for attr, vals in r.attributes.items():
                if attr in self._proj_categorical:
                    ai = self._attr_interner.intern(attr)
                    for v in vals:
                        facts.append(f"b_attr({batch_num}, {ri}, {ai}, {self._val_interner.intern(str(v))}).")

        emit_pred = "gate_quarantine" if meta["disposition"] == "QUARANTINE" else "gate_reject"
        rules_src = self._compile_cross_edge_rules(batch_param=str(batch_num))
        prog = "\n".join(base_lines + facts) + "\n" + rules_src + f"\n:- {emit_pred}({batch_num}, {_asp_quote(rule_id)}, _, _).\n"
        try:
            ap = AssumptionPreprocessor(
                filters={
                    FilterSignature("b_inst", 4),
                    FilterSignature("b_plays", 4),
                }
            )
            ap.process(prog)
            ap.control.ground([("base", [])])
            res = ap.control.solve(assumptions=list(ap.assumptions))
            if not res.unsatisfiable:
                return []
            sc = SubsetComputer(ap.control, ap.assumptions)
            raw_mus = sc.mus(timeout=5.0)
            decoded: list[str] = []
            for sym, sign in raw_mus:
                if not sign:
                    continue
                if sym.name == "b_inst" and len(sym.arguments) == 4:
                    ri_val = sym.arguments[1].number
                    ti_val = sym.arguments[2].number
                    src_val = sym.arguments[3].number
                    decoded.append(
                        f"inst({rec_int.decode(ri_val)}, {self._type_interner.decode(ti_val)}, {'new' if src_val == 1 else 'db'})"
                    )
                elif sym.name == "b_plays" and len(sym.arguments) == 4:
                    ri_val = sym.arguments[1].number
                    ro_val = sym.arguments[2].number
                    pk_val = sym.arguments[3].number
                    decoded.append(
                        f"plays({rec_int.decode(ri_val)}, {self._role_interner.decode(ro_val)}, {rec_int.decode(pk_val)})"
                    )
                else:
                    decoded.append(str(sym))
            return sorted(decoded)
        except Exception:  # noqa: BLE001 -- preserve triage outcome on MUS timeout
            return []

    def _build_schema_gap_proposal(
        self,
        gap_kind: str,
        rec: DeltaRecord,
        *,
        attr: str | None = None,
        role: str | None = None,
        value: Any = None,
        card_lo: int = 0,
    ) -> SchemaGapProposal:
        t_info = self.bundle.types.get(rec.type_name, {})
        kind = t_info.get("kind", rec.kind)

        if gap_kind == "missing_enum_value" and attr is not None:
            sval = str(value)
            attr_info = self.bundle.types.get(attr, {})
            attr_vals = list(attr_info.get("values") or [])
            if attr_vals:
                vtype = attr_info.get("value_type") or "string"
                merged = sorted(set(attr_vals) | {sval})
                vals_tql = ", ".join(f'"{v}"' for v in merged)
                return SchemaGapProposal(
                    signature=f"missing_enum_value:{attr}:{sval}",
                    gap_kind=gap_kind,
                    target=attr,
                    occurrences=1,
                    sample_record_ids=[rec.record_id],
                    sample_values=[sval],
                    proposed_tql=f"redefine\n  attribute {attr} value {vtype} @values({vals_tql});",
                    is_relaxing_or_additive=True,
                )
            owns_vals = list((self.bundle.effective_owns.get(rec.type_name, {}).get(attr) or {}).get("values") or [])
            merged = sorted(set(owns_vals) | {sval})
            vals_tql = ", ".join(f'"{v}"' for v in merged)
            return SchemaGapProposal(
                signature=f"missing_enum_value:{rec.type_name}:{attr}:{sval}",
                gap_kind=gap_kind,
                target=f"{rec.type_name} owns {attr}",
                occurrences=1,
                sample_record_ids=[rec.record_id],
                sample_values=[sval],
                proposed_tql=f"redefine\n  {kind} {rec.type_name} owns {attr} @values({vals_tql});",
                is_relaxing_or_additive=True,
            )

        if gap_kind == "missing_owns" and attr is not None:
            return SchemaGapProposal(
                signature=f"missing_owns:{rec.type_name}:{attr}",
                gap_kind=gap_kind,
                target=f"{rec.type_name} owns {attr}",
                occurrences=1,
                sample_record_ids=[rec.record_id],
                sample_values=[str(value)] if value is not None else [],
                proposed_tql=f"define\n  {kind} {rec.type_name} owns {attr} @card(0..1);",
                is_relaxing_or_additive=True,
            )

        if gap_kind == "missing_plays" and role is not None:
            p_type = str(value or "entity")
            p_kind = (self.bundle.types.get(p_type) or {}).get("kind", "entity")
            return SchemaGapProposal(
                signature=f"missing_plays:{p_type}:{rec.type_name}:{role}",
                gap_kind=gap_kind,
                target=f"{p_type} plays {rec.type_name}:{role}",
                occurrences=1,
                sample_record_ids=[rec.record_id],
                sample_values=[p_type],
                proposed_tql=f"define\n  {p_kind} {p_type} plays {rec.type_name}:{role};",
                is_relaxing_or_additive=True,
            )

        if gap_kind == "card_upper_exceeded" and attr is not None:
            return SchemaGapProposal(
                signature=f"card_upper_exceeded:{rec.type_name}:{attr}",
                gap_kind=gap_kind,
                target=f"{rec.type_name} owns {attr}",
                occurrences=1,
                sample_record_ids=[rec.record_id],
                sample_values=[str(value)] if value is not None else [],
                proposed_tql=f"redefine\n  {kind} {rec.type_name} owns {attr} @card({card_lo}..);",
                is_relaxing_or_additive=True,
            )

        if gap_kind == "card_upper_exceeded" and role is not None:
            return SchemaGapProposal(
                signature=f"role_card_upper_exceeded:{rec.type_name}:{role}",
                gap_kind=gap_kind,
                target=f"{rec.type_name} relates {role}",
                occurrences=1,
                sample_record_ids=[rec.record_id],
                sample_values=[str(value)] if value is not None else [],
                proposed_tql=f"redefine\n  relation {rec.type_name} relates {role} @card({card_lo}..);",
                is_relaxing_or_additive=True,
            )

        return SchemaGapProposal(
            signature=f"{gap_kind}:{rec.type_name}:{attr or role or value or ''}",
            gap_kind=gap_kind,
            target=rec.type_name,
            occurrences=1,
            sample_record_ids=[rec.record_id],
            sample_values=[str(value)] if value is not None else [],
            proposed_tql=f"# Review schema gap '{gap_kind}' for {rec.type_name} ({attr or role or value}).",
            is_relaxing_or_additive=True,
        )

    def _validate_single_tier0(
        self,
        rec: DeltaRecord,
        known_keys: dict[str, str],
    ) -> tuple[TriagedRecord | None, SchemaGapProposal | None]:
        policy = self.bundle.schema_gap_policy
        tinfo = self.bundle.types.get(rec.type_name)
        replayed_cnt = int(rec.metadata.get("_replayed_count", 0))
        if tinfo is None:
            if policy.get("classify_unknown_type_as_gap"):
                prop = self._build_schema_gap_proposal("unknown_type", rec, value=rec.type_name)
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                        reason_code="unknown_type",
                        detail=f"Type '{rec.type_name}' is not declared in schema.",
                        schema_gap_signature=prop.signature,
                        replayed_count=replayed_cnt,
                    ),
                    prop,
                )
            return (
                TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.REJECT,
                    reason_code="unknown_type",
                    detail=f"Type '{rec.type_name}' is not declared in schema.",
                    replayed_count=replayed_cnt,
                ),
                None,
            )

        if tinfo["kind"] != rec.kind:
            return (
                TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.REJECT,
                    reason_code="kind_mismatch",
                    detail=f"Type '{rec.type_name}' is '{tinfo['kind']}', not '{rec.kind}'.",
                    replayed_count=replayed_cnt,
                ),
                None,
            )

        if tinfo.get("abstract", False):
            return (
                TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.REJECT,
                    reason_code="abstract_type_instantiation",
                    detail=f"Cannot instantiate @abstract type '{rec.type_name}'.",
                    replayed_count=replayed_cnt,
                ),
                None,
            )

        owns_map = self.bundle.effective_owns.get(rec.type_name, {})

        for attr, vals in rec.attributes.items():
            if attr not in self.bundle.types or self.bundle.types[attr].get("kind") != "attribute":
                if policy.get("classify_unknown_attr_as_gap"):
                    prop = self._build_schema_gap_proposal("unknown_attribute", rec, attr=attr, value=vals[0] if vals else None)
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                            reason_code="unknown_attribute",
                            detail=f"Attribute '{attr}' is not declared in schema.",
                            schema_gap_signature=prop.signature,
                            replayed_count=replayed_cnt,
                        ),
                        prop,
                    )
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="unknown_attribute",
                        detail=f"Attribute '{attr}' is not declared in schema.",
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

            meta = owns_map.get(attr)
            if meta is None:
                if policy.get("classify_missing_owns_as_gap"):
                    prop = self._build_schema_gap_proposal("missing_owns", rec, attr=attr, value=vals[0] if vals else None)
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                            reason_code="missing_owns",
                            detail=f"Type '{rec.type_name}' does not own '{attr}'.",
                            schema_gap_signature=prop.signature,
                            replayed_count=replayed_cnt,
                        ),
                        prop,
                    )
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="undeclared_owns",
                        detail=f"Type '{rec.type_name}' does not own '{attr}'.",
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

            max_card = meta.get("max_card")
            if max_card is not None and len(vals) > int(max_card):
                if policy.get("classify_card_upper_as_gap"):
                    prop = self._build_schema_gap_proposal(
                        "card_upper_exceeded",
                        rec,
                        attr=attr,
                        value=len(vals),
                        card_lo=int(meta.get("min_card", 0)),
                    )
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                            reason_code="card_upper_exceeded",
                            detail=f"Attribute '{attr}' on '{rec.type_name}' has {len(vals)} value(s), exceeding max @card={max_card}.",
                            schema_gap_signature=prop.signature,
                            replayed_count=replayed_cnt,
                        ),
                        prop,
                    )
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="card_upper_exceeded",
                        detail=f"Attribute '{attr}' on '{rec.type_name}' has {len(vals)} value(s), exceeding max @card={max_card}.",
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

            vtype = meta.get("value_type")
            rx = self._regex_cache.get((rec.type_name, attr)) or self._attr_regex_cache.get(attr)
            enum_set = self._enum_cache.get((rec.type_name, attr)) or self._attr_enum_cache.get(attr)
            range_s = meta.get("range")
            for v in vals:
                ok_vt, vt_msg = _check_value_type(v, vtype)
                if not ok_vt:
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="value_type_mismatch",
                            detail=f"Attribute '{attr}' value {v!r}: {vt_msg}.",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )
                if enum_set is not None and str(v) not in enum_set:
                    if policy.get("classify_unknown_enum_as_gap"):
                        prop = self._build_schema_gap_proposal("missing_enum_value", rec, attr=attr, value=v)
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                                reason_code="missing_enum_value",
                                detail=f"Value {v!r} for '{attr}' is outside @values({', '.join(sorted(enum_set))}).",
                                schema_gap_signature=prop.signature,
                                replayed_count=replayed_cnt,
                            ),
                            prop,
                        )
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="enum_violation",
                            detail=f"Value {v!r} for '{attr}' is outside allowed @values.",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )
                if rx is not None and not rx.match(str(v)):
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="regex_violation",
                            detail=f"Value {v!r} for '{attr}' failed @regex.",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )
                if range_s is not None and not _check_range(v, str(range_s), vtype):
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="range_violation",
                            detail=f"Value {v!r} for '{attr}' violated @range({range_s}).",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

        for attr, meta in owns_map.items():
            lo = int(meta.get("min_card", 0))
            if meta.get("key"):
                lo = max(lo, 1)
            cnt = len(rec.attributes.get(attr) or [])
            if cnt < lo:
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="missing_mandatory_attribute",
                        detail=f"'{rec.type_name}' requires at least {lo} value(s) for '{attr}' (found {cnt}).",
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

        for rule in self._cond_owns_by_type.get(rec.type_name, []):
            when_attr = str(rule.get("when_attr") or "")
            vals = [str(x) for x in (rec.attributes.get(when_attr) or [])]
            if not vals:
                continue
            target_vals = (
                {str(x) for x in rule["when_in"]}
                if "when_in" in rule
                else ({str(rule["when_equals"])} if "when_equals" in rule else set())
            )
            if any(v in target_vals for v in vals):
                missing_req = [
                    str(ra) for ra in (rule.get("require_attrs") or []) if not (rec.attributes.get(str(ra)) or [])
                ]
                if missing_req:
                    disp = (
                        TriageDisposition.QUARANTINE
                        if str(rule.get("disposition") or "REJECT").upper() == "QUARANTINE"
                        else TriageDisposition.REJECT
                    )
                    rid = str(rule.get("id") or "conditional_owns")
                    msg = str(rule.get("message") or f"Rule '{rid}' requires {', '.join(missing_req)} when {when_attr} matches.")
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=disp,
                            reason_code="conditional_owns_violation",
                            detail=f"{msg} (missing: {', '.join(missing_req)})",
                            rule_id=rid,
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

        for rule in self._numeric_by_type.get(rec.type_name, []):
            a_lo = str(rule["attr_lo"])
            a_hi = str(rule["attr_hi"])
            vals_lo = rec.attributes.get(a_lo) or []
            vals_hi = rec.attributes.get(a_hi) or []
            if not vals_lo or not vals_hi:
                continue
            vt_lo = (owns_map.get(a_lo) or {}).get("value_type")
            vt_hi = (owns_map.get(a_hi) or {}).get("value_type")
            v_lo = _to_comparable(vals_lo[0], vt_lo)
            v_hi = _to_comparable(vals_hi[0], vt_hi)
            op = str(rule.get("op") or "<=")
            ok = (v_lo <= v_hi) if op == "<=" else (v_lo < v_hi)
            if not ok:
                rid = str(rule.get("id") or "numeric_comparison")
                msg = str(rule.get("message") or f"Expected {a_lo} {op} {a_hi}, got {vals_lo[0]} vs {vals_hi[0]}.")
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="numeric_comparison_violation",
                        detail=msg,
                        rule_id=rid,
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

        if rec.kind == "relation":
            role_map = self.bundle.effective_roles.get(rec.type_name, {})
            for role, pkeys in rec.roles.items():
                if role not in role_map:
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="unknown_role",
                            detail=f"Relation '{rec.type_name}' does not have role '{role}'.",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )
                rmeta = role_map[role]
                max_rc = rmeta.get("max_card")
                if max_rc is not None and len(pkeys) > int(max_rc):
                    if policy.get("classify_card_upper_as_gap"):
                        prop = self._build_schema_gap_proposal(
                            "card_upper_exceeded",
                            rec,
                            role=role,
                            value=len(pkeys),
                            card_lo=int(rmeta.get("min_card", 0)),
                        )
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                                reason_code="role_card_upper_exceeded",
                                detail=f"Role '{role}' on '{rec.type_name}' has {len(pkeys)} player(s), exceeding max @card={max_rc}.",
                                schema_gap_signature=prop.signature,
                                replayed_count=replayed_cnt,
                            ),
                            prop,
                        )
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="role_card_upper_exceeded",
                            detail=f"Role '{role}' on '{rec.type_name}' has {len(pkeys)} player(s), exceeding max @card={max_rc}.",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

            for role, rmeta in role_map.items():
                lo_rc = int(rmeta.get("min_card", 0))
                cnt_rc = len(rec.roles.get(role) or [])
                if cnt_rc < lo_rc:
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="missing_mandatory_role",
                            detail=f"Relation '{rec.type_name}' requires at least {lo_rc} player(s) for role '{role}' (found {cnt_rc}).",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

            for rule in self._irreflexive_by_rel.get(rec.type_name, []):
                r1, r2 = str(rule["roles"][0]), str(rule["roles"][1])
                s1 = set(rec.roles.get(r1) or [])
                s2 = set(rec.roles.get(r2) or [])
                overlap = sorted(s1 & s2)
                if overlap:
                    rid = str(rule.get("id") or "irreflexive")
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="irreflexivity_violation",
                            detail=f"Irreflexivity rule '{rid}' violated on {rec.type_name} ({r1}={r2}={overlap[0]}).",
                            rule_id=rid,
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

            missing_deps: list[str] = []
            for role, pkeys in rec.roles.items():
                allowed = set(role_map[role].get("allowed_players") or [])
                for pk in pkeys:
                    ptype = rec.player_types.get(pk) or known_keys.get(pk)
                    if ptype is None:
                        missing_deps.append(pk)
                        continue
                    if ptype not in allowed:
                        if policy.get("classify_missing_plays_as_gap"):
                            prop = self._build_schema_gap_proposal("missing_plays", rec, role=role, value=ptype)
                            return (
                                TriagedRecord(
                                    record=rec,
                                    disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                                    reason_code="missing_plays",
                                    detail=f"Type '{ptype}' cannot play '{rec.type_name}:{role}'.",
                                    schema_gap_signature=prop.signature,
                                    replayed_count=replayed_cnt,
                                ),
                                prop,
                            )
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.REJECT,
                                reason_code="disallowed_role_player",
                                detail=f"Type '{ptype}' cannot play '{rec.type_name}:{role}'.",
                                replayed_count=replayed_cnt,
                            ),
                            None,
                        )

            if missing_deps:
                uniq_missing = sorted(set(missing_deps))
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.DEFER,
                        reason_code="missing_dependency",
                        detail=f"Waiting for missing player key(s): {', '.join(uniq_missing)}.",
                        missing_deps=uniq_missing,
                        replayed_count=replayed_cnt,
                    ),
                    None,
                )

        return None, None

    def _record_key(self, rec: DeltaRecord) -> str | None:
        if rec.key_value:
            return rec.key_value
        for kattr in self.bundle.key_attrs.get(rec.type_name, []):
            vals = rec.attributes.get(kattr)
            if vals:
                return str(vals[0])
        return None

    def _validate_batch_internal(self, batch: DeltaBatch, *, replay_depth: int) -> GateVerdict:
        t0 = time.perf_counter()
        verdict = GateVerdict(batch_id=batch.batch_id, schema_hash=self.bundle.schema_hash)

        for rec in batch.records:
            if rec.key_value is None:
                kv = self._record_key(rec)
                if kv is not None:
                    rec.key_value = kv

        ref_keys: set[str] = set()
        for rec in batch.records:
            if rec.kind == "relation":
                for pkeys in rec.roles.values():
                    ref_keys.update(pkeys)

        known_keys: dict[str, str] = {}
        if ref_keys:
            known_keys.update(self.store.has_known_keys(ref_keys))
            unresolved = ref_keys - set(known_keys)
            if unresolved:
                known_keys.update(self.fetcher.check_existing_keys(unresolved))

        survivors: list[DeltaRecord] = []
        entities = [r for r in batch.records if r.kind == "entity"]
        relations = [r for r in batch.records if r.kind == "relation"]

        def _handle_triage(tr: TriagedRecord, prop: SchemaGapProposal | None) -> None:
            if tr.disposition == TriageDisposition.REJECT:
                self.store.record_rejected(tr)
                verdict.rejected.append(tr)
            elif tr.disposition == TriageDisposition.QUARANTINE:
                self.store.record_quarantined(tr)
                verdict.quarantined.append(tr)
            elif tr.disposition == TriageDisposition.DEFER:
                self.store.park_deferred(tr)
                verdict.deferred.append(tr)
            elif tr.disposition == TriageDisposition.SCHEMA_CHANGE_CANDIDATE and prop is not None:
                self.store.record_schema_gap(tr, prop)
                verdict.schema_candidates.append(tr)

        for rec in entities:
            tr, prop = self._validate_single_tier0(rec, known_keys)
            if tr is not None:
                _handle_triage(tr, prop)
            else:
                survivors.append(rec)
                if rec.key_value:
                    known_keys[rec.key_value] = rec.type_name

        deferred_pending: list[DeltaRecord] = []
        for rec in relations:
            tr, prop = self._validate_single_tier0(rec, known_keys)
            if tr is not None:
                if tr.disposition == TriageDisposition.DEFER:
                    deferred_pending.append(rec)
                else:
                    _handle_triage(tr, prop)
            else:
                survivors.append(rec)
                if rec.key_value:
                    known_keys[rec.key_value] = rec.type_name

        for rec in deferred_pending:
            tr, prop = self._validate_single_tier0(rec, known_keys)
            if tr is not None:
                _handle_triage(tr, prop)
            else:
                survivors.append(rec)
                if rec.key_value:
                    known_keys[rec.key_value] = rec.type_name

        # P1 Pre-check A: @unique attribute collisions (persistent store + intra-batch)
        if survivors and self._unique_attrs_by_type:
            uniq_checks: list[tuple[str, str, str, str]] = []
            for rec in survivors:
                u_attrs = self._unique_attrs_by_type.get(rec.type_name)
                if not u_attrs:
                    continue
                ok = rec.key_value or rec.record_id
                for ua in u_attrs:
                    for val in rec.attributes.get(ua) or []:
                        uniq_checks.append((rec.type_name, ua, str(val), ok))
            if uniq_checks:
                store_conflicts = self.store.check_unique_conflicts(uniq_checks)
                seen_in_batch: dict[tuple[str, str, str], str] = {}
                next_survivors_u: list[DeltaRecord] = []
                for rec in survivors:
                    u_attrs = self._unique_attrs_by_type.get(rec.type_name)
                    if not u_attrs:
                        next_survivors_u.append(rec)
                        continue
                    ok = rec.key_value or rec.record_id
                    collision: tuple[str, str, str] | None = None
                    for ua in u_attrs:
                        for val in rec.attributes.get(ua) or []:
                            triple = (rec.type_name, ua, str(val))
                            if triple in store_conflicts:
                                collision = (ua, str(val), store_conflicts[triple])
                                break
                            prev_ok = seen_in_batch.get(triple)
                            if prev_ok is not None and prev_ok != ok:
                                collision = (ua, str(val), prev_ok)
                                break
                        if collision is not None:
                            break
                    if collision is not None:
                        ua, sval, existing_ok = collision
                        tr = TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="unique_value_collision",
                            detail=f"@unique attribute '{ua}' value {sval!r} on '{rec.type_name}' already owned by '{existing_ok}'.",
                            conflicting_ids=[existing_ok],
                            replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                        )
                        _handle_triage(tr, None)
                    else:
                        for ua in u_attrs:
                            for val in rec.attributes.get(ua) or []:
                                seen_in_batch[(rec.type_name, ua, str(val))] = ok
                        next_survivors_u.append(rec)
                survivors = next_survivors_u

        # P1 Pre-check B: finite plays @card(..hi) upper bounds (persistent store + intra-batch)
        if survivors and self._plays_max_by_type:
            plays_pairs_to_fetch: list[tuple[str, str]] = []
            for rec in survivors:
                if rec.kind != "relation":
                    continue
                for role, pkeys in rec.roles.items():
                    rr = f"{rec.type_name}:{role}"
                    for pk in pkeys:
                        ptype = rec.player_types.get(pk) or known_keys.get(pk)
                        if ptype and rr in self._plays_max_by_type.get(ptype, {}):
                            plays_pairs_to_fetch.append((pk, rr))
            if plays_pairs_to_fetch:
                persisted_counts = self.store.get_plays_counts(plays_pairs_to_fetch)
                batch_counts: dict[tuple[str, str], int] = defaultdict(int)
                gap_card_flag = bool(self.bundle.schema_gap_policy.get("classify_card_upper_as_gap", True))
                next_survivors_p: list[DeltaRecord] = []
                for rec in survivors:
                    if rec.kind != "relation":
                        next_survivors_p.append(rec)
                        continue
                    hit_info: tuple[str, str, str, int, int] | None = None
                    rec_increments: list[tuple[str, str]] = []
                    for role, pkeys in rec.roles.items():
                        rr = f"{rec.type_name}:{role}"
                        for pk in pkeys:
                            ptype = rec.player_types.get(pk) or known_keys.get(pk)
                            if not ptype:
                                continue
                            max_hi = self._plays_max_by_type.get(ptype, {}).get(rr)
                            if max_hi is None:
                                continue
                            cur_total = persisted_counts.get((pk, rr), 0) + batch_counts[(pk, rr)]
                            if cur_total + 1 > max_hi:
                                hit_info = (pk, ptype, role, cur_total + 1, max_hi)
                                break
                            rec_increments.append((pk, rr))
                        if hit_info is not None:
                            break
                    if hit_info is not None:
                        pk, ptype, role, found_cnt, max_hi = hit_info
                        p_kind = (self.bundle.types.get(ptype) or {}).get("kind", "entity")
                        msg = (
                            f"Player '{pk}' ({ptype}) would play '{rec.type_name}:{role}' "
                            f"{found_cnt} time(s), exceeding plays @card(..{max_hi})."
                        )
                        if gap_card_flag:
                            prop = SchemaGapProposal(
                                signature=f"plays_card_upper_exceeded:{ptype}:{rec.type_name}:{role}",
                                gap_kind="plays_card_upper_exceeded",
                                target=f"{ptype} plays {rec.type_name}:{role}",
                                occurrences=1,
                                sample_record_ids=[rec.record_id],
                                sample_values=[f"{pk} ({found_cnt}>{max_hi})"],
                                proposed_tql=f"redefine\n  {p_kind} {ptype} plays {rec.type_name}:{role} @card(0..);",
                                is_relaxing_or_additive=True,
                            )
                            tr = TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                                reason_code="plays_card_upper_exceeded",
                                detail=msg,
                                schema_gap_signature=prop.signature,
                                replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                            )
                            _handle_triage(tr, prop)
                        else:
                            tr = TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.REJECT,
                                reason_code="plays_card_upper_exceeded",
                                detail=msg,
                                replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                            )
                            _handle_triage(tr, None)
                    else:
                        for pair_key in rec_increments:
                            batch_counts[pair_key] += 1
                        next_survivors_p.append(rec)
                survivors = next_survivors_p

        dag_edges_by_rel: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
        for rec in survivors:
            if rec.kind != "relation":
                continue
            for rule in self._acyclic_by_rel.get(rec.type_name, []):
                rel_key = str(rule["relation"])
                from_r = str(rule["from_role"])
                to_r = str(rule["to_role"])
                for u in rec.roles.get(from_r) or []:
                    for v in rec.roles.get(to_r) or []:
                        dag_edges_by_rel[rel_key].append((rec.record_id, u, v))

        cyclic_ids: dict[str, tuple[str, list[str]]] = {}
        for rel_key, edges in dag_edges_by_rel.items():
            bad_map = self.dag_index.check_batch(rel_key, edges)
            for rid, path in bad_map.items():
                cyclic_ids[rid] = (rel_key, path)

        if cyclic_ids:
            next_survivors: list[DeltaRecord] = []
            for rec in survivors:
                if rec.record_id in cyclic_ids:
                    rel_key, path = cyclic_ids[rec.record_id]
                    tr = TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="dag_cycle_violation",
                        detail=f"Adding '{rec.record_id}' introduces cycle on '{rel_key}': {' -> '.join(path)}.",
                        rule_id=f"acyclic_{rel_key}",
                        replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                    )
                    _handle_triage(tr, None)
                else:
                    next_survivors.append(rec)
            survivors = next_survivors

        tier2_rejected: dict[str, TriagedRecord] = {}
        tier2_quarantined: dict[str, TriagedRecord] = {}
        db_neighbors: list[DeltaRecord] = []
        asp_elapsed_ms = 0.0

        if survivors and self.bundle.has_cross_edge_asp_rules:
            rel_survivors = [r for r in survivors if r.kind == "relation"]
            db_neighbors = self.fetcher.fetch_rule_neighbors(self.bundle, rel_survivors) if rel_survivors else []
            asp_t0 = time.perf_counter()
            ctl = self._ensure_clingo()
            self._batch_counter += 1
            bnum = self._batch_counter
            facts_str, id_to_rec = self._encode_records_asp(bnum, survivors, db_neighbors)
            prog_name = f"delta_facts_{bnum}"
            ctl.add(prog_name, [], facts_str)
            ctl.ground([(prog_name, []), ("delta", [clingo.Number(bnum)])])
            active_sym = clingo.Function("active", [clingo.Number(bnum)])
            ctl.assign_external(active_sym, True)

            raw_hits: list[tuple[str, str, int, int]] = []
            with ctl.solve(yield_=True) as handle:
                for model in handle:
                    for sym in model.symbols(shown=True):
                        if sym.name not in ("gate_reject", "gate_quarantine") or len(sym.arguments) != 4:
                            continue
                        if sym.arguments[0].number != bnum:
                            continue
                        raw_hits.append((sym.name, sym.arguments[1].string, sym.arguments[2].number, sym.arguments[3].number))
                    break
            ctl.release_external(active_sym)
            asp_elapsed_ms = (time.perf_counter() - asp_t0) * 1000.0

            for kind_name, rule_id, rec_i, conf_i in raw_hits:
                rec_obj = id_to_rec.get(rec_i)
                if rec_obj is None:
                    continue
                conf_obj = id_to_rec.get(conf_i)
                conf_ids = [conf_obj.record_id] if conf_obj else []
                rmeta = self._rule_meta.get(rule_id, {})
                msg = str(rmeta.get("message") or f"RBox rule '{rule_id}' violated.")
                mus_atoms = self._extract_mus_for_conflict(rule_id, rec_obj, conf_obj, bnum)
                if kind_name == "gate_reject":
                    tier2_rejected[rec_obj.record_id] = TriagedRecord(
                        record=rec_obj,
                        disposition=TriageDisposition.REJECT,
                        reason_code=f"rbox_{rule_id}",
                        detail=f"{msg} (conflicts with: {', '.join(conf_ids)})" if conf_ids else msg,
                        rule_id=rule_id,
                        mus=mus_atoms,
                        conflicting_ids=conf_ids,
                        replayed_count=int(rec_obj.metadata.get("_replayed_count", 0)),
                    )
                elif rec_obj.record_id not in tier2_rejected:
                    tier2_quarantined[rec_obj.record_id] = TriagedRecord(
                        record=rec_obj,
                        disposition=TriageDisposition.QUARANTINE,
                        reason_code=f"rbox_{rule_id}",
                        detail=f"{msg} (conflicts with: {', '.join(conf_ids)})" if conf_ids else msg,
                        rule_id=rule_id,
                        mus=mus_atoms,
                        conflicting_ids=conf_ids,
                        replayed_count=int(rec_obj.metadata.get("_replayed_count", 0)),
                    )

        newly_accepted_keys: list[tuple[str, str]] = []
        accepted_recs: list[DeltaRecord] = []
        for rec in survivors:
            if rec.record_id in tier2_rejected:
                _handle_triage(tier2_rejected[rec.record_id], None)
            elif rec.record_id in tier2_quarantined:
                _handle_triage(tier2_quarantined[rec.record_id], None)
            else:
                tr_ok = TriagedRecord(
                    record=rec,
                    disposition=TriageDisposition.ACCEPT,
                    reason_code="ok",
                    detail="Passed Tier 0, DAG, and Tier 2 RBox checks.",
                    replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                )
                verdict.accepted.append(tr_ok)
                accepted_recs.append(rec)
                if rec.key_value:
                    newly_accepted_keys.append((rec.key_value, rec.type_name))

        if newly_accepted_keys:
            self.store.record_known_keys(newly_accepted_keys)
        new_dag_edges: list[tuple[str, str, str]] = []
        new_unique_entries: list[tuple[str, str, str, str]] = []
        plays_inc_counter: dict[tuple[str, str], int] = defaultdict(int)
        for rec in accepted_recs:
            u_attrs = self._unique_attrs_by_type.get(rec.type_name)
            if u_attrs:
                ok = rec.key_value or rec.record_id
                for ua in u_attrs:
                    for val in rec.attributes.get(ua) or []:
                        new_unique_entries.append((rec.type_name, ua, str(val), ok))
            if rec.kind == "relation":
                for rule in self._acyclic_by_rel.get(rec.type_name, []):
                    rel_key = str(rule["relation"])
                    for u in rec.roles.get(str(rule["from_role"])) or []:
                        for v in rec.roles.get(str(rule["to_role"])) or []:
                            self.dag_index.add_edge(rel_key, u, v)
                            new_dag_edges.append((rel_key, u, v))
                if self._plays_max_by_type:
                    for role, pkeys in rec.roles.items():
                        rr = f"{rec.type_name}:{role}"
                        for pk in pkeys:
                            ptype = rec.player_types.get(pk) or known_keys.get(pk)
                            if ptype and rr in self._plays_max_by_type.get(ptype, {}):
                                plays_inc_counter[(pk, rr)] += 1
        if new_dag_edges:
            self.store.record_dag_edges(new_dag_edges)
        if new_unique_entries:
            self.store.record_unique_values(new_unique_entries)
        if plays_inc_counter:
            self.store.increment_plays_counts((pk, rr, cnt) for (pk, rr), cnt in plays_inc_counter.items())
        if accepted_recs:
            self.fetcher.record_committed(accepted_recs)

        if newly_accepted_keys and replay_depth < self.max_replay_depth:
            ready_recs = self.store.pop_ready_for_keys([k for k, _ in newly_accepted_keys])
            if ready_recs:
                sub_verdict = self._validate_batch_internal(
                    DeltaBatch(batch_id=f"{batch.batch_id}:replay{replay_depth + 1}", records=ready_recs),
                    replay_depth=replay_depth + 1,
                )
                for bucket in (
                    sub_verdict.accepted,
                    sub_verdict.deferred,
                    sub_verdict.quarantined,
                    sub_verdict.schema_candidates,
                    sub_verdict.rejected,
                ):
                    verdict.replayed_verdicts.extend(bucket)
                verdict.accepted.extend(sub_verdict.accepted)
                verdict.deferred.extend(sub_verdict.deferred)
                verdict.quarantined.extend(sub_verdict.quarantined)
                verdict.schema_candidates.extend(sub_verdict.schema_candidates)
                verdict.rejected.extend(sub_verdict.rejected)

        total_ms = (time.perf_counter() - t0) * 1000.0
        verdict.stats = {
            "input_records": len(batch.records),
            "db_neighbors_fetched": len(db_neighbors),
            "elapsed_ms": round(total_ms, 2),
            "asp_elapsed_ms": round(asp_elapsed_ms, 2),
            "edges_per_sec": round((len(batch.records) / max(total_ms / 1000.0, 1e-6)), 1),
        }
        return verdict

    def validate_batch(self, batch: DeltaBatch) -> GateVerdict:
        return self._validate_batch_internal(batch, replay_depth=0)

    def flush_deferred(self, reason: str = "unresolved_dependency_at_flush") -> list[TriagedRecord]:
        return self.store.flush_expired_deferred(reason=reason)

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        return self.store.list_schema_gap_proposals(min_occurrences=min_occurrences)

    def top_blocking_dependencies(self, limit: int = 20) -> list[tuple[str, int]]:
        return self.store.top_blocking_dependencies(limit=limit)

    def export_triage(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]:
        return self.store.export_jsonl(out_dir, min_gap_occurrences=min_gap_occurrences)


def iter_jsonl_batches(jsonl_path: str | Path, batch_size: int = 2000) -> list[DeltaBatch]:
    p = Path(jsonl_path)
    if not p.exists():
        raise ValueError(f"Ingestion JSONL file does not exist: {p}")
    bsz = max(1, int(batch_size))
    batches: list[DeltaBatch] = []
    cur: list[DeltaRecord] = []
    batch_idx = 0
    with p.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            st = raw_line.strip()
            if not st or st.startswith("#"):
                continue
            try:
                data = json.loads(st)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON at {p}:{line_no}: {exc}") from exc
            cur.append(DeltaRecord.from_dict(data))
            if len(cur) >= bsz:
                batch_idx += 1
                batches.append(DeltaBatch(batch_id=f"batch_{batch_idx}", records=cur, source=str(p)))
                cur = []
    if cur:
        batch_idx += 1
        batches.append(DeltaBatch(batch_id=f"batch_{batch_idx}", records=cur, source=str(p)))
    return batches


def run_graph_validation(
    bundle: PolicyBundle,
    jsonl_path: str | Path,
    *,
    batch_size: int = 2000,
    store: TriageStore | None = None,
    fetcher: NeighborhoodFetcher | None = None,
    flush_deferred: bool = False,
    export_dir: str | Path | None = None,
    min_gap_occurrences: int = 1,
    missing_live_types: list[str] | None = None,
    commit_live_callback: Any | None = None,
    schema_hint: str = "<schema_dir>",
) -> GraphValidationReport:
    """Stream an ingestion JSONL file through TGV and return an actionable ``GraphValidationReport``."""
    gate = DeltaGate(bundle, store=store, fetcher=fetcher)
    batches = iter_jsonl_batches(jsonl_path, batch_size=batch_size)

    agg = GateVerdict(batch_id="all", schema_hash=bundle.schema_hash)
    t_start = time.perf_counter()
    total_input = 0
    total_neighbors = 0
    total_committed = 0
    commit_errors: list[tuple[str, str]] = []

    for batch in batches:
        total_input += len(batch.records)
        v = gate.validate_batch(batch)
        total_neighbors += int(v.stats.get("db_neighbors_fetched", 0))
        agg.accepted.extend(v.accepted)
        agg.quarantined.extend(v.quarantined)
        agg.schema_candidates.extend(v.schema_candidates)
        agg.rejected.extend(v.rejected)
        agg.replayed_verdicts.extend(v.replayed_verdicts)
        if commit_live_callback is not None and v.accepted:
            c_ok, c_errs = commit_live_callback(v.accepted)
            total_committed += c_ok
            commit_errors.extend(c_errs)

    if flush_deferred:
        agg.rejected.extend(gate.flush_deferred())
    else:
        still_deferred = gate.store.counts().get("deferred", 0)
        for idx_d in range(still_deferred):
            agg.deferred.append(
                TriagedRecord(
                    record=DeltaRecord(record_id=f"deferred_{idx_d + 1}", kind="entity", type_name="deferred"),
                    disposition=TriageDisposition.DEFER,
                    reason_code="missing_dependency",
                    detail="Parked awaiting missing dependencies.",
                )
            )

    elapsed_ms = (time.perf_counter() - t_start) * 1000.0
    proposals = gate.list_schema_gap_proposals(min_occurrences=min_gap_occurrences)
    top_deps = gate.top_blocking_dependencies(limit=20)
    exported: dict[str, str] = {}
    if export_dir is not None:
        exported = {k: str(v) for k, v in gate.export_triage(export_dir, min_gap_occurrences=min_gap_occurrences).items()}

    agg.stats = {
        "batches_processed": len(batches),
        "input_records": total_input,
        "db_neighbors_fetched": total_neighbors,
        "elapsed_ms": round(elapsed_ms, 2),
        "edges_per_sec": round((total_input / max(elapsed_ms / 1000.0, 1e-6)), 1),
        "store_counts": gate.store.counts(),
    }
    if commit_live_callback is not None:
        agg.stats["live_committed"] = total_committed
        agg.stats["live_commit_errors"] = len(commit_errors)

    exp_hint = str(export_dir) if export_dir is not None else "<export_dir>"
    playbook = build_resolution_playbook(
        agg,
        proposals,
        top_deps,
        schema_hint=schema_hint,
        export_dir=exp_hint,
    )
    return GraphValidationReport(
        schema_hash=bundle.schema_hash,
        source=str(jsonl_path),
        verdict=agg,
        proposals=proposals,
        top_blocking_deps=top_deps,
        resolution_items=playbook,
        missing_live_types=list(missing_live_types or []),
        exported_files=exported,
        schema_hint=schema_hint,
        export_dir_hint=exp_hint,
    )
