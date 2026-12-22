"""TGV Core Engine: Real-Time 3-Tier Continuous-Import Validator & 5-Way Issue Triage."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterator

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
from typedb_graph_validator.reporting import GraphValidationReport, StreamingIssueStats, build_resolution_playbook
from typedb_graph_validator.store import InMemoryTriageStore, SQLiteTriageStore, TriageStore


def _asp_quote(s: str) -> str:
    return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'


_ASP_INTERNED_STR_RE = re.compile(r'\b(?:b_attr|b_has_attr|b_attr_count|b_inst|b_plays|type_anc)\s*\([^)]*"[^"]*"')

_SUPPORTED_OWL_CENSUS_FORMS: frozenset[str] = frozenset(
    {
        "equivalent_class_axioms",
        "disjoint_with_axioms",
        "all_disjoint_classes",
        "punned_uris",
        "inverse_of_axioms",
        "transitive_properties",
        "property_chain_axioms",
    }
)

_REQUIRED_OWL_CENSUS_KEYS: frozenset[str] = frozenset(
    {
        "gci_axioms",
        "nested_anonymous_fillers",
        "cardinality_restrictions",
        "has_value_restrictions",
        "has_self_restrictions",
        "complement_of_axioms",
        "union_of_axioms",
        "one_of_axioms",
        "annotated_axioms",
        "subclass_restrictions",
        "equivalent_class_axioms",
        "equivalent_named_class",
        "disjoint_with_axioms",
        "all_disjoint_classes",
        "disjoint_union_of",
        "punned_uris",
        "inverse_of_axioms",
        "transitive_properties",
        "symmetric_properties",
        "asymmetric_properties",
        "reflexive_properties",
        "irreflexive_properties",
        "functional_properties",
        "inverse_functional_properties",
        "property_chain_axioms",
        "property_disjoint_with",
        "negative_property_assertions",
        "has_key",
        "object_inverse_of",
        "unrecognized_owl_elements",
    }
)


def _canonical_payload_hash(rec: DeltaRecord) -> str:
    h = hashlib.blake2b(digest_size=16)
    h.update(rec.kind.encode("utf-8"))
    h.update(b"\x00")
    h.update(rec.type_name.encode("utf-8"))
    h.update(b"\x01")
    for k in sorted(rec.attributes):
        h.update(k.encode("utf-8"))
        h.update(b"=")
        vs = rec.attributes[k]
        if len(vs) == 1:
            h.update(repr(vs[0]).encode("utf-8"))
        else:
            for sv in sorted(repr(x) for x in vs):
                h.update(sv.encode("utf-8"))
                h.update(b"\x1f")
        h.update(b"\x1e")
    h.update(b"\x02")
    for r in sorted(rec.roles):
        h.update(r.encode("utf-8"))
        h.update(b"=")
        pks = rec.roles[r]
        if len(pks) == 1:
            h.update(str(pks[0]).encode("utf-8"))
        else:
            for spk in sorted(str(pk) for pk in pks):
                h.update(spk.encode("utf-8"))
                h.update(b"\x1f")
        h.update(b"\x1e")
    return h.hexdigest()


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
        read_only: bool = False,
    ) -> None:
        self.bundle = bundle
        self.store: TriageStore = store if store is not None else InMemoryTriageStore()
        self.fetcher: NeighborhoodFetcher = fetcher if fetcher is not None else InMemoryNeighborhoodFetcher()
        self.max_replay_depth = max(1, int(max_replay_depth))
        self.read_only = bool(read_only)
        if self.read_only and isinstance(self.store, SQLiteTriageStore) and not self.store.read_only:
            self.store = self.store.to_readonly_overlay()
        _og_pre = dict(bundle.owl_import_guards or bundle.rbox_rules.get("owl_import_guards") or {})
        self._owl_allow_reflexive_rels: frozenset[str] = frozenset(
            str(r) for r in (_og_pre.get("allow_reflexive_relations") or ())
        )
        self.dag_index = IncrementalDAGIndex()
        for _rel, _src, _dst in self.store.load_dag_edges():
            self.dag_index.add_edge(_rel, _src, _dst, allow_reflexive=(_rel in self._owl_allow_reflexive_rels))

        # Pre-index @unique (non-@key) attributes and finite plays @card(..hi) bounds
        self._unique_attrs_by_type: dict[str, list[str]] = {}
        for tname, owns_map in bundle.effective_owns.items():
            uniq_attrs = sorted(
                a for a, meta in owns_map.items() if bool(meta.get("unique")) and not bool(meta.get("key"))
            )
            if uniq_attrs:
                self._unique_attrs_by_type[tname] = uniq_attrs
        self._plays_max_by_type: dict[str, dict[str, int]] = bundle.effective_plays_max_cards
        self._plays_min_by_type: dict[str, dict[str, int]] = bundle.effective_plays_min_cards
        self._plays_tracked_by_type: dict[str, set[str]] = {}
        for pt, rrmap in self._plays_max_by_type.items():
            self._plays_tracked_by_type.setdefault(pt, set()).update(rrmap.keys())
        for pt, rrmap in self._plays_min_by_type.items():
            self._plays_tracked_by_type.setdefault(pt, set()).update(rrmap.keys())
        self._accepted_min_plays_players: dict[str, DeltaRecord] = {}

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
        # P0-5: Reject string literals inside integer-interned predicates in user asp_rules
        asp_user_text = str(rbox.get("asp_rules") or "")
        m_str = _ASP_INTERNED_STR_RE.search(asp_user_text)
        if m_str:
            raise ValueError(
                f"Invalid asp_rules: string literal used in integer-interned predicate ({m_str.group(0)!r}). "
                "Use declarative rules (conditional_owns, forbidden_values, mutually_exclusive_relations, etc.) instead."
            )

        # P0-4: forbidden_values declarative rules (fail fast on bad owner, attr, ownership, or empty values)
        self._forbidden_vals_by_type: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for idx_fv, rule in enumerate(rbox.get("forbidden_values") or []):
            if not isinstance(rule, dict):
                raise ValueError(f"forbidden_values[{idx_fv}]: rule must be a mapping.")
            fv_id = str(rule.get("id") or f"forbidden_values[{idx_fv}]")
            owner = str(rule.get("owner") or "")
            attr = str(rule.get("attr") or "")
            vals = rule.get("values")
            if not owner or owner not in bundle.types or bundle.types[owner].get("kind") not in ("entity", "relation"):
                raise ValueError(f"forbidden_values '{fv_id}': unknown owner '{owner}'.")
            if not attr or attr not in bundle.types or bundle.types[attr].get("kind") != "attribute":
                raise ValueError(f"forbidden_values '{fv_id}': unknown attribute '{attr}'.")
            if not isinstance(vals, list) or len(vals) == 0:
                raise ValueError(f"forbidden_values '{fv_id}': 'values' must be a non-empty list.")
            csubs = self._concrete_subtypes.get(owner, [])
            if not any(attr in (bundle.effective_owns.get(ct) or {}) for ct in csubs):
                raise ValueError(
                    f"forbidden_values '{fv_id}': attribute '{attr}' is not owned by '{owner}' or any concrete subtype."
                )
            for ct in csubs:
                self._forbidden_vals_by_type[ct].append(rule)

        # P1: Configure lean rule-scoped retention on InMemoryNeighborhoodFetcher (avoids unbounded RAM growth)
        if isinstance(self.fetcher, InMemoryNeighborhoodFetcher):
            needed_rule_rels: set[str] = set()
            for rule in rbox.get("asymmetric_relations") or []:
                needed_rule_rels.update(self._concrete_subtypes.get(str(rule["relation"]), []))
            for rule in rbox.get("mutually_exclusive_relations") or []:
                needed_rule_rels.update(self._concrete_subtypes.get(str(rule["rel_a"]), []))
                needed_rule_rels.update(self._concrete_subtypes.get(str(rule["rel_b"]), []))
            self.fetcher.set_rule_rel_types(needed_rule_rels)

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

        # P0-2: irreflexive takes precedence over allow_reflexive — conflict is a hard init error!
        irrefl_roots = {str(r["relation"]) for r in (rbox.get("irreflexive_relations") or []) if r.get("relation")}
        irrefl_all = set(irrefl_roots)
        for rr in irrefl_roots:
            irrefl_all.update(self._concrete_subtypes.get(rr, []))
        for rel_ar in sorted(self._owl_allow_reflexive_rels):
            if rel_ar in irrefl_all or any(st in irrefl_all for st in self._concrete_subtypes.get(rel_ar, [])):
                raise ValueError(
                    f"owl_import_guards: relation '{rel_ar}' is both irreflexive and allow_reflexive."
                )
        for rule in rbox.get("acyclic_relations") or []:
            rr = str(rule.get("relation") or "")
            if bool(rule.get("allow_reflexive", False)) and (
                rr in irrefl_all or any(st in irrefl_all for st in self._concrete_subtypes.get(rr, []))
            ):
                raise ValueError(
                    f"owl_import_guards: relation '{rr}' is both irreflexive and allow_reflexive."
                )

        self._last_mus_errors: list[str] = []

        proj = bundle.attribute_projection
        self._proj_categorical = set(proj.get("categorical") or ())
        self._proj_presence = frozenset(proj.get("presence_only") or ())

        # OWL / OBO 6 Import-Trap Guards (opt-in via PolicyBundle.owl_import_guards)
        og = dict(bundle.owl_import_guards or bundle.rbox_rules.get("owl_import_guards") or {})
        self._owl_guards: dict[str, Any] = og
        self._owl_epistemic_attr = str(og.get("epistemic_level_attr") or "epistemic_level")
        self._owl_quantifier_attr = str(og.get("quantifier_attr") or "quantifier")
        self._owl_prov_attr = str(og.get("provenance_op_attr") or "provenance_op")
        self._owl_kind_attr = str(og.get("ontological_kind_attr") or "ontological_kind")
        self._owl_polarity_attr = str(og.get("polarity_attr") or "polarity")
        self._owl_def_kind_attr = str(og.get("definition_kind_attr") or "definition_kind")
        self._owl_uri_attr: str | None = str(og["uri_attr"]) if og.get("uri_attr") else None
        self._owl_axiom_form_attr: str = str(og.get("axiom_form_attr") or "axiom_form")
        self._owl_default_epistemic: str | None = (
            str(og["default_epistemic_level"]) if og.get("default_epistemic_level") is not None else None
        )
        self._owl_default_quantifier: str | None = (
            str(og["default_quantifier"]) if og.get("default_quantifier") is not None else None
        )
        self._owl_strict_unknown_forms: bool = bool(og.get("strict_unknown_owl_forms", False))
        self._owl_allowed_forms: frozenset[str] = frozenset(str(f) for f in (og.get("allowed_owl_forms") or ()))
        self._owl_supported_record_forms: frozenset[str] = frozenset(
            {
                "sub_class_of",
                "existential_restriction",
                "universal_restriction",
                "equivalent_class",
                "disjoint_with",
                "property_chain",
                "negative_axiom",
                "instance_assertion",
            }
        ) | self._owl_allowed_forms

        self._owl_punned_uris: frozenset[str] = frozenset(str(u) for u in (og.get("punned_uris") or ()))
        self._owl_instance_only_rels: frozenset[str] = frozenset(str(r) for r in (og.get("instance_only_relations") or ()))
        self._owl_ui_only_rels: frozenset[str] = frozenset(str(r) for r in (og.get("ui_only_relations") or ()))
        self._owl_negative_rels: frozenset[str] = frozenset(str(r) for r in (og.get("negative_relations") or ()))
        self._owl_transitive_rels: frozenset[str] = frozenset(
            str(r) for r in (og.get("transitive_relations") or ())
        )
        self._owl_quantified_rels: dict[str, dict[str, str]] = {}
        for qcfg in og.get("quantified_relations") or []:
            if isinstance(qcfg, str):
                self._owl_quantified_rels[qcfg] = {"relation": qcfg, "from_role": "subject", "to_role": "object"}
            elif isinstance(qcfg, dict) and qcfg.get("relation"):
                rname = str(qcfg["relation"])
                self._owl_quantified_rels[rname] = {
                    "relation": rname,
                    "from_role": str(qcfg.get("from_role") or "subject"),
                    "to_role": str(qcfg.get("to_role") or "object"),
                }
        self._owl_is_a_rel: str | None = str(og["is_a_relation"]) if og.get("is_a_relation") else None
        self._owl_is_a_sub_role: str = str(og.get("is_a_sub_role") or "subtype")
        self._owl_is_a_sup_role: str = str(og.get("is_a_sup_role") or "supertype")
        self._owl_never_taxon_rel: str | None = str(og["never_in_taxon_relation"]) if og.get("never_in_taxon_relation") else None
        self._owl_in_taxon_rel: str | None = str(og["in_taxon_relation"]) if og.get("in_taxon_relation") else None
        self._owl_taxon_subj_role: str = str(og.get("taxon_subject_role") or "entity_term")
        self._owl_taxon_role: str = str(og.get("taxon_role") or "taxon")
        self._owl_part_of_rel: str | None = str(og["part_of_relation"]) if og.get("part_of_relation") else None
        self._owl_part_role: str = str(og.get("part_role") or "part")
        self._owl_whole_role: str = str(og.get("whole_role") or "whole")
        self._owl_equiv_defs: list[dict[str, Any]] = list(og.get("equivalent_definitions") or [])
        self._owl_equiv_defined_classes: frozenset[str] = frozenset(
            str(d["defined_class"]) for d in self._owl_equiv_defs if d.get("defined_class")
        )
        self._owl_require_nary_equiv: bool = bool(og.get("require_nary_equivalence", True))
        self._owl_disjoint_pairs: list[tuple[str, str]] = [
            (str(p[0]), str(p[1])) for p in (og.get("disjoint_pairs") or []) if len(p) >= 2
        ]
        self._owl_prop_rel_map: dict[str, dict[str, str]] = {}
        for k_prop, v_spec in (og.get("property_relation_map") or {}).items():
            if isinstance(v_spec, dict) and v_spec.get("relation"):
                self._owl_prop_rel_map[str(k_prop)] = {
                    "relation": str(v_spec["relation"]),
                    "from_role": str(v_spec.get("from_role") or "subject"),
                    "to_role": str(v_spec.get("to_role") or "object"),
                }

        # P0-2 Fail-fast validation of OWL guard configuration (never silently fall back on missing attributes or roles)
        if og:
            if self._owl_default_epistemic is not None and self._owl_default_epistemic not in ("tbox_class", "abox_instance"):
                raise ValueError(
                    f"owl_import_guards: invalid default_epistemic_level '{self._owl_default_epistemic}'."
                )
            if self._owl_default_quantifier is not None and self._owl_default_quantifier not in ("some", "only", "exact", "instance"):
                raise ValueError(
                    f"owl_import_guards: invalid default_quantifier '{self._owl_default_quantifier}'."
                )

            proj_all = (
                set(proj.get("categorical") or ())
                | set(proj.get("presence_only") or ())
                | set(proj.get("numeric") or ())
            )

            def _check_attr(trap_label: str, list_label: str, attr_name: str, guarded_types: set[str], *, check_proj_and_owns: bool = True) -> None:
                tinfo = bundle.types.get(attr_name)
                if tinfo is None or tinfo.get("kind") != "attribute":
                    raise ValueError(
                        f"owl_import_guards: {trap_label} active ({list_label} non-empty) but attribute '{attr_name}' is not in the schema."
                    )
                if check_proj_and_owns:
                    if attr_name not in proj_all and attr_name not in self._proj_categorical:
                        raise ValueError(
                            f"owl_import_guards: {trap_label} active ({list_label} non-empty) but attribute '{attr_name}' is not projected."
                        )
                    if guarded_types:
                        expanded: set[str] = set()
                        for gt in guarded_types:
                            expanded.add(gt)
                            expanded.update(self._concrete_subtypes.get(gt, []))
                        if not any(attr_name in (bundle.effective_owns.get(gt) or {}) for gt in expanded):
                            raise ValueError(
                                f"owl_import_guards: {trap_label} active ({list_label} non-empty) but attribute '{attr_name}' is not owned by any guarded type."
                            )

            def _check_role(rel_name: str, role_name: str) -> None:
                eff_r = bundle.effective_roles.get(rel_name)
                if eff_r is None or role_name not in eff_r:
                    raise ValueError(
                        f"owl_import_guards: default role '{role_name}' is not a role of relation '{rel_name}'."
                    )

            for cfg_key in (
                "epistemic_level_attr",
                "quantifier_attr",
                "provenance_op_attr",
                "ontological_kind_attr",
                "polarity_attr",
                "definition_kind_attr",
                "uri_attr",
                "axiom_form_attr",
            ):
                if cfg_key in og and og[cfg_key] is not None:
                    aname = str(og[cfg_key])
                    tinfo = bundle.types.get(aname)
                    if tinfo is None or tinfo.get("kind") != "attribute":
                        raise ValueError(
                            f"owl_import_guards: '{cfg_key}={aname}' is not in the schema."
                        )

            # Trap 1: inverse_relation_pairs -> epistemic_level_attr (unless default_epistemic_level set)
            inv_pairs = og.get("inverse_relation_pairs") or []
            if inv_pairs:
                inv_rels: set[str] = set()
                for inv in inv_pairs:
                    ra, rb = str(inv.get("rel_a") or ""), str(inv.get("rel_b") or "")
                    if ra:
                        inv_rels.add(ra)
                        for rl in (inv.get("roles_a") or []):
                            _check_role(ra, str(rl))
                    if rb:
                        inv_rels.add(rb)
                        for rl in (inv.get("roles_b") or []):
                            _check_role(rb, str(rl))
                if self._owl_default_epistemic is None:
                    _check_attr("trap 1", "inverse_relation_pairs", self._owl_epistemic_attr, inv_rels)

            # Trap 2: punned_uris -> ontological_kind_attr (+ uri_attr if explicitly set)
            if og.get("punned_uris"):
                ent_types = {t for t, inf in bundle.types.items() if inf.get("kind") == "entity" and not inf.get("abstract", False)}
                _check_attr("trap 2", "punned_uris", self._owl_kind_attr, ent_types)
                if self._owl_uri_attr:
                    _check_attr("trap 2", "punned_uris", self._owl_uri_attr, ent_types)

            # Trap 3: quantified_relations -> quantifier_attr (unless default_quantifier set)
            q_rels = og.get("quantified_relations") or []
            if q_rels:
                for qname, qcfg in self._owl_quantified_rels.items():
                    _check_role(qname, qcfg["from_role"])
                    _check_role(qname, qcfg["to_role"])
                if self._owl_default_quantifier is None:
                    _check_attr("trap 3", "quantified_relations", self._owl_quantifier_attr, set(self._owl_quantified_rels.keys()))

            # Trap 4: transitive_relations -> provenance_op_attr (+ part_of roles if configured)
            if og.get("transitive_relations"):
                _check_attr("trap 4", "transitive_relations", self._owl_prov_attr, set(self._owl_transitive_rels))
            if self._owl_part_of_rel:
                _check_role(self._owl_part_of_rel, self._owl_part_role)
                _check_role(self._owl_part_of_rel, self._owl_whole_role)

            # Trap 5: negative_relations -> polarity_attr (+ taxon roles if configured)
            if og.get("negative_relations"):
                _check_attr("trap 5", "negative_relations", self._owl_polarity_attr, set(self._owl_negative_rels))
            if self._owl_never_taxon_rel:
                _check_role(self._owl_never_taxon_rel, self._owl_taxon_subj_role)
                _check_role(self._owl_never_taxon_rel, self._owl_taxon_role)
            if self._owl_in_taxon_rel:
                _check_role(self._owl_in_taxon_rel, self._owl_taxon_subj_role)
                _check_role(self._owl_in_taxon_rel, self._owl_taxon_role)

            # Trap 6: equivalent_definitions + require_nary_equivalence -> definition_kind_attr on is_a_relation
            if self._owl_is_a_rel:
                _check_role(self._owl_is_a_rel, self._owl_is_a_sub_role)
                _check_role(self._owl_is_a_rel, self._owl_is_a_sup_role)
            if (
                bool(og.get("require_nary_equivalence", True))
                and og.get("is_a_relation")
                and og.get("equivalent_definitions")
            ):
                _check_attr("trap 6", "equivalent_definitions", self._owl_def_kind_attr, {str(og["is_a_relation"])})

            # Check property_relation_map & explicit property_chains roles
            for _pname, pspec in self._owl_prop_rel_map.items():
                _check_role(pspec["relation"], pspec["from_role"])
                _check_role(pspec["relation"], pspec["to_role"])
            for ch in og.get("property_chains") or []:
                if ch.get("rel_1"):
                    _check_role(str(ch["rel_1"]), str(ch.get("r1_from") or "part"))
                    _check_role(str(ch["rel_1"]), str(ch.get("r1_to") or "whole"))
                if ch.get("rel_2"):
                    _check_role(str(ch["rel_2"]), str(ch.get("r2_from") or "part"))
                    _check_role(str(ch["rel_2"]), str(ch.get("r2_to") or "whole"))

            # P0-3: Fail-closed strict_unknown_owl_forms check (missing/null/incomplete census = error; unrecognized NEVER allowlistable!)
            if self._owl_strict_unknown_forms:
                if "owl_axiom_census" not in og or og["owl_axiom_census"] is None:
                    raise ValueError(
                        "strict_unknown_owl_forms: census missing in policy bundle (bundle built without --owl?)."
                    )
                census = og["owl_axiom_census"]
                if not isinstance(census, dict):
                    raise ValueError("strict_unknown_owl_forms: owl_axiom_census must be a JSON object.")
                missing_keys = sorted(_REQUIRED_OWL_CENSUS_KEYS - set(census.keys()))
                if missing_keys:
                    raise ValueError(
                        f"strict_unknown_owl_forms: incomplete census in policy bundle (missing keys: {missing_keys})."
                    )
                unrec_cnt = int(census["unrecognized_owl_elements"])
                if unrec_cnt > 0:
                    unrec_detail = og.get("owl_axiom_census_unrecognized") or {"unrecognized_owl_elements": unrec_cnt}
                    raise ValueError(
                        f"strict_unknown_owl_forms: unrecognized OWL elements present: {unrec_detail}."
                    )
                unsupported_hits = {
                    fname: int(fval)
                    for fname, fval in census.items()
                    if fname != "unrecognized_owl_elements"
                    and fname not in _SUPPORTED_OWL_CENSUS_FORMS
                    and fname not in self._owl_allowed_forms
                    and int(fval) > 0
                }
                if unsupported_hits:
                    raise ValueError(
                        f"strict_unknown_owl_forms: unsupported forms present: {unsupported_hits}."
                    )
            self._proj_categorical.update(
                {
                    self._owl_epistemic_attr,
                    self._owl_quantifier_attr,
                    self._owl_prov_attr,
                    self._owl_kind_attr,
                    self._owl_polarity_attr,
                    self._owl_def_kind_attr,
                    self._owl_axiom_form_attr,
                }
            )
            if self._owl_uri_attr:
                self._proj_categorical.add(self._owl_uri_attr)
        self._onto_kind_by_key: dict[str, str] = {}
        self._owl_guard_needs_2hop: bool = bool(
            og.get("property_chains")
            or (self._owl_never_taxon_rel and self._owl_is_a_rel)
            or (self._owl_in_taxon_rel and self._owl_is_a_rel)
        )
        self._owl_guard_rel_types: set[str] = set()
        if og:
            for rn in (
                self._owl_is_a_rel,
                self._owl_never_taxon_rel,
                self._owl_in_taxon_rel,
                self._owl_part_of_rel,
            ):
                if rn:
                    self._owl_guard_rel_types.add(rn)
            self._owl_guard_rel_types.update(self._owl_quantified_rels.keys())
            self._owl_guard_rel_types.update(self._owl_transitive_rels)
            for inv in og.get("inverse_relation_pairs") or []:
                if inv.get("rel_a"):
                    self._owl_guard_rel_types.add(str(inv["rel_a"]))
                if inv.get("rel_b"):
                    self._owl_guard_rel_types.add(str(inv["rel_b"]))
            for ch in og.get("property_chains") or []:
                for rn_key in ("rel_1", "rel_2"):
                    if ch.get(rn_key):
                        self._owl_guard_rel_types.add(str(ch[rn_key]))
                if ch.get("chain"):
                    for prop_name in ch["chain"]:
                        mapped = self._owl_prop_rel_map.get(str(prop_name))
                        if mapped:
                            self._owl_guard_rel_types.add(mapped["relation"])
            for v_spec in self._owl_prop_rel_map.values():
                self._owl_guard_rel_types.add(v_spec["relation"])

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

        # --- OWL / OBO 6 Import-Trap Cross-Edge Clingo Rules (opt-in) ---
        og = self._owl_guards
        if og:
            guard = f"active({b}), " if b == "b" else ""
            a_ep = self._attr_interner.intern(self._owl_epistemic_attr)
            a_q = self._attr_interner.intern(self._owl_quantifier_attr)
            a_pv = self._attr_interner.intern(self._owl_prov_attr)
            v_tbox = self._val_interner.intern("tbox_class")
            v_some = self._val_interner.intern("some")
            v_only = self._val_interner.intern("only")
            v_indep = self._val_interner.intern("independently_asserted")

            # Helper transitive reachability for is_a (sub_class_of) and part_of
            if self._owl_is_a_rel:
                isa_t = self._type_interner.intern(self._owl_is_a_rel)
                isa_sub = self._role_interner.intern(self._owl_is_a_sub_role)
                isa_sup = self._role_interner.intern(self._owl_is_a_sup_role)
                lines.append(
                    f"owl_isa_edge({b}, R, X, Y) :- b_inst({b}, R, T, _), type_anc(T, {isa_t}), "
                    f"b_plays({b}, R, {isa_sub}, X), b_plays({b}, R, {isa_sup}, Y)."
                )
                lines.append(f"owl_isa_reach({b}, X, Y) :- owl_isa_edge({b}, _, X, Y).")
                lines.append(f"owl_isa_reach({b}, X, Z) :- owl_isa_edge({b}, _, X, Y), owl_isa_reach({b}, Y, Z).")
                lines.append(f"owl_sub_or_part({b}, X, Y) :- owl_isa_edge({b}, _, X, Y).")
            if self._owl_part_of_rel:
                po_t = self._type_interner.intern(self._owl_part_of_rel)
                po_p = self._role_interner.intern(self._owl_part_role)
                po_w = self._role_interner.intern(self._owl_whole_role)
                lines.append(
                    f"owl_sub_or_part({b}, X, Y) :- b_inst({b}, R, T, _), type_anc(T, {po_t}), "
                    f"b_plays({b}, R, {po_p}, X), b_plays({b}, R, {po_w}, Y)."
                )
            if self._owl_is_a_rel or self._owl_part_of_rel:
                lines.append(f"owl_sp_reach({b}, X, Y) :- owl_sub_or_part({b}, X, Y).")
                lines.append(f"owl_sp_reach({b}, X, Z) :- owl_sub_or_part({b}, X, Y), owl_sp_reach({b}, Y, Z).")

            # Trap 1: Unconfirmed existential inversion mirror pair (QUARANTINE + MUS)
            for idx_i, inv in enumerate(og.get("inverse_relation_pairs") or [], start=1):
                ra = str(inv.get("rel_a") or "")
                rb = str(inv.get("rel_b") or "")
                roles_a = inv.get("roles_a") or []
                roles_b = inv.get("roles_b") or []
                if not (ra and rb and len(roles_a) >= 2 and len(roles_b) >= 2):
                    continue
                rid = str(inv.get("id") or f"owl_trap1_inv_{idx_i}")
                self._rule_meta[rid] = {
                    "disposition": str(inv.get("disposition") or "QUARANTINE").upper(),
                    "reason_code": "suspected_existential_inversion",
                    "message": str(
                        inv.get("message")
                        or f"Suspected existential inversion mirror between '{ra}' and '{rb}' at tbox_class level without provenance_op='independently_asserted'."
                    ),
                    "kind": "owl_trap1",
                    "rule": inv,
                }
                emit = "gate_quarantine" if self._rule_meta[rid]["disposition"] == "QUARANTINE" else "gate_reject"
                ra_t = self._type_interner.intern(ra)
                rb_t = self._type_interner.intern(rb)
                ra1 = self._role_interner.intern(str(roles_a[0]))
                ra2 = self._role_interner.intern(str(roles_a[1]))
                rb1 = self._role_interner.intern(str(roles_b[0]))
                rb2 = self._role_interner.intern(str(roles_b[1]))
                lines.append(
                    f"{emit}({b}, {_asp_quote(rid)}, R2, R1) :- {guard}"
                    f"b_inst({b}, R1, T1, _), type_anc(T1, {ra_t}), "
                    f"b_inst({b}, R2, T2, 1), type_anc(T2, {rb_t}), R1 != R2, "
                    f"b_attr({b}, R1, {a_ep}, {v_tbox}), b_attr({b}, R1, {a_q}, {v_some}), "
                    f"b_attr({b}, R2, {a_ep}, {v_tbox}), b_attr({b}, R2, {a_q}, {v_some}), "
                    f"not b_attr({b}, R2, {a_pv}, {v_indep}), "
                    f"b_plays({b}, R1, {ra1}, A), b_plays({b}, R1, {ra2}, B), "
                    f"b_plays({b}, R2, {rb1}, B), b_plays({b}, R2, {rb2}, A)."
                )

            # Trap 3: Universal restriction (allValuesFrom / only) violation (REJECT + MUS; trivial satisfaction respected!)
            for qname, qcfg in sorted(self._owl_quantified_rels.items()):
                rid = f"owl_trap3_only_{qname}"
                self._rule_meta[rid] = {
                    "disposition": "REJECT",
                    "reason_code": "universal_restriction_violation",
                    "message": f"Universal restriction (allValuesFrom / quantifier='only') on '{qname}' violated by incompatible filler.",
                    "kind": "owl_trap3",
                    "rule": qcfg,
                }
                qt = self._type_interner.intern(qname)
                qr_from = self._role_interner.intern(qcfg["from_role"])
                qr_to = self._role_interner.intern(qcfg["to_role"])
                isa_guard = f", not owl_isa_reach({b}, C, B)" if self._owl_is_a_rel else ""
                # Fire if incoming edge violates existing `only` OR incoming `only` clashes with existing edge
                lines.append(
                    f"gate_reject({b}, {_asp_quote(rid)}, R_BAD, R_ONLY) :- {guard}"
                    f"b_inst({b}, R_ONLY, T1, _), type_anc(T1, {qt}), b_attr({b}, R_ONLY, {a_q}, {v_only}), "
                    f"b_inst({b}, R_BAD, T2, 1), type_anc(T2, {qt}), R_ONLY != R_BAD, "
                    f"b_plays({b}, R_ONLY, {qr_from}, A), b_plays({b}, R_ONLY, {qr_to}, B), "
                    f"b_plays({b}, R_BAD, {qr_from}, A), b_plays({b}, R_BAD, {qr_to}, C), C != B{isa_guard}."
                )
                lines.append(
                    f"gate_reject({b}, {_asp_quote(rid)}, R_ONLY, R_BAD) :- {guard}"
                    f"b_inst({b}, R_ONLY, T1, 1), type_anc(T1, {qt}), b_attr({b}, R_ONLY, {a_q}, {v_only}), "
                    f"b_inst({b}, R_BAD, T2, _), type_anc(T2, {qt}), R_ONLY != R_BAD, "
                    f"b_plays({b}, R_ONLY, {qr_from}, A), b_plays({b}, R_ONLY, {qr_to}, B), "
                    f"b_plays({b}, R_BAD, {qr_from}, A), b_plays({b}, R_BAD, {qr_to}, C), C != B{isa_guard}."
                )

            # Trap 4: Property chain (R1 o R2 -> R3) bridging disjoint classes (REJECT + MUS)
            resolved_chains: list[tuple[str, dict[str, str], dict[str, str]]] = []
            for idx_c, ch in enumerate(og.get("property_chains") or [], start=1):
                if ch.get("rel_1") and ch.get("rel_2"):
                    resolved_chains.append((
                        str(ch.get("id") or f"owl_trap4_chain_{idx_c}"),
                        {
                            "relation": str(ch["rel_1"]),
                            "from_role": str(ch.get("r1_from") or "part"),
                            "to_role": str(ch.get("r1_to") or "whole"),
                        },
                        {
                            "relation": str(ch["rel_2"]),
                            "from_role": str(ch.get("r2_from") or "part"),
                            "to_role": str(ch.get("r2_to") or "whole"),
                        },
                    ))
                elif isinstance(ch.get("chain"), list) and len(ch["chain"]) >= 2:
                    m1 = self._owl_prop_rel_map.get(str(ch["chain"][0]))
                    m2 = self._owl_prop_rel_map.get(str(ch["chain"][1]))
                    if m1 and m2:
                        prop_lbl = str(ch.get("property") or f"chain_{idx_c}")
                        resolved_chains.append((f"owl_trap4_chain_{prop_lbl}_{idx_c}", m1, m2))

            if self._owl_disjoint_pairs and resolved_chains:
                for rid, m1, m2 in resolved_chains:
                    self._rule_meta[rid] = {
                        "disposition": "REJECT",
                        "reason_code": "property_chain_disjoint_violation",
                        "message": f"Property chain '{m1['relation']}' o '{m2['relation']}' links OWL-disjoint classes.",
                        "kind": "owl_trap4",
                        "rule": {"m1": m1, "m2": m2},
                    }
                    t1 = self._type_interner.intern(m1["relation"])
                    r1f = self._role_interner.intern(m1["from_role"])
                    r1t = self._role_interner.intern(m1["to_role"])
                    t2 = self._type_interner.intern(m2["relation"])
                    r2f = self._role_interner.intern(m2["from_role"])
                    r2t = self._role_interner.intern(m2["to_role"])
                    # Direct disjoint endpoints or via is_a
                    lines.append(
                        f"gate_reject({b}, {_asp_quote(rid)}, R2, R1) :- {guard}"
                        f"b_inst({b}, R1, T1, _), type_anc(T1, {t1}), "
                        f"b_inst({b}, R2, T2, 1), type_anc(T2, {t2}), R1 != R2, "
                        f"not b_attr({b}, R1, {a_q}, {v_only}), not b_attr({b}, R2, {a_q}, {v_only}), "
                        f"b_plays({b}, R1, {r1f}, A), b_plays({b}, R1, {r1t}, B), "
                        f"b_plays({b}, R2, {r2f}, B), b_plays({b}, R2, {r2t}, C), "
                        f"owl_disjoint({b}, A, C)."
                    )
                    if self._owl_is_a_rel:
                        lines.append(
                            f"gate_reject({b}, {_asp_quote(rid)}, R2, R1) :- {guard}"
                            f"b_inst({b}, R1, T1, _), type_anc(T1, {t1}), "
                            f"b_inst({b}, R2, T2, 1), type_anc(T2, {t2}), R1 != R2, "
                            f"not b_attr({b}, R1, {a_q}, {v_only}), not b_attr({b}, R2, {a_q}, {v_only}), "
                            f"b_plays({b}, R1, {r1f}, A), b_plays({b}, R1, {r1t}, B), "
                            f"b_plays({b}, R2, {r2f}, B), b_plays({b}, R2, {r2t}, C), "
                            f"owl_isa_reach({b}, A, DA), owl_disjoint({b}, DA, C)."
                        )
                        lines.append(
                            f"gate_reject({b}, {_asp_quote(rid)}, R2, R1) :- {guard}"
                            f"b_inst({b}, R1, T1, _), type_anc(T1, {t1}), "
                            f"b_inst({b}, R2, T2, 1), type_anc(T2, {t2}), R1 != R2, "
                            f"not b_attr({b}, R1, {a_q}, {v_only}), not b_attr({b}, R2, {a_q}, {v_only}), "
                            f"b_plays({b}, R1, {r1f}, A), b_plays({b}, R1, {r1t}, B), "
                            f"b_plays({b}, R2, {r2f}, B), b_plays({b}, R2, {r2t}, C), "
                            f"owl_isa_reach({b}, C, DC), owl_disjoint({b}, A, DC)."
                        )
                        lines.append(
                            f"gate_reject({b}, {_asp_quote(rid)}, R2, R1) :- {guard}"
                            f"b_inst({b}, R1, T1, _), type_anc(T1, {t1}), "
                            f"b_inst({b}, R2, T2, 1), type_anc(T2, {t2}), R1 != R2, "
                            f"not b_attr({b}, R1, {a_q}, {v_only}), not b_attr({b}, R2, {a_q}, {v_only}), "
                            f"b_plays({b}, R1, {r1f}, A), b_plays({b}, R1, {r1t}, B), "
                            f"b_plays({b}, R2, {r2f}, B), b_plays({b}, R2, {r2t}, C), "
                            f"owl_isa_reach({b}, A, DA), owl_isa_reach({b}, C, DC), owl_disjoint({b}, DA, DC)."
                        )

            # Trap 5a: Disjoint class assertion (REJECT + MUS)
            if self._owl_is_a_rel and self._owl_disjoint_pairs:
                rid_d = "owl_trap5_disjoint_class"
                self._rule_meta[rid_d] = {
                    "disposition": "REJECT",
                    "reason_code": "disjoint_class_violation",
                    "message": "Entity/concept asserted under mutually disjoint OWL classes.",
                    "kind": "owl_trap5_disjoint",
                }
                lines.append(
                    f"gate_reject({b}, {_asp_quote(rid_d)}, R1, R2) :- {guard}"
                    f"owl_isa_edge({b}, R1, X, C1), b_inst({b}, R1, _, 1), "
                    f"owl_isa_edge({b}, R2, X, C2), R1 != R2, owl_disjoint({b}, C1, C2)."
                )

            # Trap 5b: never_in_taxon negative axiom violation (direct or propagated over is_a/part_of)
            if self._owl_never_taxon_rel and self._owl_in_taxon_rel:
                rid_nt = "owl_trap5_never_in_taxon"
                self._rule_meta[rid_nt] = {
                    "disposition": "REJECT",
                    "reason_code": "never_in_taxon_violation",
                    "message": "Conflicting in_taxon assertion violates an OWL/OBO never_in_taxon exclusion (direct or inherited).",
                    "kind": "owl_trap5_taxon",
                }
                nt_t = self._type_interner.intern(self._owl_never_taxon_rel)
                it_t = self._type_interner.intern(self._owl_in_taxon_rel)
                ts_r = self._role_interner.intern(self._owl_taxon_subj_role)
                tx_r = self._role_interner.intern(self._owl_taxon_role)
                lines.append(
                    f"gate_reject({b}, {_asp_quote(rid_nt)}, R_POS, R_NEG) :- {guard}"
                    f"b_inst({b}, R_POS, TP, 1), type_anc(TP, {it_t}), "
                    f"b_inst({b}, R_NEG, TN, _), type_anc(TN, {nt_t}), "
                    f"b_plays({b}, R_POS, {ts_r}, A), b_plays({b}, R_POS, {tx_r}, T), "
                    f"b_plays({b}, R_NEG, {ts_r}, A), b_plays({b}, R_NEG, {tx_r}, T)."
                )
                lines.append(
                    f"gate_reject({b}, {_asp_quote(rid_nt)}, R_NEG, R_POS) :- {guard}"
                    f"b_inst({b}, R_NEG, TN, 1), type_anc(TN, {nt_t}), "
                    f"b_inst({b}, R_POS, TP, _), type_anc(TP, {it_t}), "
                    f"b_plays({b}, R_POS, {ts_r}, A), b_plays({b}, R_POS, {tx_r}, T), "
                    f"b_plays({b}, R_NEG, {ts_r}, A), b_plays({b}, R_NEG, {tx_r}, T)."
                )
                if self._owl_is_a_rel or self._owl_part_of_rel:
                    lines.append(
                        f"gate_reject({b}, {_asp_quote(rid_nt)}, R_POS, R_NEG) :- {guard}"
                        f"b_inst({b}, R_POS, TP, 1), type_anc(TP, {it_t}), "
                        f"b_inst({b}, R_NEG, TN, _), type_anc(TN, {nt_t}), "
                        f"b_plays({b}, R_POS, {ts_r}, X), b_plays({b}, R_POS, {tx_r}, T), "
                        f"b_plays({b}, R_NEG, {ts_r}, A), b_plays({b}, R_NEG, {tx_r}, T), "
                        f"owl_sp_reach({b}, X, A)."
                    )

            # Trap 6: Missing equivalentClass sufficient classification (QUARANTINE + MUS)
            if self._owl_is_a_rel and self._owl_equiv_defs:
                for idx_e, edef in enumerate(self._owl_equiv_defs, start=1):
                    dcls = str(edef.get("defined_class") or "")
                    genus_list = [str(g) for g in (edef.get("genus") or [])]
                    restrs = list(edef.get("restrictions") or [])
                    if not dcls or not genus_list or not restrs:
                        continue
                    r0 = restrs[0]
                    if r0.get("quantifier") != "some":
                        continue
                    pmap = self._owl_prop_rel_map.get(str(r0.get("property") or ""))
                    if not pmap:
                        continue
                    rid_eq = f"owl_trap6_equiv_{dcls}_{idx_e}"
                    self._rule_meta[rid_eq] = {
                        "disposition": "QUARANTINE",
                        "reason_code": "missing_equivalent_classification",
                        "message": (
                            f"Instance satisfies sufficient conditions for equivalentClass '{dcls}' "
                            f"({genus_list[0]} & some {r0['property']} {r0['target']}) but lacks classification."
                        ),
                        "kind": "owl_trap6",
                        "rule": edef,
                    }
                    pt = self._type_interner.intern(pmap["relation"])
                    prf = self._role_interner.intern(pmap["from_role"])
                    prt = self._role_interner.intern(pmap["to_role"])
                    lines.append(
                        f"gate_quarantine({b}, {_asp_quote(rid_eq)}, R_PROP, R_G) :- {guard}"
                        f"owl_equiv_def({b}, {_asp_quote(rid_eq)}, DEF, GEN, {_asp_quote(pmap['relation'])}, TGT), "
                        f"owl_isa_edge({b}, R_G, P, GEN), "
                        f"b_inst({b}, R_PROP, TP, 1), type_anc(TP, {pt}), "
                        f"b_plays({b}, R_PROP, {prf}, P), b_plays({b}, R_PROP, {prt}, X), "
                        f"owl_isa_reach({b}, X, TGT), "
                        f"not owl_isa_reach({b}, P, DEF)."
                    )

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
            if self._owl_guards and rec.kind == "relation":
                if self._owl_default_epistemic is not None and not (rec.attributes.get(self._owl_epistemic_attr)):
                    facts.append(
                        f"b_attr({batch_num}, {rid_i}, {self._attr_interner.intern(self._owl_epistemic_attr)}, "
                        f"{self._val_interner.intern(self._owl_default_epistemic)})."
                    )
                if self._owl_default_quantifier is not None and not (rec.attributes.get(self._owl_quantifier_attr)):
                    facts.append(
                        f"b_attr({batch_num}, {rid_i}, {self._attr_interner.intern(self._owl_quantifier_attr)}, "
                        f"{self._val_interner.intern(self._owl_default_quantifier)})."
                    )

        for rec in db_records:
            _emit(rec, 0)
        for rec in new_records:
            _emit(rec, 1)

        if self._owl_guards:
            # Emit OWL disjointness & equivalentClass facts interned with this batch's rec_interner
            for c1, c2 in self._owl_disjoint_pairs:
                i1 = rec_interner.intern(f"key:{c1}")
                i2 = rec_interner.intern(f"key:{c2}")
                facts.append(f"owl_disjoint({batch_num}, {i1}, {i2}).")
                facts.append(f"owl_disjoint({batch_num}, {i2}, {i1}).")
            for idx_e, edef in enumerate(self._owl_equiv_defs, start=1):
                dcls = str(edef.get("defined_class") or "")
                genus_list = [str(g) for g in (edef.get("genus") or [])]
                restrs = list(edef.get("restrictions") or [])
                if not dcls or not genus_list or not restrs:
                    continue
                r0 = restrs[0]
                if r0.get("quantifier") != "some":
                    continue
                pmap = self._owl_prop_rel_map.get(str(r0.get("property") or ""))
                if not pmap:
                    continue
                rid_eq = f"owl_trap6_equiv_{dcls}_{idx_e}"
                di = rec_interner.intern(f"key:{dcls}")
                gi = rec_interner.intern(f"key:{genus_list[0]}")
                ti = rec_interner.intern(f"key:{r0['target']}")
                facts.append(f"owl_equiv_def({batch_num}, {_asp_quote(rid_eq)}, {di}, {gi}, {_asp_quote(pmap['relation'])}, {ti}).")

        return "\n".join(facts), id_to_rec

    def _extract_mus_for_conflict(
        self,
        rule_id: str,
        rec: DeltaRecord,
        conflict_rec: DeltaRecord | None,
        batch_num: int,
        context_records: list[DeltaRecord] | None = None,
    ) -> list[str]:
        meta = self._rule_meta.get(rule_id)
        if not meta:
            return []
        subset_recs = [rec]
        seen_rids = {rec.record_id}
        if conflict_rec and conflict_rec.record_id not in seen_rids:
            subset_recs.append(conflict_rec)
            seen_rids.add(conflict_rec.record_id)
        if context_records and str(meta.get("kind") or "").startswith("owl_trap"):
            focus_keys: set[str] = set()
            for sr in subset_recs:
                for pks in sr.roles.values():
                    focus_keys.update(pks)
            for cr in context_records:
                if len(subset_recs) >= 12 or cr.record_id in seen_rids:
                    continue
                cr_keys = {pk for pks in cr.roles.values() for pk in pks}
                if cr_keys & focus_keys:
                    subset_recs.append(cr)
                    seen_rids.add(cr.record_id)
                    focus_keys.update(cr_keys)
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
            if self._owl_guards and r.kind == "relation":
                if self._owl_default_epistemic is not None and not (r.attributes.get(self._owl_epistemic_attr)):
                    facts.append(
                        f"b_attr({batch_num}, {ri}, {self._attr_interner.intern(self._owl_epistemic_attr)}, "
                        f"{self._val_interner.intern(self._owl_default_epistemic)})."
                    )
                if self._owl_default_quantifier is not None and not (r.attributes.get(self._owl_quantifier_attr)):
                    facts.append(
                        f"b_attr({batch_num}, {ri}, {self._attr_interner.intern(self._owl_quantifier_attr)}, "
                        f"{self._val_interner.intern(self._owl_default_quantifier)})."
                    )

        if self._owl_guards and str(meta.get("kind") or "").startswith("owl_trap"):
            for c1, c2 in self._owl_disjoint_pairs:
                i1 = rec_int.intern(f"key:{c1}")
                i2 = rec_int.intern(f"key:{c2}")
                base_lines.append(f"owl_disjoint({batch_num}, {i1}, {i2}).")
                base_lines.append(f"owl_disjoint({batch_num}, {i2}, {i1}).")
            for idx_e, edef in enumerate(self._owl_equiv_defs, start=1):
                dcls = str(edef.get("defined_class") or "")
                genus_list = [str(g) for g in (edef.get("genus") or [])]
                restrs = list(edef.get("restrictions") or [])
                if not dcls or not genus_list or not restrs:
                    continue
                r0 = restrs[0]
                if r0.get("quantifier") != "some":
                    continue
                pmap = self._owl_prop_rel_map.get(str(r0.get("property") or ""))
                if not pmap:
                    continue
                rid_eq = f"owl_trap6_equiv_{dcls}_{idx_e}"
                di = rec_int.intern(f"key:{dcls}")
                gi = rec_int.intern(f"key:{genus_list[0]}")
                ti = rec_int.intern(f"key:{r0['target']}")
                base_lines.append(
                    f"owl_equiv_def({batch_num}, {_asp_quote(rid_eq)}, {di}, {gi}, {_asp_quote(pmap['relation'])}, {ti})."
                )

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
        except Exception as exc:  # noqa: BLE001 -- preserve triage outcome while surfacing MUS failure
            err_msg = f"{rule_id}/{rec.record_id}: {type(exc).__name__}: {exc}"
            self._last_mus_errors.append(err_msg)
            return [f"MUS_ERROR: {type(exc).__name__}: {exc}"]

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

        # P0.3 Fail-closed unknown OWL axiom forms (must run BEFORE missing_deps/DEFER!)
        if self._owl_guards and self._owl_strict_unknown_forms and rec.kind == "relation":
            ax_vals = rec.attributes.get(self._owl_axiom_form_attr) or []
            ax_form = str(ax_vals[0]) if ax_vals else None
            if ax_form is not None and ax_form not in self._owl_supported_record_forms:
                return (
                    TriagedRecord(
                        record=rec,
                        disposition=TriageDisposition.REJECT,
                        reason_code="owl_strict_unknown_form",
                        detail=(
                            f"Fail-closed OWL guard: axiom_form={ax_form!r} on '{rec.type_name}' "
                            "is not supported or allowlisted under strict_unknown_owl_forms=True."
                        ),
                        rule_id="owl_strict_unknown_form",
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

        for rule in self._forbidden_vals_by_type.get(rec.type_name, []):
            f_attr = str(rule.get("attr") or "")
            f_vals = {str(x) for x in (rule.get("values") or ())}
            if not f_attr or not f_vals:
                continue
            for raw_v in rec.attributes.get(f_attr) or []:
                if str(raw_v) in f_vals:
                    disp = (
                        TriageDisposition.QUARANTINE
                        if str(rule.get("disposition") or "REJECT").upper() == "QUARANTINE"
                        else TriageDisposition.REJECT
                    )
                    rid = str(rule.get("id") or f"forbidden_{rec.type_name}_{f_attr}")
                    msg = str(
                        rule.get("message")
                        or f"Forbidden value {raw_v!r} for '{f_attr}' on '{rec.type_name}'."
                    )
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=disp,
                            reason_code="forbidden_value_violation",
                            detail=msg,
                            rule_id=rid,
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

            # Enforce ancestor sum bounds across sibling `as` role splits
            # (TypeDB 3.14 AllInstancesOfSiblingTypeOrSubtypes, concept/type_/constraint.rs:156).
            for grp in self.bundle.role_ancestor_groups.get(rec.type_name) or ():
                grp_roles = [str(r) for r in (grp.get("roles") or [])]
                anc_rel = str(grp.get("ancestor_rel") or "")
                anc_role = str(grp.get("ancestor_role") or "")
                grp_lo = int(grp.get("min_card", 0))
                grp_hi = int(grp["max_card"]) if grp.get("max_card") is not None else None
                grp_sum = sum(len(rec.roles.get(r) or []) for r in grp_roles)
                if grp_sum < grp_lo:
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="missing_mandatory_role",
                            detail=(
                                f"Relation '{rec.type_name}' requires at least {grp_lo} total player(s) across "
                                f"sibling role(s) {grp_roles} overriding '{anc_rel}:{anc_role}' (found {grp_sum})."
                            ),
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )
                if grp_hi is not None and grp_sum > grp_hi:
                    detail_msg = (
                        f"Relation '{rec.type_name}' has {grp_sum} total player(s) across sibling role(s) "
                        f"{grp_roles} overriding '{anc_rel}:{anc_role}', exceeding max @card={grp_hi}."
                    )
                    if policy.get("classify_card_upper_as_gap"):
                        prop = SchemaGapProposal(
                            signature=f"role_card_upper_exceeded:{rec.type_name}:{anc_rel}:{anc_role}",
                            gap_kind="card_upper_exceeded",
                            target=f"{anc_rel} relates {anc_role}",
                            occurrences=1,
                            sample_record_ids=[rec.record_id],
                            sample_values=[str(grp_sum)],
                            proposed_tql=f"redefine\n  relation {anc_rel} relates {anc_role} @card({grp_lo}..);",
                            is_relaxing_or_additive=True,
                        )
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.SCHEMA_CHANGE_CANDIDATE,
                                reason_code="role_card_upper_exceeded",
                                detail=detail_msg,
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
                            detail=detail_msg,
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
                    if pk not in known_keys:
                        missing_deps.append(pk)
                        continue
                    ptype = known_keys[pk]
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

        # --- OWL / OBO 6 Import-Trap Tier 0 Guards (opt-in) ---
        if self._owl_guards:
            def _first_str(attr_name: str) -> str | None:
                vs = rec.attributes.get(attr_name) or []
                return str(vs[0]) if vs else None

            # Trap 2 (entity): Punned URI cannot be imported as a plain individual_instance
            if rec.kind == "entity":
                rec_uri = _first_str(self._owl_uri_attr) if self._owl_uri_attr else rec.key_value
                okind = _first_str(self._owl_kind_attr)
                if rec_uri and rec_uri in self._owl_punned_uris and okind == "individual_instance":
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="owl_punning_violation",
                            detail=(
                                f"OWL 2 punning trap: '{rec_uri}' is declared as both owl:Class and owl:NamedIndividual "
                                "and cannot be imported as 'individual_instance' (use 'punned_dual' or 'class_concept')."
                            ),
                            rule_id="owl_trap2_punning",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

            # Relation-level Tier 0 OWL guards (Traps 1, 2, 3, 4, 5, 6)
            if rec.kind == "relation":
                ep_lvl = _first_str(self._owl_epistemic_attr) or self._owl_default_epistemic
                quant = _first_str(self._owl_quantifier_attr) or self._owl_default_quantifier
                prov_op = _first_str(self._owl_prov_attr)
                pol = _first_str(self._owl_polarity_attr)
                def_kind = _first_str(self._owl_def_kind_attr)

                # Trap 1: Materialized owl:inverseOf or UI nav edge on TBox existential relation
                if (
                    ep_lvl == "tbox_class"
                    and prov_op in ("owl_inverse_materialized", "ui_nav")
                    and rec.type_name not in self._owl_ui_only_rels
                ):
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="tbox_existential_inversion",
                            detail=(
                                f"Inversion trap: '{rec.type_name}' at epistemic_level='tbox_class' "
                                f"cannot carry provenance_op={prov_op!r}."
                            ),
                            rule_id="owl_trap1_inversion",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

                # Trap 2 (relation): Punned/class concept entering instance-only symmetric/inverse relation
                if rec.type_name in self._owl_instance_only_rels:
                    for role_n, pks in rec.roles.items():
                        for pk in pks:
                            pk_kind = self._onto_kind_by_key.get(pk)
                            if pk in self._owl_punned_uris or pk_kind in ("class_concept", "punned_dual"):
                                return (
                                    TriagedRecord(
                                        record=rec,
                                        disposition=TriageDisposition.REJECT,
                                        reason_code="owl_punning_violation",
                                        detail=(
                                            f"OWL 2 punning trap: concept/punned entity '{pk}' "
                                            f"(ontological_kind={pk_kind or 'punned'}) cannot play '{rec.type_name}:{role_n}' "
                                            "in an instance-only relation."
                                        ),
                                        rule_id="owl_trap2_punning",
                                        replayed_count=replayed_cnt,
                                    ),
                                    None,
                                )

                # Trap 4: Non-existential (`only`) or UI/inverted edge polluting transitive/DAG relation
                if rec.type_name in self._owl_transitive_rels and (
                    quant == "only" or prov_op in ("ui_nav", "owl_inverse_materialized")
                ):
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="transitive_non_existential_pollution",
                            detail=(
                                f"Transitivity trap: '{rec.type_name}' forbids quantifier={quant!r} / "
                                f"provenance_op={prov_op!r} so transitivity never leaks across universal or inverted edges."
                            ),
                            rule_id="owl_trap4_transitive",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

                # Trap 3: Missing quantifier on quantified tbox_class relation
                if (
                    rec.type_name in self._owl_quantified_rels
                    and ep_lvl == "tbox_class"
                    and quant not in ("some", "only", "exact")
                ):
                    return (
                        TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="missing_quantifier",
                            detail=(
                                f"Quantifier trap: tbox_class relation '{rec.type_name}' requires "
                                "quantifier in {'some', 'only', 'exact'} (got "
                                f"{quant!r})."
                            ),
                            rule_id="owl_trap3_quantifier",
                            replayed_count=replayed_cnt,
                        ),
                        None,
                    )

                # Trap 5: Polarity mismatch for negative axioms (e.g. never_in_taxon)
                if self._owl_negative_rels:
                    if rec.type_name in self._owl_negative_rels and pol == "positive":
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.REJECT,
                                reason_code="negative_axiom_polarity_trap",
                                detail=f"Negation trap: negative relation '{rec.type_name}' cannot have polarity='positive'.",
                                rule_id="owl_trap5_polarity",
                                replayed_count=replayed_cnt,
                            ),
                            None,
                        )
                    if rec.type_name not in self._owl_negative_rels and pol == "negative":
                        return (
                            TriagedRecord(
                                record=rec,
                                disposition=TriageDisposition.REJECT,
                                reason_code="negative_axiom_polarity_trap",
                                detail=f"Negation trap: positive relation '{rec.type_name}' cannot store polarity='negative' axioms.",
                                rule_id="owl_trap5_polarity",
                                replayed_count=replayed_cnt,
                            ),
                            None,
                        )

                # Trap 6: Flattened equivalentClass imported as necessary_only subClassOf
                if (
                    self._owl_is_a_rel
                    and self._owl_require_nary_equiv
                    and rec.type_name == self._owl_is_a_rel
                    and self._owl_equiv_defined_classes
                ):
                    sub_players = rec.roles.get(self._owl_is_a_sub_role) or []
                    for spk in sub_players:
                        if spk in self._owl_equiv_defined_classes and def_kind != "necessary_and_sufficient":
                            return (
                                TriagedRecord(
                                    record=rec,
                                    disposition=TriageDisposition.REJECT,
                                    reason_code="flattened_equivalence_loss",
                                    detail=(
                                        f"Equivalence trap: '{spk}' has an owl:equivalentClass definition; "
                                        f"flattening it into '{rec.type_name}' with definition_kind={def_kind!r} loses sufficiency."
                                    ),
                                    rule_id="owl_trap6_equiv",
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
                    if self._owl_guards:
                        kvals = rec.attributes.get(self._owl_kind_attr) or []
                        if kvals:
                            self._onto_kind_by_key[rec.key_value] = str(kvals[0])

        deferred_pending: list[tuple[DeltaRecord, TriagedRecord, SchemaGapProposal | None]] = []
        rel_keys_added = False
        for rec in relations:
            tr, prop = self._validate_single_tier0(rec, known_keys)
            if tr is not None:
                if tr.disposition == TriageDisposition.DEFER:
                    deferred_pending.append((rec, tr, prop))
                else:
                    _handle_triage(tr, prop)
            else:
                survivors.append(rec)
                if rec.key_value:
                    known_keys[rec.key_value] = rec.type_name
                    rel_keys_added = True

        if rel_keys_added:
            for rec, _tr, _prop in deferred_pending:
                tr, prop = self._validate_single_tier0(rec, known_keys)
                if tr is not None:
                    _handle_triage(tr, prop)
                else:
                    survivors.append(rec)
                    if rec.key_value:
                        known_keys[rec.key_value] = rec.type_name
        else:
            for _rec, tr, prop in deferred_pending:
                _handle_triage(tr, prop)

        # P1 Pre-check 0: @key payload conflict detection (exact copy = idempotent ACCEPT; different payload = REJECT!)
        batch_hashes: dict[str, str] = {}
        if survivors:
            keyed_recs = [r for r in survivors if r.key_value]
            if keyed_recs:
                persisted_hashes = self.store.get_key_payload_hashes([r.key_value for r in keyed_recs if r.key_value])
                next_survivors_k: list[DeltaRecord] = []
                for rec in survivors:
                    kv = rec.key_value
                    if not kv:
                        next_survivors_k.append(rec)
                        continue
                    cur_h = _canonical_payload_hash(rec)
                    prev_h = persisted_hashes.get(kv) or batch_hashes.get(kv)
                    if prev_h is not None and prev_h != cur_h:
                        tr = TriagedRecord(
                            record=rec,
                            disposition=TriageDisposition.REJECT,
                            reason_code="key_payload_conflict",
                            detail=(
                                f"Record '{rec.record_id}' reuses @key '{kv}' on '{rec.type_name}' "
                                "with different attributes or role players than an earlier accepted record."
                            ),
                            conflicting_ids=[kv],
                            replayed_count=int(rec.metadata.get("_replayed_count", 0)),
                        )
                        _handle_triage(tr, None)
                    else:
                        batch_hashes[kv] = cur_h
                        next_survivors_k.append(rec)
                survivors = next_survivors_k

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
        dag_rule_id_by_rel: dict[str, str] = {}
        for rec in survivors:
            if rec.kind != "relation":
                continue
            for rule in self._acyclic_by_rel.get(rec.type_name, []):
                rel_key = str(rule["relation"])
                dag_rule_id_by_rel.setdefault(rel_key, str(rule.get("id") or f"acyclic_{rel_key}"))
                from_r = str(rule["from_role"])
                to_r = str(rule["to_role"])
                for u in rec.roles.get(from_r) or []:
                    for v in rec.roles.get(to_r) or []:
                        dag_edges_by_rel[rel_key].append((rec.record_id, u, v))

        cyclic_ids: dict[str, tuple[str, list[str]]] = {}
        for rel_key, edges in dag_edges_by_rel.items():
            allow_ref = rel_key in self._owl_allow_reflexive_rels or any(
                bool(r.get("allow_reflexive", False)) for r in self._acyclic_by_rel.get(rel_key, [])
            )
            bad_map = self.dag_index.check_batch(rel_key, edges, allow_reflexive=allow_ref)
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
                        rule_id=dag_rule_id_by_rel.get(rel_key, f"acyclic_{rel_key}"),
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
            if self._owl_guards and rel_survivors and hasattr(self.store, "fetch_owl_guard_neighbors"):
                batch_pkeys: set[str] = set()
                for r in rel_survivors:
                    for pkeys in r.roles.values():
                        batch_pkeys.update(pkeys)
                if batch_pkeys:
                    seen_nb = {r.record_id for r in db_neighbors} | {r.record_id for r in survivors}
                    hops = 2 if self._owl_guard_needs_2hop else 1
                    for hrec in self.store.fetch_owl_guard_neighbors(batch_pkeys, hops=hops):
                        if hrec.record_id not in seen_nb:
                            db_neighbors.append(hrec)
                            seen_nb.add(hrec.record_id)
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
            mus_ctx = list(id_to_rec.values()) if self._owl_guards else None

            for kind_name, rule_id, rec_i, conf_i in raw_hits:
                rec_obj = id_to_rec.get(rec_i)
                if rec_obj is None:
                    continue
                conf_obj = id_to_rec.get(conf_i)
                conf_ids = [conf_obj.record_id] if conf_obj else []
                rmeta = self._rule_meta.get(rule_id, {})
                msg = str(rmeta.get("message") or f"RBox rule '{rule_id}' violated.")
                rcode = str(rmeta.get("reason_code") or f"rbox_{rule_id}")
                mus_atoms = self._extract_mus_for_conflict(rule_id, rec_obj, conf_obj, bnum, context_records=mus_ctx)
                if kind_name == "gate_reject":
                    tier2_rejected[rec_obj.record_id] = TriagedRecord(
                        record=rec_obj,
                        disposition=TriageDisposition.REJECT,
                        reason_code=rcode,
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
                        reason_code=rcode,
                        detail=f"{msg} (conflicts with: {', '.join(conf_ids)})" if conf_ids else msg,
                        rule_id=rule_id,
                        mus=mus_atoms,
                        conflicting_ids=conf_ids,
                        replayed_count=int(rec_obj.metadata.get("_replayed_count", 0)),
                    )

        newly_accepted_keys: list[tuple[str, str]] = []
        accepted_recs: list[DeltaRecord] = []
        new_owl_guard_recs: list[DeltaRecord] = []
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
                if self._owl_guards and rec.kind == "relation" and rec.type_name in self._owl_guard_rel_types:
                    new_owl_guard_recs.append(rec)

        if new_owl_guard_recs and hasattr(self.store, "record_owl_guard_edges"):
            self.store.record_owl_guard_edges(new_owl_guard_recs)

        new_key_hashes = [
            (r.key_value, batch_hashes[r.key_value] if r.key_value in batch_hashes else _canonical_payload_hash(r))
            for r in accepted_recs
            if r.key_value
        ]
        if newly_accepted_keys or new_key_hashes:
            if hasattr(self.store, "record_known_keys_and_hashes"):
                self.store.record_known_keys_and_hashes(newly_accepted_keys, new_key_hashes)
            else:
                if newly_accepted_keys:
                    self.store.record_known_keys(newly_accepted_keys)
                if new_key_hashes:
                    self.store.record_key_payload_hashes(new_key_hashes)
        new_dag_edges: list[tuple[str, str, str]] = []
        new_unique_entries: list[tuple[str, str, str, str]] = []
        plays_inc_counter: dict[tuple[str, str], int] = defaultdict(int)
        for rec in accepted_recs:
            if self._plays_min_by_type and rec.kind == "entity" and rec.type_name in self._plays_min_by_type:
                pk_min = rec.key_value or rec.record_id
                self._accepted_min_plays_players.setdefault(pk_min, rec)
            u_attrs = self._unique_attrs_by_type.get(rec.type_name)
            if u_attrs:
                ok = rec.key_value or rec.record_id
                for ua in u_attrs:
                    for val in rec.attributes.get(ua) or []:
                        new_unique_entries.append((rec.type_name, ua, str(val), ok))
            if rec.kind == "relation":
                for rule in self._acyclic_by_rel.get(rec.type_name, []):
                    rel_key = str(rule["relation"])
                    allow_ref = bool(rule.get("allow_reflexive", False)) or (rel_key in self._owl_allow_reflexive_rels)
                    for u in rec.roles.get(str(rule["from_role"])) or []:
                        for v in rec.roles.get(str(rule["to_role"])) or []:
                            if allow_ref and u == v:
                                continue
                            self.dag_index.add_edge(rel_key, u, v, allow_reflexive=allow_ref)
                            new_dag_edges.append((rel_key, u, v))
                if self._plays_min_by_type and rec.type_name in self._plays_min_by_type:
                    pk_min = rec.key_value or rec.record_id
                    self._accepted_min_plays_players.setdefault(pk_min, rec)
                if self._plays_tracked_by_type:
                    for role, pkeys in rec.roles.items():
                        rr = f"{rec.type_name}:{role}"
                        for pk in pkeys:
                            ptype = rec.player_types.get(pk) or known_keys.get(pk)
                            if ptype and rr in self._plays_tracked_by_type.get(ptype, ()):
                                plays_inc_counter[(pk, rr)] += 1
        if new_dag_edges:
            self.store.record_dag_edges(new_dag_edges)
        if new_unique_entries:
            self.store.record_unique_values(new_unique_entries)
        if plays_inc_counter:
            self.store.increment_plays_counts((pk, rr, cnt) for (pk, rr), cnt in plays_inc_counter.items())
        if accepted_recs and not (
            isinstance(self.store, SQLiteTriageStore)
            and isinstance(self.fetcher, InMemoryNeighborhoodFetcher)
            and not self.fetcher._rule_rel_types
        ):
            self.fetcher.record_committed(accepted_recs)

        if replay_depth == 0:
            verdict.deferred_from_input_ids = {tr.record.record_id for tr in verdict.deferred}

        # Remove any previously deferred record_ids resolved (accepted/rejected/quarantined/candidate) in this call
        # BEFORE auto-replay so a resolved seed record is neither double-replayed nor counted as deferred.
        resolved_rids = [
            tr.record.record_id
            for bucket in (verdict.accepted, verdict.rejected, verdict.quarantined, verdict.schema_candidates)
            for tr in bucket
        ]
        if resolved_rids and hasattr(self.store, "remove_deferred"):
            self.store.remove_deferred(resolved_rids)

        if newly_accepted_keys and replay_depth < self.max_replay_depth and not self.read_only:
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
            "read_only": self.read_only,
        }
        if self._last_mus_errors:
            verdict.stats["mus_errors"] = list(self._last_mus_errors)
            self._last_mus_errors.clear()
        return verdict

    def validate_batch(self, batch: DeltaBatch) -> GateVerdict:
        return self._validate_batch_internal(batch, replay_depth=0)

    def check_plays_lower_bounds(self) -> list[TriagedRecord]:
        """Reject accepted players that still violate mandatory ``plays @card(lo..)`` bounds."""
        if not self._plays_min_by_type or not self._accepted_min_plays_players:
            return []
        pairs: list[tuple[str, str]] = []
        for pk, rec in self._accepted_min_plays_players.items():
            for rr in self._plays_min_by_type.get(rec.type_name, {}):
                pairs.append((pk, rr))
        if not pairs:
            return []
        counts = self.store.get_plays_counts(pairs)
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
                    self.store.record_rejected(tr)
                    rejected.append(tr)
                    del self._accepted_min_plays_players[pk]
                    break
        return rejected

    def flush_deferred(self, reason: str = "unresolved_dependency_at_flush") -> list[TriagedRecord]:
        if self.read_only:
            raise ValueError("--read-only cannot be combined with --flush-deferred.")
        return self.store.flush_expired_deferred(reason=reason)

    def list_schema_gap_proposals(self, min_occurrences: int = 1) -> list[SchemaGapProposal]:
        return self.store.list_schema_gap_proposals(min_occurrences=min_occurrences)

    def top_blocking_dependencies(self, limit: int = 20) -> list[tuple[str, int]]:
        return self.store.top_blocking_dependencies(limit=limit)

    def export_triage(self, out_dir: str | Path, *, min_gap_occurrences: int = 1) -> dict[str, Path]:
        return self.store.export_jsonl(out_dir, min_gap_occurrences=min_gap_occurrences)


def iter_jsonl_batches(jsonl_path: str | Path, batch_size: int = 2000) -> Iterator[DeltaBatch]:
    """Lazily stream micro-batches from ``jsonl_path`` without loading the entire file into RAM."""
    p = Path(jsonl_path)
    if not p.exists():
        raise ValueError(f"Ingestion JSONL file does not exist: {p}")
    bsz = max(1, int(batch_size))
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
                yield DeltaBatch(batch_id=f"batch_{batch_idx}", records=cur, source=str(p))
                cur = []
    if cur:
        batch_idx += 1
        yield DeltaBatch(batch_id=f"batch_{batch_idx}", records=cur, source=str(p))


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
    read_only: bool = False,
    retain_accepted: bool = True,
) -> GraphValidationReport:
    """Stream an ingestion JSONL file through TGV and return an actionable ``GraphValidationReport``."""
    if read_only and commit_live_callback is not None:
        raise ValueError("--read-only cannot be combined with --commit-live.")
    if read_only and flush_deferred:
        raise ValueError("--read-only cannot be combined with --flush-deferred.")
    if store is None and read_only and not retain_accepted and export_dir is None:
        store = InMemoryTriageStore(retain_records=False)
    gate = DeltaGate(bundle, store=store, fetcher=fetcher, read_only=read_only)

    agg = GateVerdict(batch_id="all", schema_hash=bundle.schema_hash)
    issue_stats: StreamingIssueStats | None = None
    if not retain_accepted:
        agg.accepted_count = 0
        agg.replayed_count = 0
        agg.rejected_count = 0
        agg.quarantined_count = 0
        agg.schema_candidates_count = 0
        issue_stats = StreamingIssueStats()
    t_start = time.perf_counter()
    batches_processed = 0
    total_input = 0
    total_neighbors = 0
    total_committed = 0
    commit_errors: list[tuple[str, str]] = []
    all_mus_errors: list[str] = []
    input_deferred_hashes: set[bytes] = set()
    from typedb_graph_validator.store import _rid_hash

    for batch in iter_jsonl_batches(jsonl_path, batch_size=batch_size):
        batches_processed += 1
        total_input += len(batch.records)
        v = gate.validate_batch(batch)
        for rid in v.deferred_from_input_ids:
            input_deferred_hashes.add(_rid_hash(rid))
        total_neighbors += int(v.stats.get("db_neighbors_fetched", 0))
        if v.stats.get("mus_errors"):
            all_mus_errors.extend(v.stats["mus_errors"])
        if retain_accepted:
            agg.accepted.extend(v.accepted)
            agg.replayed_verdicts.extend(v.replayed_verdicts)
            agg.quarantined.extend(v.quarantined)
            agg.schema_candidates.extend(v.schema_candidates)
            agg.rejected.extend(v.rejected)
        else:
            assert issue_stats is not None
            agg.accepted_count = (agg.accepted_count or 0) + v.total_accepted
            agg.replayed_count = (agg.replayed_count or 0) + v.total_replayed
            agg.quarantined_count = (agg.quarantined_count or 0) + v.total_quarantined
            agg.schema_candidates_count = (agg.schema_candidates_count or 0) + v.total_schema_candidates
            agg.rejected_count = (agg.rejected_count or 0) + v.total_rejected
            for tr in v.rejected:
                issue_stats.add_rejected(tr)
            for tr in v.quarantined:
                issue_stats.add_quarantined(tr)
        if commit_live_callback is not None and v.accepted:
            c_ok, c_errs = commit_live_callback(v.accepted)
            total_committed += c_ok
            commit_errors.extend(c_errs)

    if flush_deferred:
        flushed_rej = gate.flush_deferred()
        if retain_accepted:
            agg.rejected.extend(flushed_rej)
        else:
            assert issue_stats is not None
            agg.rejected_count = (agg.rejected_count or 0) + len(flushed_rej)
            for tr in flushed_rej:
                issue_stats.add_rejected(tr)
    else:
        still_deferred = gate.store.counts().get("deferred", 0)
        if retain_accepted:
            for idx_d in range(still_deferred):
                agg.deferred.append(
                    TriagedRecord(
                        record=DeltaRecord(record_id=f"deferred_{idx_d + 1}", kind="entity", type_name="deferred"),
                        disposition=TriageDisposition.DEFER,
                        reason_code="missing_dependency",
                        detail="Parked awaiting missing dependencies.",
                    )
                )
        else:
            agg.deferred_count = still_deferred
    agg.deferred_from_input_count = len(input_deferred_hashes)

    min_plays_rej = gate.check_plays_lower_bounds()
    if min_plays_rej:
        if retain_accepted:
            bad_ids = {t.record.record_id for t in min_plays_rej}
            agg.accepted = [t for t in agg.accepted if t.record.record_id not in bad_ids]
            agg.rejected.extend(min_plays_rej)
        else:
            assert issue_stats is not None
            agg.accepted_count = max(0, (agg.accepted_count or 0) - len(min_plays_rej))
            agg.rejected_count = (agg.rejected_count or 0) + len(min_plays_rej)
            for tr in min_plays_rej:
                issue_stats.add_rejected(tr)

    elapsed_ms = (time.perf_counter() - t_start) * 1000.0
    proposals = gate.list_schema_gap_proposals(min_occurrences=min_gap_occurrences)
    top_deps = gate.top_blocking_dependencies(limit=20)
    exported: dict[str, str] = {}
    if export_dir is not None:
        exported = {k: str(v) for k, v in gate.export_triage(export_dir, min_gap_occurrences=min_gap_occurrences).items()}

    agg.stats = {
        "batches_processed": batches_processed,
        "input_records": total_input,
        "db_neighbors_fetched": total_neighbors,
        "elapsed_ms": round(elapsed_ms, 2),
        "edges_per_sec": round((total_input / max(elapsed_ms / 1000.0, 1e-6)), 1),
        "store_counts": gate.store.counts(),
        "read_only": bool(read_only),
    }
    if all_mus_errors:
        agg.stats["mus_errors"] = all_mus_errors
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
        issue_stats=issue_stats,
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
