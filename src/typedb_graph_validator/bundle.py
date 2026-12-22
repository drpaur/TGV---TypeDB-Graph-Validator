"""Policy Bundle loader and live TypeDB 3.x schema-catalog verification for TGV."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_SCHEMA_GAP_POLICY: dict[str, bool] = {
    "classify_unknown_enum_as_gap": True,
    "classify_missing_owns_as_gap": True,
    "classify_missing_plays_as_gap": True,
    "classify_card_upper_as_gap": True,
    "classify_unknown_type_as_gap": False,
    "classify_unknown_attr_as_gap": False,
}


@dataclass
class PolicyBundle:
    """Versioned, ``schema_hash``-pinned bundle emitted by ``typedb-schema-validator`` (TSV)."""

    bundle_version: str
    schema_hash: str
    types: dict[str, dict[str, Any]]
    effective_owns: dict[str, dict[str, dict[str, Any]]]
    effective_roles: dict[str, dict[str, dict[str, Any]]]
    role_ancestors: dict[str, dict[str, list[str]]]
    key_attrs: dict[str, list[str]]
    rbox_rules: dict[str, Any] = field(default_factory=dict)
    attribute_projection: dict[str, list[str]] = field(default_factory=dict)
    schema_gap_policy: dict[str, bool] = field(default_factory=lambda: dict(DEFAULT_SCHEMA_GAP_POLICY))
    effective_plays_max_cards: dict[str, dict[str, int]] = field(default_factory=dict)
    effective_plays_min_cards: dict[str, dict[str, int]] = field(default_factory=dict)
    role_ancestor_groups: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    owl_import_guards: dict[str, Any] = field(default_factory=dict)
    owl_import_guards_unresolved: list[str] = field(default_factory=list)
    bundle_warnings: list[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        self._intersect_inherited_cardinalities()

    def _intersect_inherited_cardinalities(self) -> None:
        """Enforce TypeDB 3.14 inherited ``@card`` intersection across ``owns``, ``relates``, and ``plays``.

        TypeDB 3.14 disables commit-time narrowing checks, so a subtype may declare a wider
        ``@card`` at schema commit time, but at data commit time TypeDB checks all inherited
        and subtype constraints simultaneously (``min = max(lo_i)``, ``max = min(hi_i)``).
        """
        # 1. owns: intersect (min_card, max_card) across all ancestors in types[t]['ancestors']
        for tname, owns_map in self.effective_owns.items():
            ancs = (self.types.get(tname) or {}).get("ancestors") or [tname]
            for attr, meta in owns_map.items():
                lo = int(meta.get("min_card", 0))
                hi = int(meta["max_card"]) if meta.get("max_card") is not None else None
                for anc in ancs:
                    if anc == tname:
                        continue
                    ameta = (self.effective_owns.get(anc) or {}).get(attr)
                    if not ameta:
                        continue
                    alo = int(ameta.get("min_card", 0))
                    ahi = int(ameta["max_card"]) if ameta.get("max_card") is not None else None
                    lo = max(lo, alo)
                    if ahi is not None:
                        hi = ahi if hi is None else min(hi, ahi)
                if meta.get("key"):
                    lo = max(lo, 1)
                    hi = 1 if hi is None else min(hi, 1)
                meta["min_card"] = lo
                meta["max_card"] = hi
                meta["card"] = f"{lo}..{'' if hi is None else hi}"

        # 2. relates: intersect unshared ancestor bounds (and always cap max_card across siblings)
        for rel_name, rmap in self.effective_roles.items():
            ancs = (self.types.get(rel_name) or {}).get("ancestors") or [rel_name]
            r_anc_map = self.role_ancestors.get(rel_name) or {}
            anc_role_share: dict[tuple[str, str], int] = {}
            anc_group_members: dict[tuple[str, str], list[str]] = {}
            role_anc_refs: dict[str, list[tuple[str, str]]] = {}
            for role in rmap:
                ar_list = r_anc_map.get(role) or [role]
                refs: list[tuple[str, str]] = []
                for anc in ancs:
                    if anc == rel_name:
                        continue
                    anc_rmap = self.effective_roles.get(anc) or {}
                    for ar in ar_list:
                        if ar in anc_rmap:
                            refs.append((anc, ar))
                            anc_role_share[(anc, ar)] = anc_role_share.get((anc, ar), 0) + 1
                            members = anc_group_members.setdefault((anc, ar), [])
                            if role not in members:
                                members.append(role)
                            break
                role_anc_refs[role] = refs
            if rel_name not in self.role_ancestor_groups:
                derived_groups: list[dict[str, Any]] = []
                for (anc, ar), members in sorted(anc_group_members.items()):
                    if len(members) >= 2:
                        ameta = self.effective_roles[anc][ar]
                        derived_groups.append(
                            {
                                "ancestor_rel": anc,
                                "ancestor_role": ar,
                                "min_card": int(ameta.get("min_card", 0)),
                                "max_card": int(ameta["max_card"]) if ameta.get("max_card") is not None else None,
                                "roles": sorted(members),
                            }
                        )
                if derived_groups:
                    self.role_ancestor_groups[rel_name] = derived_groups
            for role, rmeta in rmap.items():
                lo = int(rmeta.get("min_card", 0))
                hi = int(rmeta["max_card"]) if rmeta.get("max_card") is not None else None
                for anc, ar in role_anc_refs[role]:
                    ameta = self.effective_roles[anc][ar]
                    alo = int(ameta.get("min_card", 0))
                    ahi = int(ameta["max_card"]) if ameta.get("max_card") is not None else None
                    if anc_role_share.get((anc, ar), 0) <= 1:
                        lo = max(lo, alo)
                    if ahi is not None:
                        hi = ahi if hi is None else min(hi, ahi)
                rmeta["min_card"] = lo
                rmeta["max_card"] = hi

        # 3. plays upper bounds: intersect min(hi) across player ancestors & relation:role ancestors
        for ptype in list(self.effective_plays_max_cards.keys()):
            ancs = (self.types.get(ptype) or {}).get("ancestors") or [ptype]
            cur_map = self.effective_plays_max_cards[ptype]
            for rr in list(cur_map.keys()):
                if ":" not in rr:
                    continue
                rel_name, role_name = rr.split(":", 1)
                rel_ancs = (self.types.get(rel_name) or {}).get("ancestors") or [rel_name]
                ar_list = (self.role_ancestors.get(rel_name) or {}).get(role_name) or [role_name]
                best_hi = int(cur_map[rr])
                for pa in ancs:
                    pmap = self.effective_plays_max_cards.get(pa) or {}
                    for ra in rel_ancs:
                        for ro in ar_list:
                            key = f"{ra}:{ro}"
                            if key in pmap:
                                best_hi = min(best_hi, int(pmap[key]))
                cur_map[rr] = best_hi

        # 4. plays lower bounds: intersect max(lo) across player ancestors & relation:role ancestors
        for ptype in list(self.effective_plays_min_cards.keys()):
            ancs = (self.types.get(ptype) or {}).get("ancestors") or [ptype]
            cur_map = self.effective_plays_min_cards[ptype]
            for rr in list(cur_map.keys()):
                if ":" not in rr:
                    continue
                rel_name, role_name = rr.split(":", 1)
                rel_ancs = (self.types.get(rel_name) or {}).get("ancestors") or [rel_name]
                ar_list = (self.role_ancestors.get(rel_name) or {}).get(role_name) or [role_name]
                best_lo = int(cur_map[rr])
                for pa in ancs:
                    pmap = self.effective_plays_min_cards.get(pa) or {}
                    for ra in rel_ancs:
                        for ro in ar_list:
                            key = f"{ra}:{ro}"
                            if key in pmap:
                                best_lo = max(best_lo, int(pmap[key]))
                if best_lo >= 1:
                    cur_map[rr] = best_lo
                else:
                    del cur_map[rr]
            if not cur_map:
                del self.effective_plays_min_cards[ptype]

    @property
    def has_cross_edge_asp_rules(self) -> bool:
        """True if Tier 2 Multi-Shot Clingo solving is required for any configured RBox rule."""
        og = self.owl_import_guards or self.rbox_rules.get("owl_import_guards") or {}
        return bool(
            self.rbox_rules.get("asymmetric_relations")
            or self.rbox_rules.get("mutually_exclusive_relations")
            or (self.rbox_rules.get("asp_rules") or "").strip()
            or og.get("inverse_relation_pairs")
            or og.get("quantified_relations")
            or og.get("property_chains")
            or og.get("disjoint_pairs")
            or og.get("never_in_taxon_relation")
            or og.get("equivalent_definitions")
        )

    def verify_schema_hash(self, other_hash: str) -> None:
        """Raise ``ValueError`` if runtime schema fingerprint drifts from this bundle."""
        if other_hash != self.schema_hash:
            raise ValueError(
                f"Schema hash mismatch: policy bundle targets {self.schema_hash[:12]}, "
                f"but caller reports {other_hash[:12]}. Re-export the policy bundle with TSV."
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "bundle_version": self.bundle_version,
            "schema_hash": self.schema_hash,
            "types": self.types,
            "effective_owns": self.effective_owns,
            "effective_roles": self.effective_roles,
            "role_ancestors": self.role_ancestors,
            "key_attrs": self.key_attrs,
            "rbox_rules": self.rbox_rules,
            "attribute_projection": self.attribute_projection,
            "schema_gap_policy": self.schema_gap_policy,
            "effective_plays_max_cards": self.effective_plays_max_cards,
            "effective_plays_min_cards": self.effective_plays_min_cards,
            "role_ancestor_groups": self.role_ancestor_groups,
            "owl_import_guards": self.owl_import_guards,
            "owl_import_guards_unresolved": self.owl_import_guards_unresolved,
            "bundle_warnings": self.bundle_warnings,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PolicyBundle:
        if not isinstance(data, dict) or "schema_hash" not in data:
            raise ValueError("Invalid PolicyBundle payload: missing 'schema_hash'.")
        policy = dict(DEFAULT_SCHEMA_GAP_POLICY)
        policy.update({k: bool(v) for k, v in (data.get("schema_gap_policy") or {}).items()})
        raw_pmc = data.get("effective_plays_max_cards") or {}
        plays_max_cards: dict[str, dict[str, int]] = {
            str(pt): {str(rr): int(hi) for rr, hi in (rr_map or {}).items()}
            for pt, rr_map in raw_pmc.items()
        }
        raw_pmin = data.get("effective_plays_min_cards") or {}
        plays_min_cards: dict[str, dict[str, int]] = {
            str(pt): {str(rr): int(lo) for rr, lo in (rr_map or {}).items() if int(lo) >= 1}
            for pt, rr_map in raw_pmin.items()
        }
        raw_rag = data.get("role_ancestor_groups") or {}
        role_ancestor_groups: dict[str, list[dict[str, Any]]] = {
            str(rel_k): [
                {
                    "ancestor_rel": str(g["ancestor_rel"]),
                    "ancestor_role": str(g["ancestor_role"]),
                    "min_card": int(g.get("min_card", 0)),
                    "max_card": int(g["max_card"]) if g.get("max_card") is not None else None,
                    "roles": sorted(str(r) for r in (g.get("roles") or [])),
                }
                for g in (glist or [])
                if isinstance(g, dict)
            ]
            for rel_k, glist in raw_rag.items()
        }
        return cls(
            bundle_version=str(data.get("bundle_version", "1.0")),
            schema_hash=str(data["schema_hash"]),
            types=dict(data.get("types") or {}),
            effective_owns=dict(data.get("effective_owns") or {}),
            effective_roles=dict(data.get("effective_roles") or {}),
            role_ancestors=dict(data.get("role_ancestors") or {}),
            key_attrs=dict(data.get("key_attrs") or {}),
            rbox_rules=dict(data.get("rbox_rules") or {}),
            attribute_projection=dict(data.get("attribute_projection") or {}),
            schema_gap_policy=policy,
            effective_plays_max_cards=plays_max_cards,
            effective_plays_min_cards=plays_min_cards,
            role_ancestor_groups=role_ancestor_groups,
            owl_import_guards=dict(data.get("owl_import_guards") or {}),
            owl_import_guards_unresolved=list(data.get("owl_import_guards_unresolved") or []),
            bundle_warnings=list(data.get("bundle_warnings") or []),
        )


def save_policy_bundle(bundle: PolicyBundle, path: str | Path) -> Path:
    """Serialize a ``PolicyBundle`` to JSON."""
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(bundle.to_dict(), indent=2, sort_keys=False), encoding="utf-8")
    return p


def load_policy_bundle(path: str | Path) -> PolicyBundle:
    """Load a ``PolicyBundle`` emitted by TSV from JSON."""
    p = Path(path)
    if not p.exists():
        raise ValueError(f"Policy bundle file does not exist: {p}")
    data = json.loads(p.read_text(encoding="utf-8"))
    return PolicyBundle.from_dict(data)


def verify_live_typedb_schema(driver: Any, database: str, bundle: PolicyBundle) -> list[str]:
    """Check the live TypeDB 3.x type catalog against ``bundle.types``.

    Returns a sorted list of missing type labels (empty list means every expected
    entity, relation, and attribute type exists in the live database).
    """
    from typedb.driver import TransactionType  # type: ignore[import-untyped]

    live_types: set[str] = set()
    with driver.transaction(database, TransactionType.READ) as tx:
        for base_kind in ("entity", "relation", "attribute"):
            ans = tx.query(f"match {base_kind} $t; select $t;").resolve()
            if not ans.is_concept_rows():
                continue
            for row in ans.as_concept_rows():
                c = row.get("t")
                if c is not None and c.is_type():
                    lbl = c.get_label()
                    if lbl not in ("entity", "relation", "attribute"):
                        live_types.add(lbl)
    return sorted(t for t in bundle.types if t not in live_types)
