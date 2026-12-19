"""Self-contained TypeDB 3.x rule-scoped neighborhood fetchers & live committer for TGV."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any, Protocol

from typedb_graph_validator.bundle import PolicyBundle
from typedb_graph_validator.models import DeltaRecord, TriagedRecord


def _escape_tql_str(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"')


def format_tql_literal(val: Any, value_type: str | None) -> str:
    """Format a Python attribute value as a TypeQL 3 literal with zero external dependencies."""
    vt = (value_type or "").lower()
    if vt == "boolean" or isinstance(val, bool):
        return "true" if bool(val) else "false"
    if vt in ("integer", "long"):
        return str(int(val))
    if vt == "double":
        return repr(float(val))
    if vt in ("datetime", "datetime-tz", "date"):
        if isinstance(val, datetime):
            return val.isoformat()
        if isinstance(val, date):
            return val.isoformat()
        return str(val).strip()
    if isinstance(val, (int, float)) and not vt:
        return str(val)
    return f'"{_escape_tql_str(str(val))}"'


class NeighborhoodFetcher(Protocol):
    """Fetches only rule-scoped existing DB neighbors and resolves existing entity/relation keys."""

    def check_existing_keys(self, keys: set[str]) -> dict[str, str]: ...
    def fetch_rule_neighbors(self, bundle: PolicyBundle, records: list[DeltaRecord]) -> list[DeltaRecord]: ...
    def record_committed(self, records: list[DeltaRecord]) -> None: ...


class InMemoryNeighborhoodFetcher:
    """Fast O(1) indexed in-memory DB simulation for unit tests, dry-runs, and offline batch gates."""

    def __init__(self, initial_records: list[DeltaRecord] | None = None) -> None:
        self._entities_by_key: dict[str, DeltaRecord] = {}
        self._rels_by_id: dict[str, DeltaRecord] = {}
        self._rels_by_pair: dict[tuple[str, str, str, str, str], list[DeltaRecord]] = defaultdict(list)
        if initial_records:
            self.record_committed(initial_records)

    def check_existing_keys(self, keys: set[str]) -> dict[str, str]:
        return {k: self._entities_by_key[k].type_name for k in keys if k in self._entities_by_key}

    def record_committed(self, records: list[DeltaRecord]) -> None:
        for rec in records:
            if rec.kind == "entity" and rec.key_value:
                self._entities_by_key[rec.key_value] = rec
            elif rec.kind == "relation":
                self._rels_by_id[rec.record_id] = rec
                if rec.key_value:
                    self._entities_by_key[rec.key_value] = rec
                role_names = sorted(rec.roles.keys())
                for i in range(len(role_names)):
                    r1 = role_names[i]
                    for j in range(len(role_names)):
                        r2 = role_names[j]
                        if r1 == r2:
                            continue
                        for p1 in rec.roles[r1]:
                            for p2 in rec.roles[r2]:
                                self._rels_by_pair[(rec.type_name, r1, p1, r2, p2)].append(rec)

    def fetch_rule_neighbors(self, bundle: PolicyBundle, records: list[DeltaRecord]) -> list[DeltaRecord]:
        if not records:
            return []
        found: dict[str, DeltaRecord] = {}
        asym_rules = bundle.rbox_rules.get("asymmetric_relations") or []
        mutex_rules = bundle.rbox_rules.get("mutually_exclusive_relations") or []
        if not asym_rules and not mutex_rules:
            return []

        def _concrete_subtypes(rel_root: str) -> list[str]:
            return [
                tname
                for tname, info in bundle.types.items()
                if info.get("kind") == "relation"
                and not info.get("abstract", False)
                and rel_root in (info.get("ancestors") or [])
            ]

        asym_by_rel: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for rule in asym_rules:
            for crel in _concrete_subtypes(str(rule["relation"])):
                asym_by_rel[crel].append(rule)

        mutex_by_rel: dict[str, list[tuple[dict[str, Any], bool]]] = defaultdict(list)
        for rule in mutex_rules:
            for crel in _concrete_subtypes(str(rule["rel_a"])):
                mutex_by_rel[crel].append((rule, True))
            for crel in _concrete_subtypes(str(rule["rel_b"])):
                mutex_by_rel[crel].append((rule, False))

        for rec in records:
            if rec.kind != "relation":
                continue
            for rule in asym_by_rel.get(rec.type_name, []):
                r1, r2 = str(rule["roles"][0]), str(rule["roles"][1])
                for p1 in rec.roles.get(r1, []):
                    for p2 in rec.roles.get(r2, []):
                        for other_rel in _concrete_subtypes(str(rule["relation"])):
                            for hit in self._rels_by_pair.get((other_rel, r1, p2, r2, p1), []):
                                found[hit.record_id] = hit
            for rule, is_a in mutex_by_rel.get(rec.type_name, []):
                pairs = rule.get("match_roles") or []
                if len(pairs) < 2:
                    continue
                (ra1, rb1), (ra2, rb2) = pairs[0], pairs[1]
                my_r1, oth_r1 = (ra1, rb1) if is_a else (rb1, ra1)
                my_r2, oth_r2 = (ra2, rb2) if is_a else (rb2, ra2)
                other_root = str(rule["rel_b"] if is_a else rule["rel_a"])
                for p1 in rec.roles.get(my_r1, []):
                    for p2 in rec.roles.get(my_r2, []):
                        for other_rel in _concrete_subtypes(other_root):
                            for hit in self._rels_by_pair.get((other_rel, oth_r1, p1, oth_r2, p2), []):
                                found[hit.record_id] = hit

        return list(found.values())


def _find_key_attr(bundle: PolicyBundle, type_name: str) -> str | None:
    keys = bundle.key_attrs.get(type_name) or []
    return keys[0] if keys else None


class TypeDBNeighborhoodFetcher:
    """Exact-key, pair-scoped TypeDB 3.x neighborhood fetcher (avoids supernode/hub expansion)."""

    def __init__(self, driver: Any, database: str, bundle: PolicyBundle, *, chunk_size: int = 100) -> None:
        self.driver = driver
        self.database = database
        self.bundle = bundle
        self.chunk_size = max(1, int(chunk_size))

    def _run_read(self, query: str) -> list[dict[str, Any]]:
        from typedb.driver import TransactionType  # type: ignore[import-untyped]

        with self.driver.transaction(self.database, TransactionType.READ) as tx:
            ans = tx.query(query).resolve()
            if not ans.is_concept_rows():
                return []
            rows: list[dict[str, Any]] = []
            for row in ans.as_concept_rows():
                entry: dict[str, Any] = {}
                for col in row.column_names():
                    c = row.get(col)
                    if c is None:
                        continue
                    if c.is_attribute():
                        entry[col] = c.get_value()
                    elif c.is_entity() or c.is_relation():
                        entry[col] = c.get_type().get_label()
                rows.append(entry)
            return rows

    def check_existing_keys(self, keys: set[str]) -> dict[str, str]:
        if not keys:
            return {}
        found: dict[str, str] = {}
        key_list = sorted(keys)
        by_key_attr: dict[str, list[str]] = defaultdict(list)
        for tname, klist in sorted(self.bundle.key_attrs.items()):
            info = self.bundle.types.get(tname, {})
            if info.get("abstract", False) or not klist:
                continue
            by_key_attr[klist[0]].append(tname)

        for kattr, _tnames in sorted(by_key_attr.items()):
            for i in range(0, len(key_list), self.chunk_size):
                chunk = key_list[i : i + self.chunk_size]
                rem = [k for k in chunk if k not in found]
                if not rem:
                    continue
                if len(rem) == 1:
                    pred = f'$k == "{_escape_tql_str(rem[0])}";'
                else:
                    pred = " or ".join(f'{{ $k == "{_escape_tql_str(v)}"; }}' for v in rem) + ";"
                query = f"match\n  $x has {kattr} $k;\n  {pred}\nselect $x, $k;"
                for row in self._run_read(query):
                    if "k" in row and "x" in row:
                        found[str(row["k"])] = str(row["x"])
        return found

    def _query_pair_relations(
        self,
        rel_type: str,
        r1: str,
        p1: str,
        r2: str,
        p2: str,
        key_attr_p1: str,
        key_attr_p2: str,
        rel_key_attr: str | None,
        context_attrs: list[str],
    ) -> list[DeltaRecord]:
        select_vars = ["$rel"]
        extra_match: list[str] = []
        if rel_key_attr:
            extra_match.append(f"  $rel has {rel_key_attr} $rk;")
            select_vars.append("$rk")
        ctx_vars: list[tuple[str, str]] = []
        for idx_c, cattr in enumerate(context_attrs):
            if cattr in (self.bundle.effective_owns.get(rel_type) or {}):
                v = f"$c{idx_c}"
                extra_match.append(f"  $rel has {cattr} {v};")
                select_vars.append(v)
                ctx_vars.append((cattr, v[1:]))

        q = (
            "match\n"
            f'  $p1 has {key_attr_p1} "{_escape_tql_str(p1)}";\n'
            f'  $p2 has {key_attr_p2} "{_escape_tql_str(p2)}";\n'
            f"  $rel isa {rel_type}, links ({r1}: $p1, {r2}: $p2);\n"
            + ("\n".join(extra_match) + "\n" if extra_match else "")
            + f"select {', '.join(select_vars)};"
        )
        rows = self._run_read(q)
        out: list[DeltaRecord] = []
        for i_r, row in enumerate(rows):
            rk_val = str(row["rk"]) if "rk" in row else f"db:{rel_type}:{r1}={p1}:{r2}={p2}:{i_r}"
            attrs: dict[str, list[Any]] = {}
            if rel_key_attr and "rk" in row:
                attrs[rel_key_attr] = [row["rk"]]
            for cattr, vname in ctx_vars:
                if vname in row:
                    attrs[cattr] = [row[vname]]
            out.append(
                DeltaRecord(
                    record_id=rk_val,
                    kind="relation",
                    type_name=str(row.get("rel", rel_type)),
                    key_value=str(row["rk"]) if "rk" in row else None,
                    attributes=attrs,
                    roles={r1: [p1], r2: [p2]},
                )
            )
        return out

    def fetch_rule_neighbors(self, bundle: PolicyBundle, records: list[DeltaRecord]) -> list[DeltaRecord]:
        if not records:
            return []
        asym_rules = bundle.rbox_rules.get("asymmetric_relations") or []
        mutex_rules = bundle.rbox_rules.get("mutually_exclusive_relations") or []
        if not asym_rules and not mutex_rules:
            return []

        def _concrete_subtypes(rel_root: str) -> list[str]:
            return [
                tname
                for tname, info in bundle.types.items()
                if info.get("kind") == "relation"
                and not info.get("abstract", False)
                and rel_root in (info.get("ancestors") or [])
            ]

        def _key_for_player(rel_name: str, role_name: str, explicit_ptype: str | None) -> str | None:
            if explicit_ptype:
                k = _find_key_attr(bundle, explicit_ptype)
                if k:
                    return k
            allowed = (bundle.effective_roles.get(rel_name, {}).get(role_name, {}) or {}).get("allowed_players") or []
            for p in allowed:
                k = _find_key_attr(bundle, p)
                if k:
                    return k
            return None

        found: dict[str, DeltaRecord] = {}
        seen_queries: set[tuple[str, str, str, str, str]] = set()

        for rec in records:
            if rec.kind != "relation":
                continue
            for rule in asym_rules:
                if str(rule["relation"]) not in (bundle.types.get(rec.type_name, {}).get("ancestors") or []):
                    continue
                r1, r2 = str(rule["roles"][0]), str(rule["roles"][1])
                for p1 in rec.roles.get(r1, []):
                    for p2 in rec.roles.get(r2, []):
                        for other_rel in _concrete_subtypes(str(rule["relation"])):
                            sig = (other_rel, r1, p2, r2, p1)
                            if sig in seen_queries:
                                continue
                            seen_queries.add(sig)
                            kp1 = _key_for_player(other_rel, r1, rec.player_types.get(p2))
                            kp2 = _key_for_player(other_rel, r2, rec.player_types.get(p1))
                            if not kp1 or not kp2:
                                continue
                            for hit in self._query_pair_relations(
                                other_rel, r1, p2, r2, p1, kp1, kp2, _find_key_attr(bundle, other_rel), []
                            ):
                                found[hit.record_id] = hit

            for rule in mutex_rules:
                ancs = bundle.types.get(rec.type_name, {}).get("ancestors") or []
                directions: list[bool] = []
                if str(rule["rel_a"]) in ancs:
                    directions.append(True)
                if str(rule["rel_b"]) in ancs:
                    directions.append(False)
                if not directions:
                    continue
                pairs = rule.get("match_roles") or []
                if len(pairs) < 2:
                    continue
                (ra1, rb1), (ra2, rb2) = pairs[0], pairs[1]
                ctx_attrs = [str(a) for a in (rule.get("context_attrs") or [])]
                for is_a in directions:
                    my_r1, oth_r1 = (ra1, rb1) if is_a else (rb1, ra1)
                    my_r2, oth_r2 = (ra2, rb2) if is_a else (rb2, ra2)
                    other_root = str(rule["rel_b"] if is_a else rule["rel_a"])
                    for p1 in rec.roles.get(my_r1, []):
                        for p2 in rec.roles.get(my_r2, []):
                            for other_rel in _concrete_subtypes(other_root):
                                sig = (other_rel, oth_r1, p1, oth_r2, p2)
                                if sig in seen_queries:
                                    continue
                                seen_queries.add(sig)
                                kp1 = _key_for_player(other_rel, oth_r1, rec.player_types.get(p1))
                                kp2 = _key_for_player(other_rel, oth_r2, rec.player_types.get(p2))
                                if not kp1 or not kp2:
                                    continue
                                for hit in self._query_pair_relations(
                                    other_rel, oth_r1, p1, oth_r2, p2, kp1, kp2, _find_key_attr(bundle, other_rel), ctx_attrs
                                ):
                                    found[hit.record_id] = hit

        return list(found.values())

    def record_committed(self, records: list[DeltaRecord]) -> None:
        return None


def commit_accepted_to_typedb(
    driver: Any,
    database: str,
    bundle: PolicyBundle,
    accepted: list[TriagedRecord],
) -> tuple[int, list[tuple[str, str]]]:
    """Commit accepted ``TriagedRecord`` entities (first) and relations (second) to TypeDB 3.x."""
    from typedb.driver import TransactionType  # type: ignore[import-untyped]

    ents = [t.record for t in accepted if t.record.kind == "entity"]
    rels = [t.record for t in accepted if t.record.kind == "relation"]
    committed = 0
    errors: list[tuple[str, str]] = []

    known_type_by_key: dict[str, str] = {}
    for rec in ents:
        if rec.key_value:
            known_type_by_key[rec.key_value] = rec.type_name

    missing_for_lookup: set[str] = set()
    for rec in rels:
        for pkeys in rec.roles.values():
            for pk in pkeys:
                if pk not in known_type_by_key and pk not in rec.player_types:
                    missing_for_lookup.add(pk)
    if missing_for_lookup:
        helper = TypeDBNeighborhoodFetcher(driver, database, bundle)
        known_type_by_key.update(helper.check_existing_keys(missing_for_lookup))

    def _build_has_clauses(type_name: str, attrs: dict[str, list[Any]]) -> list[str]:
        owns_map = bundle.effective_owns.get(type_name, {})
        clauses: list[str] = []
        for attr, vals in sorted(attrs.items()):
            vt = (owns_map.get(attr) or {}).get("value_type") or (bundle.types.get(attr) or {}).get("value_type")
            for v in vals:
                clauses.append(f"has {attr} {format_tql_literal(v, vt)}")
        return clauses

    for rec in ents:
        clauses = _build_has_clauses(rec.type_name, rec.attributes)
        head = f"$x isa {rec.type_name}"
        stmt = ", ".join([head] + clauses) + ";"
        q = f"insert\n  {stmt}"
        try:
            with driver.transaction(database, TransactionType.WRITE) as tx:
                tx.query(q).resolve()
                tx.commit()
            committed += 1
        except Exception as exc:  # noqa: BLE001
            errors.append((rec.record_id, f"{type(exc).__name__}: {exc}"))

    for rec in rels:
        match_lines: list[str] = []
        role_parts: list[str] = []
        p_vars: dict[str, str] = {}
        ok = True
        for role, pkeys in sorted(rec.roles.items()):
            for pk in pkeys:
                if pk not in p_vars:
                    ptype = rec.player_types.get(pk) or known_type_by_key.get(pk)
                    kattr = _find_key_attr(bundle, ptype) if ptype else None
                    if not ptype or not kattr:
                        errors.append((rec.record_id, f"Cannot resolve key attribute for player {pk!r} (type={ptype!r})."))
                        ok = False
                        break
                    v = f"$p{len(p_vars) + 1}"
                    p_vars[pk] = v
                    match_lines.append(f'  {v} isa {ptype}, has {kattr} "{_escape_tql_str(pk)}";')
                role_parts.append(f"{role}: {p_vars[pk]}")
            if not ok:
                break
        if not ok:
            continue
        clauses = _build_has_clauses(rec.type_name, rec.attributes)
        rel_head = f"({', '.join(role_parts)}) isa {rec.type_name}"
        stmt = ", ".join([rel_head] + clauses) + ";"
        q = "match\n" + "\n".join(match_lines) + "\ninsert\n  " + stmt
        try:
            with driver.transaction(database, TransactionType.WRITE) as tx:
                tx.query(q).resolve()
                tx.commit()
            committed += 1
        except Exception as exc:  # noqa: BLE001
            errors.append((rec.record_id, f"{type(exc).__name__}: {exc}"))

    return committed, errors
