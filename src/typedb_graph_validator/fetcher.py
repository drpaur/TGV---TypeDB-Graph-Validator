"""Self-contained TypeDB 3.x batched disjunctive READ fetcher & batched idempotent PUT committer."""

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
        if isinstance(val, (datetime, date)):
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
    """Fast O(1) indexed in-memory DB neighbor lookup for single-process & shard workers.

    Only retains full ``DeltaRecord`` objects for relation types referenced by active
    cross-edge rules (when ``rule_rel_types`` is set), avoiding unbounded RAM growth
    on non-rule bulk relations.
    """

    def __init__(
        self,
        initial_records: list[DeltaRecord] | None = None,
        *,
        rule_rel_types: set[str] | None = None,
    ) -> None:
        self._key_types: dict[str, str] = {}
        self._rule_rel_types: set[str] | None = set(rule_rel_types) if rule_rel_types is not None else None
        self._rels_by_id: dict[str, DeltaRecord] = {}
        self._rels_by_pair: dict[tuple[str, str, str, str, str], list[DeltaRecord]] = defaultdict(list)
        if initial_records:
            self.record_committed(initial_records)

    def set_rule_rel_types(self, rel_types: set[str]) -> None:
        self._rule_rel_types = set(rel_types)

    def check_existing_keys(self, keys: set[str]) -> dict[str, str]:
        return {k: self._key_types[k] for k in keys if k in self._key_types}

    def record_committed(self, records: list[DeltaRecord]) -> None:
        for rec in records:
            if rec.key_value:
                self._key_types[rec.key_value] = rec.type_name
            if rec.kind == "relation":
                if self._rule_rel_types is not None and rec.type_name not in self._rule_rel_types:
                    continue
                self._rels_by_id[rec.record_id] = rec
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
    """Batched disjunctive pair-scoped TypeDB 3.x neighborhood fetcher (avoids hub expansion & N+1 round-trips)."""

    def __init__(
        self,
        driver: Any,
        database: str,
        bundle: PolicyBundle,
        *,
        chunk_size: int = 100,
        pair_chunk_size: int = 50,
    ) -> None:
        self.driver = driver
        self.database = database
        self.bundle = bundle
        self.chunk_size = max(1, int(chunk_size))
        self.pair_chunk_size = max(1, int(pair_chunk_size))
        self.read_tx_count: int = 0

    def _run_read(self, query: str) -> list[dict[str, Any]]:
        from typedb.driver import TransactionType  # type: ignore[import-untyped]

        self.read_tx_count += 1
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

    def _query_pair_batch(
        self,
        rel_type: str,
        r1: str,
        r2: str,
        key_attr_p1: str,
        key_attr_p2: str,
        rel_key_attr: str | None,
        context_attrs: tuple[str, ...],
        pairs: list[tuple[str, str]],
    ) -> list[DeltaRecord]:
        if not pairs:
            return []
        select_vars = ["$rel", "$k1", "$k2"]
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

        if len(pairs) == 1:
            p1, p2 = pairs[0]
            pair_pred = f'  $k1 == "{_escape_tql_str(p1)}";\n  $k2 == "{_escape_tql_str(p2)}";'
        else:
            branches = [
                f'{{ $k1 == "{_escape_tql_str(p1)}"; $k2 == "{_escape_tql_str(p2)}"; }}'
                for p1, p2 in pairs
            ]
            pair_pred = "  " + " or ".join(branches) + ";"

        q = (
            "match\n"
            f"  $p1 has {key_attr_p1} $k1;\n"
            f"  $p2 has {key_attr_p2} $k2;\n"
            f"{pair_pred}\n"
            f"  $rel isa {rel_type}, links ({r1}: $p1, {r2}: $p2);\n"
            + ("\n".join(extra_match) + "\n" if extra_match else "")
            + f"select {', '.join(select_vars)};"
        )
        rows = self._run_read(q)
        out: list[DeltaRecord] = []
        for i_r, row in enumerate(rows):
            p1_v = str(row.get("k1", ""))
            p2_v = str(row.get("k2", ""))
            rk_val = str(row["rk"]) if "rk" in row else f"db:{rel_type}:{r1}={p1_v}:{r2}={p2_v}:{i_r}"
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
                    roles={r1: [p1_v], r2: [p2_v]},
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

        # Group all pair probes by query shape so each chunk runs in ONE disjunctive READ tx
        grouped: dict[tuple[str, str, str, str, str, str | None, tuple[str, ...]], list[tuple[str, str]]] = defaultdict(list)
        seen_sigs: set[tuple[str, str, str, str, str]] = set()

        for rec in records:
            if rec.kind != "relation":
                continue
            ancs = bundle.types.get(rec.type_name, {}).get("ancestors") or []
            for rule in asym_rules:
                if str(rule["relation"]) not in ancs:
                    continue
                r1, r2 = str(rule["roles"][0]), str(rule["roles"][1])
                for p1 in rec.roles.get(r1, []):
                    for p2 in rec.roles.get(r2, []):
                        for other_rel in _concrete_subtypes(str(rule["relation"])):
                            sig = (other_rel, r1, p2, r2, p1)
                            if sig in seen_sigs:
                                continue
                            seen_sigs.add(sig)
                            kp1 = _key_for_player(other_rel, r1, rec.player_types.get(p2))
                            kp2 = _key_for_player(other_rel, r2, rec.player_types.get(p1))
                            if not kp1 or not kp2:
                                continue
                            gkey = (other_rel, r1, r2, kp1, kp2, _find_key_attr(bundle, other_rel), ())
                            grouped[gkey].append((p2, p1))

            for rule in mutex_rules:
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
                ctx_attrs = tuple(sorted(str(a) for a in (rule.get("context_attrs") or [])))
                for is_a in directions:
                    my_r1, oth_r1 = (ra1, rb1) if is_a else (rb1, ra1)
                    my_r2, oth_r2 = (ra2, rb2) if is_a else (rb2, ra2)
                    other_root = str(rule["rel_b"] if is_a else rule["rel_a"])
                    for p1 in rec.roles.get(my_r1, []):
                        for p2 in rec.roles.get(my_r2, []):
                            for other_rel in _concrete_subtypes(other_root):
                                sig = (other_rel, oth_r1, p1, oth_r2, p2)
                                if sig in seen_sigs:
                                    continue
                                seen_sigs.add(sig)
                                kp1 = _key_for_player(other_rel, oth_r1, rec.player_types.get(p1))
                                kp2 = _key_for_player(other_rel, oth_r2, rec.player_types.get(p2))
                                if not kp1 or not kp2:
                                    continue
                                gkey = (other_rel, oth_r1, oth_r2, kp1, kp2, _find_key_attr(bundle, other_rel), ctx_attrs)
                                grouped[gkey].append((p1, p2))

        found: dict[str, DeltaRecord] = {}
        for gkey, pair_list in grouped.items():
            other_rel, r1, r2, kp1, kp2, rel_kattr, ctx_attrs = gkey
            for i in range(0, len(pair_list), self.pair_chunk_size):
                chunk = pair_list[i : i + self.pair_chunk_size]
                for hit in self._query_pair_batch(other_rel, r1, r2, kp1, kp2, rel_kattr, ctx_attrs, chunk):
                    found[hit.record_id] = hit
        return list(found.values())

    def record_committed(self, records: list[DeltaRecord]) -> None:
        return None


def commit_accepted_to_typedb(
    driver: Any,
    database: str,
    bundle: PolicyBundle,
    accepted: list[TriagedRecord],
    *,
    write_batch_size: int = 200,
    idempotent: bool = True,
    stats_out: dict[str, int] | None = None,
) -> tuple[int, list[tuple[str, str]]]:
    """Commit accepted entities (first) and relations (second) in batched WRITE transactions.

    Uses TypeQL 3 idempotent ``put`` by default so re-importing existing ``@key`` records succeeds cleanly.
    If a batch transaction fails, recursively bisects the chunk to isolate only the failing record(s).
    """
    from typedb.driver import TransactionType  # type: ignore[import-untyped]

    bsz = max(1, int(write_batch_size))
    ents = [t.record for t in accepted if t.record.kind == "entity"]
    rels = [t.record for t in accepted if t.record.kind == "relation"]
    committed = 0
    errors: list[tuple[str, str]] = []
    write_tx_count = 0
    bisect_fallbacks = 0

    known_type_by_key: dict[str, str] = {}
    for rec in ents + rels:
        kv = rec.key_value
        if not kv:
            for kattr in bundle.key_attrs.get(rec.type_name, []):
                vals = rec.attributes.get(kattr)
                if vals:
                    kv = str(vals[0])
                    break
        if kv:
            known_type_by_key[kv] = rec.type_name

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

    def _entity_query(rec: DeltaRecord, var_name: str = "$x") -> str:
        clauses = _build_has_clauses(rec.type_name, rec.attributes)
        head = f"{var_name} isa {rec.type_name}"
        kw = "put" if idempotent else "insert"
        return f"{kw}\n  " + ", ".join([head] + clauses) + ";"

    def _relation_query(rec: DeltaRecord) -> tuple[str | None, str | None]:
        match_lines: list[str] = []
        role_parts: list[str] = []
        p_vars: dict[str, str] = {}
        for role, pkeys in sorted(rec.roles.items()):
            for pk in pkeys:
                if pk not in p_vars:
                    ptype = rec.player_types.get(pk) or known_type_by_key.get(pk)
                    kattr = _find_key_attr(bundle, ptype) if ptype else None
                    if not ptype or not kattr:
                        return None, f"Cannot resolve key attribute for player {pk!r} (type={ptype!r})."
                    v = f"$p{len(p_vars) + 1}"
                    p_vars[pk] = v
                    match_lines.append(f'  {v} isa {ptype}, has {kattr} "{_escape_tql_str(pk)}";')
                role_parts.append(f"{role}: {p_vars[pk]}")
        clauses = _build_has_clauses(rec.type_name, rec.attributes)
        rel_head = f"({', '.join(role_parts)}) isa {rec.type_name}"
        kw = "put" if idempotent else "insert"
        return "match\n" + "\n".join(match_lines) + f"\n{kw}\n  " + ", ".join([rel_head] + clauses) + ";", None

    def _commit_queries_chunk(items: list[tuple[str, str]], *, combine_insert: bool = False) -> None:
        nonlocal committed, write_tx_count, bisect_fallbacks
        if not items:
            return
        try:
            write_tx_count += 1
            with driver.transaction(database, TransactionType.WRITE) as tx:
                if combine_insert and len(items) > 1 and not idempotent:
                    body = "\n".join(
                        q.replace("insert\n", "", 1).replace("$x ", f"$x{i} ", 1)
                        for i, (_rid, q) in enumerate(items)
                    )
                    tx.query("insert\n" + body).resolve()
                else:
                    promises = [tx.query(q) for _rid, q in items]
                    for p in promises:
                        p.resolve()
                tx.commit()
            committed += len(items)
        except Exception as exc:  # noqa: BLE001
            if len(items) == 1:
                errors.append((items[0][0], f"{type(exc).__name__}: {exc}"))
                return
            bisect_fallbacks += 1
            mid = len(items) // 2
            _commit_queries_chunk(items[:mid], combine_insert=combine_insert)
            _commit_queries_chunk(items[mid:], combine_insert=combine_insert)

    ent_items = [(r.record_id, _entity_query(r)) for r in ents]
    for i in range(0, len(ent_items), bsz):
        _commit_queries_chunk(ent_items[i : i + bsz], combine_insert=not idempotent)

    rel_items: list[tuple[str, str]] = []
    for r in rels:
        q, err = _relation_query(r)
        if err is not None or q is None:
            errors.append((r.record_id, err or "Failed to build relation query."))
        else:
            rel_items.append((r.record_id, q))
    for i in range(0, len(rel_items), bsz):
        _commit_queries_chunk(rel_items[i : i + bsz], combine_insert=False)

    if stats_out is not None:
        stats_out["write_tx_count"] = stats_out.get("write_tx_count", 0) + write_tx_count
        stats_out["bisect_fallbacks"] = stats_out.get("bisect_fallbacks", 0) + bisect_fallbacks

    return committed, errors
