"""Incremental in-memory DAG cycle index for globally acyclic relations."""

from __future__ import annotations

from collections import defaultdict, deque


class StringInterner:
    """Compact bidirectional ``str <-> int`` dictionary encoder."""

    def __init__(self) -> None:
        self._s2i: dict[str, int] = {}
        self._i2s: list[str] = []

    def intern(self, value: str) -> int:
        idx = self._s2i.get(value)
        if idx is not None:
            return idx
        idx = len(self._i2s)
        self._s2i[value] = idx
        self._i2s.append(value)
        return idx

    def get(self, value: str) -> int | None:
        return self._s2i.get(value)

    def decode(self, idx: int) -> str:
        return self._i2s[idx]

    def __len__(self) -> int:
        return len(self._i2s)


class IncrementalDAGIndex:
    """Maintains directed adjacency lists per acyclic relation with fast O(V+E) batch cycle detection."""

    def __init__(self) -> None:
        self._interner = StringInterner()
        self._adj: dict[str, dict[int, set[int]]] = defaultdict(lambda: defaultdict(set))

    def _find_path(
        self,
        adj: dict[int, set[int]],
        staged: dict[int, set[int]] | None,
        start: int,
        target: int,
    ) -> list[int] | None:
        """Zero-copy parent-pointer DFS returning ``[start, ..., target]`` or ``None``."""
        if start == target:
            return [start]
        parent: dict[int, int] = {start: -1}
        stack: list[int] = [start]
        while stack:
            node = stack.pop()
            nbrs = adj.get(node)
            if nbrs:
                for nxt in nbrs:
                    if nxt == target:
                        path = [target, node]
                        cur = parent[node]
                        while cur != -1:
                            path.append(cur)
                            cur = parent[cur]
                        path.reverse()
                        return path
                    if nxt not in parent:
                        parent[nxt] = node
                        stack.append(nxt)
            if staged:
                extra_nbrs = staged.get(node)
                if extra_nbrs:
                    for nxt in extra_nbrs:
                        if nxt == target:
                            path = [target, node]
                            cur = parent[node]
                            while cur != -1:
                                path.append(cur)
                                cur = parent[cur]
                            path.reverse()
                            return path
                        if nxt not in parent:
                            parent[nxt] = node
                            stack.append(nxt)
        return None

    def would_create_cycle(
        self,
        relation: str,
        src: str,
        dst: str,
        *,
        allow_reflexive: bool = False,
    ) -> list[str] | None:
        """Return the cycle node-key path ``[src, dst, ..., src]`` if ``src -> dst`` creates a cycle."""
        s = self._interner.intern(src)
        d = self._interner.intern(dst)
        if s == d:
            return None if allow_reflexive else [src, dst]
        path_ids = self._find_path(self._adj[relation], None, d, s)
        if path_ids is None:
            return None
        return [src] + [self._interner.decode(i) for i in path_ids]

    def add_edge(
        self,
        relation: str,
        src: str,
        dst: str,
        *,
        allow_reflexive: bool = False,
    ) -> None:
        """Commit directed edge ``src -> dst`` to the relation DAG index."""
        s = self._interner.intern(src)
        d = self._interner.intern(dst)
        if allow_reflexive and s == d:
            return
        self._adj[relation][s].add(d)

    def _peel_cycle_core(
        self,
        adj: dict[int, set[int]],
        cand_edges: list[tuple[str, str, str, int, int]],
    ) -> set[int]:
        """Forward + reverse Kahn's O(V+E) peeling returning only nodes capable of participating in a cycle."""
        # Collect unique directed edges over existing adj + batch candidates
        in_deg: dict[int, int] = {}
        out_deg: dict[int, int] = {}
        fwd_extra: dict[int, list[int]] = defaultdict(list)
        radj: dict[int, list[int]] = defaultdict(list)
        seen_extra: set[tuple[int, int]] = set()

        for u, nbrs in adj.items():
            if not nbrs:
                continue
            out_deg[u] = out_deg.get(u, 0) + len(nbrs)
            in_deg.setdefault(u, 0)
            for v in nbrs:
                in_deg[v] = in_deg.get(v, 0) + 1
                out_deg.setdefault(v, 0)
                radj[v].append(u)

        for _rid, _src, _dst, s, d in cand_edges:
            if d in adj.get(s, ()) or (s, d) in seen_extra:
                continue
            seen_extra.add((s, d))
            fwd_extra[s].append(d)
            radj[d].append(s)
            out_deg[s] = out_deg.get(s, 0) + 1
            in_deg.setdefault(s, 0)
            in_deg[d] = in_deg.get(d, 0) + 1
            out_deg.setdefault(d, 0)

        active = set(in_deg.keys())
        # Forward Kahn's peeling (remove nodes with in-degree 0)
        q_fwd = deque(n for n in active if in_deg[n] == 0)
        peeled: set[int] = set(q_fwd)
        while q_fwd:
            u = q_fwd.popleft()
            nbrs = adj.get(u)
            if nbrs:
                for v in nbrs:
                    nd = in_deg[v] - 1
                    in_deg[v] = nd
                    if nd == 0 and v not in peeled:
                        peeled.add(v)
                        q_fwd.append(v)
            ex = fwd_extra.get(u)
            if ex:
                for v in ex:
                    nd = in_deg[v] - 1
                    in_deg[v] = nd
                    if nd == 0 and v not in peeled:
                        peeled.add(v)
                        q_fwd.append(v)

        if len(peeled) == len(active):
            return set()  # Provably acyclic!

        # Reverse Kahn's peeling on remaining nodes (remove nodes with out-degree 0 inside rem)
        rem = active - peeled
        rem_out: dict[int, int] = {}
        for u in rem:
            cnt = 0
            nbrs = adj.get(u)
            if nbrs:
                for v in nbrs:
                    if v in rem:
                        cnt += 1
            ex = fwd_extra.get(u)
            if ex:
                for v in ex:
                    if v in rem:
                        cnt += 1
            rem_out[u] = cnt

        q_rev = deque(u for u in rem if rem_out[u] == 0)
        peeled_rev: set[int] = set(q_rev)
        while q_rev:
            v = q_rev.popleft()
            for u in radj.get(v, ()):
                if u in rem and u not in peeled_rev:
                    nu = rem_out[u] - 1
                    rem_out[u] = nu
                    if nu == 0:
                        peeled_rev.add(u)
                        q_rev.append(u)

        return rem - peeled_rev

    def check_batch(
        self,
        relation: str,
        edges: list[tuple[str, str, str]],
        *,
        allow_reflexive: bool = False,
    ) -> dict[str, list[str]]:
        """Check ``[(record_id, src, dst), ...]`` without mutating permanent state.

        Uses an exact O(V+E) forward+reverse Kahn's core-peeling fast-path for batches
        of >= 8 edges, falling back to zero-copy parent-pointer DFS strictly on the
        non-empty cycle core so exact cycle paths and sequential semantics are preserved.
        When ``allow_reflexive=True``, self-edges (``src == dst``) are skipped instead of
        being flagged as cycles.
        """
        adj = self._adj[relation]
        cycles: dict[str, list[str]] = {}
        cand_edges: list[tuple[str, str, str, int, int]] = []
        for rec_id, src, dst in edges:
            s = self._interner.intern(src)
            d = self._interner.intern(dst)
            if s == d:
                if not allow_reflexive:
                    cycles[rec_id] = [src, dst]
                continue
            cand_edges.append((rec_id, src, dst, s, d))

        if not cand_edges:
            return cycles

        if len(cand_edges) >= 8:
            core = self._peel_cycle_core(adj, cand_edges)
            if not core:
                return cycles
            core_edges = [e for e in cand_edges if e[3] in core and e[4] in core]
            if not core_edges:
                return cycles
            core_adj: dict[int, set[int]] = {}
            for u in core:
                nbrs = adj.get(u)
                if nbrs:
                    inter = nbrs & core
                    if inter:
                        core_adj[u] = inter
            staged_core: dict[int, set[int]] = defaultdict(set)
            for rec_id, src, dst, s, d in core_edges:
                path_ids = self._find_path(core_adj, staged_core, d, s)
                if path_ids is not None:
                    cycles[rec_id] = [src] + [self._interner.decode(i) for i in path_ids]
                else:
                    staged_core[s].add(d)
            return cycles

        staged: dict[int, set[int]] = defaultdict(set)
        for rec_id, src, dst, s, d in cand_edges:
            path_ids = self._find_path(adj, staged, d, s)
            if path_ids is not None:
                cycles[rec_id] = [src] + [self._interner.decode(i) for i in path_ids]
            else:
                staged[s].add(d)
        return cycles

    def edge_count(self, relation: str | None = None) -> int:
        if relation is not None:
            return sum(len(nbrs) for nbrs in self._adj.get(relation, {}).values())
        return sum(len(nbrs) for rel_adj in self._adj.values() for nbrs in rel_adj.values())
