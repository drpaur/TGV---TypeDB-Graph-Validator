"""Incremental in-memory DAG cycle index for globally acyclic relations."""

from __future__ import annotations

from collections import defaultdict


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
    """Maintains directed adjacency lists per acyclic relation with fast cycle detection."""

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
        if start == target:
            return [start]
        stack: list[tuple[int, list[int]]] = [(start, [start])]
        visited: set[int] = {start}
        while stack:
            node, path = stack.pop()
            nbrs = adj.get(node, ())
            extra_nbrs = staged.get(node, ()) if staged else ()
            for nxt in nbrs:
                if nxt == target:
                    return path + [nxt]
                if nxt not in visited:
                    visited.add(nxt)
                    stack.append((nxt, path + [nxt]))
            for nxt in extra_nbrs:
                if nxt == target:
                    return path + [nxt]
                if nxt not in visited:
                    visited.add(nxt)
                    stack.append((nxt, path + [nxt]))
        return None

    def would_create_cycle(self, relation: str, src: str, dst: str) -> list[str] | None:
        """Return the cycle node-key path ``[src, dst, ..., src]`` if ``src -> dst`` creates a cycle."""
        s = self._interner.intern(src)
        d = self._interner.intern(dst)
        if s == d:
            return [src, dst]
        path_ids = self._find_path(self._adj[relation], None, d, s)
        if path_ids is None:
            return None
        return [src] + [self._interner.decode(i) for i in path_ids]

    def add_edge(self, relation: str, src: str, dst: str) -> None:
        """Commit directed edge ``src -> dst`` to the relation DAG index."""
        s = self._interner.intern(src)
        d = self._interner.intern(dst)
        self._adj[relation][s].add(d)

    def check_batch(
        self,
        relation: str,
        edges: list[tuple[str, str, str]],
    ) -> dict[str, list[str]]:
        """Check ``[(record_id, src, dst), ...]`` without mutating permanent state.

        Earlier clean edges within the same batch are staged so intra-batch cycles
        are caught deterministically. Returns ``{record_id: cycle_path}`` for cyclic edges.
        """
        adj = self._adj[relation]
        staged: dict[int, set[int]] = defaultdict(set)
        cycles: dict[str, list[str]] = {}
        for rec_id, src, dst in edges:
            s = self._interner.intern(src)
            d = self._interner.intern(dst)
            if s == d:
                cycles[rec_id] = [src, dst]
                continue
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
