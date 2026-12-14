"""
Library-local genre DAG inference, persistence, and overrides.

Hierarchy edges drive the GUI tree; related edges are kept for later viz.
"""
from __future__ import annotations

import json
import re
import sqlite3
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

from musiclibrary.config import Config, get_config

GENRE_SOURCES = ("rym", "musicbrainz", "discogs", "lastfm", "spotify")

ALBUM_SOURCE_SQL = {
    "rym": "COALESCE(NULLIF(genre_rym, ''), genre)",
    "musicbrainz": "genre_musicbrainz",
    "discogs": "genre_discogs",
    "lastfm": "genre_lastfm",
}

DATA_DIR = Path("data")


@dataclass
class GenreGraph:
    """In-memory view of hierarchy (+ optional related) for one source."""

    source: str
    nodes: Dict[str, int] = field(default_factory=dict)  # name -> album_count
    children: Dict[str, List[str]] = field(default_factory=dict)
    parents: Dict[str, List[str]] = field(default_factory=dict)
    # (parent, child) -> (edge_type, weight, origin)
    edges: Dict[Tuple[str, str], Tuple[str, float, str]] = field(default_factory=dict)

    def roots(self) -> List[str]:
        return sorted(n for n in self.nodes if not self.parents.get(n))

    def descendants(self, name: str) -> Set[str]:
        out: Set[str] = set()
        stack = list(self.children.get(name, []))
        while stack:
            cur = stack.pop()
            if cur in out:
                continue
            out.add(cur)
            stack.extend(self.children.get(cur, []))
        return out

    def neighbors(self, name: str, *, include_related: bool = True) -> Set[str]:
        """1-hop hierarchy parents/children, plus related if requested."""
        out: Set[str] = set()
        out.update(self.parents.get(name, []))
        out.update(self.children.get(name, []))
        if include_related:
            out.update(n for n, _w in self.related_weighted(name))
        out.discard(name)
        return out

    def related_weighted(
        self, name: str, *, min_weight: float = 0.0
    ) -> List[Tuple[str, float]]:
        """Related neighbors as (other_name, weight), highest weight first."""
        pairs: List[Tuple[str, float]] = []
        for (a, b), (etype, weight, _origin) in self.edges.items():
            if etype != "related" or weight < min_weight:
                continue
            if a == name:
                pairs.append((b, weight))
            elif b == name:
                pairs.append((a, weight))
        pairs.sort(key=lambda t: (-t[1], t[0]))
        return pairs

    def expand_related(
        self,
        names: Iterable[str],
        *,
        min_weight: float = 5.0,
    ) -> Set[str]:
        """Union of ``names`` plus 1-hop related neighbors above ``min_weight``."""
        seed = {n for n in names if n}
        out = set(seed)
        for name in seed:
            for other, _w in self.related_weighted(name, min_weight=min_weight):
                out.add(other)
        return out

    def hierarchy_edges(self) -> List[Tuple[str, str, float, str]]:
        return [
            (p, c, w, o)
            for (p, c), (t, w, o) in self.edges.items()
            if t == "hierarchy"
        ]

    def related_edges(
        self, *, min_weight: float = 0.0
    ) -> List[Tuple[str, str, float]]:
        return [
            (a, b, w)
            for (a, b), (t, w, _o) in self.edges.items()
            if t == "related" and w >= min_weight
        ]


def ensure_genre_graph_tables(conn: sqlite3.Connection) -> None:
    cursor = conn.cursor()
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS genre_nodes (
            source TEXT NOT NULL,
            name TEXT NOT NULL,
            album_count INTEGER DEFAULT 0,
            PRIMARY KEY (source, name)
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS genre_edges (
            source TEXT NOT NULL,
            parent TEXT NOT NULL,
            child TEXT NOT NULL,
            edge_type TEXT NOT NULL,
            weight REAL DEFAULT 0,
            origin TEXT NOT NULL,
            PRIMARY KEY (source, parent, child)
        )
        """
    )
    cursor.execute(
        """
        CREATE TABLE IF NOT EXISTS genre_edge_overrides (
            source TEXT NOT NULL,
            parent TEXT NOT NULL,
            child TEXT NOT NULL,
            action TEXT NOT NULL,
            PRIMARY KEY (source, parent, child)
        )
        """
    )
    conn.commit()


def _split_genres(cell: Optional[str]) -> List[str]:
    if not cell:
        return []
    return [p.strip() for p in str(cell).split(",") if p.strip()]


def _collect_album_genre_sets(
    conn: sqlite3.Connection, source: str
) -> Tuple[Dict[str, int], List[Set[str]]]:
    """Return genre->count and per-album genre sets."""
    cursor = conn.cursor()
    counts: Dict[str, int] = defaultdict(int)
    album_sets: List[Set[str]] = []

    if source == "spotify":
        cursor.execute(
            "SELECT genre_spotify FROM artists "
            "WHERE genre_spotify IS NOT NULL AND genre_spotify != ''"
        )
        for (cell,) in cursor.fetchall():
            parts = _split_genres(cell)
            if not parts:
                continue
            album_sets.append(set(parts))
            for p in parts:
                counts[p] += 1
        return dict(counts), album_sets

    col = ALBUM_SOURCE_SQL.get(source)
    if not col:
        return {}, []
    cursor.execute(
        f"SELECT {col} FROM albums WHERE {col} IS NOT NULL AND {col} != ''"
    )
    for (cell,) in cursor.fetchall():
        parts = _split_genres(cell)
        if not parts:
            continue
        album_sets.append(set(parts))
        for p in parts:
            counts[p] += 1
    return dict(counts), album_sets


def _word_boundary_contains(parent: str, child: str) -> bool:
    """True if parent appears as a whole-token subsequence inside child."""
    if parent.lower() == child.lower() or len(parent) >= len(child):
        return False
    # Prefer word-boundary style: "Metal" in "Sludge Metal", not "Met" in "Metal"
    pattern = r"(^|[\s/-])" + re.escape(parent) + r"($|[\s/-])"
    return re.search(pattern, child, flags=re.IGNORECASE) is not None


def _synthetic_umbrella_names(names: Sequence[str]) -> Set[str]:
    """
    Frequent trailing tokens used as umbrella parents even if never tagged alone.

    Example: many \"* Metal\" genres → synthetic node \"Metal\".
    """
    suffix_freq: Dict[str, int] = defaultdict(int)
    for name in names:
        parts = name.replace("-", " ").split()
        if len(parts) < 2:
            continue
        # Last token, and last two tokens if they look like a family (e.g. Hip Hop).
        suffix_freq[parts[-1]] += 1
        if len(parts) >= 2:
            two = " ".join(parts[-2:])
            if len(two) <= 24:
                suffix_freq[two] += 1
    umbrellas = set()
    for token, freq in suffix_freq.items():
        if freq < 3:
            continue
        # Avoid tiny/noisy tokens
        if len(token) < 3:
            continue
        umbrellas.add(token)
    return umbrellas


def _infer_name_hierarchy(
    names: Sequence[str],
) -> Tuple[Dict[Tuple[str, str], float], Set[str]]:
    """
    parent->child edges from name containment / suffix rules.

    Returns (edges, synthetic_parent_names).
    """
    existing = set(names)
    synthetic = _synthetic_umbrella_names(names) - existing
    name_set = existing | synthetic
    name_list = sorted(name_set, key=len)
    edges: Dict[Tuple[str, str], float] = {}

    for child in sorted(existing, key=len):
        candidates = []
        for parent in name_list:
            if parent == child:
                continue
            if _word_boundary_contains(parent, child):
                # Longer parents are more specific (prefer Sludge Metal over Metal).
                candidates.append((len(parent), parent))
        if not candidates:
            continue
        candidates.sort(reverse=True)
        # Keep up to two longest proper parents (multi-parent fusions).
        seen = set()
        for _, parent in candidates:
            if parent in seen:
                continue
            seen.add(parent)
            edges[(parent, child)] = 1.0 + len(parent) / 100.0
            if len(seen) >= 2:
                break
    # Only keep synthetics that became parents
    used_synthetic = {p for (p, _c) in edges if p in synthetic}
    return edges, used_synthetic

def _infer_cooccurrence(
    album_sets: Sequence[Set[str]],
    counts: Dict[str, int],
) -> Tuple[Dict[Tuple[str, str], float], Dict[Tuple[str, str], float]]:
    """
    Return (hierarchy_boost, related_edges) from co-occurrence.

    Hierarchy is only boosted when a name-containment parent/child relationship
    already holds — raw co-occurrence alone tends to invent false parents
    (frequent tags dominating rarer co-tags).
    """
    pair_counts: Dict[Tuple[str, str], int] = defaultdict(int)
    for genres in album_sets:
        items = sorted(genres)
        for i, a in enumerate(items):
            for b in items[i + 1 :]:
                pair_counts[(a, b)] += 1

    hierarchy_boost: Dict[Tuple[str, str], float] = {}
    related: Dict[Tuple[str, str], float] = {}

    for (a, b), both in pair_counts.items():
        ca, cb = counts.get(a, 0), counts.get(b, 0)
        if ca == 0 or cb == 0:
            continue
        p_a_given_b = both / cb
        p_b_given_a = both / ca
        weight = float(both)

        if both >= 3 and (p_a_given_b >= 0.15 or p_b_given_a >= 0.15):
            related[(a, b) if a < b else (b, a)] = weight

        # Boost only true name-hierarchy pairs that also co-occur.
        if both < 2:
            continue
        if _word_boundary_contains(a, b):
            hierarchy_boost[(a, b)] = weight
        elif _word_boundary_contains(b, a):
            hierarchy_boost[(b, a)] = weight

    return hierarchy_boost, related

def _break_cycles(
    hierarchy: Dict[Tuple[str, str], float],
) -> Dict[Tuple[str, str], float]:
    """Drop lowest-weight edges until the digraph is acyclic."""
    edges = dict(hierarchy)
    children: Dict[str, Set[str]] = defaultdict(set)
    for (p, c), _w in edges.items():
        children[p].add(c)

    def find_cycle() -> Optional[List[Tuple[str, str]]]:
        visiting: Set[str] = set()
        visited: Set[str] = set()
        path: List[str] = []

        def dfs(node: str) -> Optional[List[Tuple[str, str]]]:
            visiting.add(node)
            path.append(node)
            for nxt in children.get(node, ()):
                if nxt in visiting:
                    # cycle: find start
                    i = path.index(nxt)
                    cyc_nodes = path[i:] + [nxt]
                    cyc_edges = [
                        (cyc_nodes[j], cyc_nodes[j + 1])
                        for j in range(len(cyc_nodes) - 1)
                    ]
                    return cyc_edges
                if nxt not in visited:
                    found = dfs(nxt)
                    if found:
                        return found
            visiting.discard(node)
            path.pop()
            visited.add(node)
            return None

        nodes = set(children) | {c for kids in children.values() for c in kids}
        for n in nodes:
            if n not in visited:
                found = dfs(n)
                if found:
                    return found
        return None

    while True:
        cycle = find_cycle()
        if not cycle:
            break
        # Drop lowest-weight edge on the cycle
        weakest = min(cycle, key=lambda e: edges.get(e, 0.0))
        edges.pop(weakest, None)
        p, c = weakest
        children[p].discard(c)

    return edges


def _load_overrides(
    conn: sqlite3.Connection, source: str
) -> List[Tuple[str, str, str]]:
    cursor = conn.cursor()
    cursor.execute(
        "SELECT parent, child, action FROM genre_edge_overrides WHERE source = ?",
        (source,),
    )
    return [(p, c, a) for p, c, a in cursor.fetchall()]


def apply_overrides_to_hierarchy(
    hierarchy: Dict[Tuple[str, str], float],
    overrides: Sequence[Tuple[str, str, str]],
) -> Dict[Tuple[str, str], Tuple[float, str]]:
    """
    Merge inferred hierarchy with user overrides.

    Returns (parent, child) -> (weight, origin).
    """
    result: Dict[Tuple[str, str], Tuple[float, str]] = {
        e: (w, "inferred") for e, w in hierarchy.items()
    }
    for parent, child, action in overrides:
        key = (parent, child)
        if action == "remove":
            result.pop(key, None)
        elif action == "add":
            result[key] = (max(result.get(key, (0.0, ""))[0], 10.0), "user")
    return result


def rebuild_genre_graph(
    conn: sqlite3.Connection,
    source: str = "rym",
    *,
    export_json: bool = True,
) -> GenreGraph:
    """Infer hierarchy for ``source``, apply overrides, persist nodes/edges."""
    source = (source or "rym").strip().lower()
    if source not in GENRE_SOURCES:
        raise ValueError(f"Unknown genre source: {source}")

    ensure_genre_graph_tables(conn)
    counts, album_sets = _collect_album_genre_sets(conn, source)
    if not counts:
        print(f"[{source}] no genres found; clearing graph tables for source.")
        cursor = conn.cursor()
        cursor.execute("DELETE FROM genre_nodes WHERE source = ?", (source,))
        cursor.execute("DELETE FROM genre_edges WHERE source = ?", (source,))
        conn.commit()
        return GenreGraph(source=source)

    name_edges, _synthetic = _infer_name_hierarchy(list(counts.keys()))
    co_boost, co_related = _infer_cooccurrence(album_sets, counts)

    # Name containment defines hierarchy; co-occurrence only boosts weights.
    merged: Dict[Tuple[str, str], float] = dict(name_edges)
    for edge, weight in co_boost.items():
        if edge in merged:
            merged[edge] = merged[edge] + min(weight, 50.0)
        else:
            merged[edge] = 1.0 + min(weight, 50.0)
    merged = _break_cycles(merged)
    overrides = _load_overrides(conn, source)
    final_hier = apply_overrides_to_hierarchy(merged, overrides)
    final_hier = _break_cycles({e: w for e, (w, _o) in final_hier.items()})
    origins = {e: o for e, (_w, o) in apply_overrides_to_hierarchy(merged, overrides).items()}
    final_with_origin = {
        e: (w, origins.get(e, "inferred")) for e, w in final_hier.items()
    }

    node_counts = dict(counts)
    for parent, child in final_with_origin:
        node_counts.setdefault(parent, 0)
        node_counts.setdefault(child, counts.get(child, 0))

    cursor = conn.cursor()
    cursor.execute("DELETE FROM genre_nodes WHERE source = ?", (source,))
    cursor.execute("DELETE FROM genre_edges WHERE source = ?", (source,))

    for name, album_count in node_counts.items():
        cursor.execute(
            "INSERT INTO genre_nodes (source, name, album_count) VALUES (?, ?, ?)",
            (source, name, album_count),
        )

    for (parent, child), (weight, origin) in final_with_origin.items():
        if parent not in node_counts or child not in node_counts:
            continue
        cursor.execute(
            """
            INSERT INTO genre_edges (source, parent, child, edge_type, weight, origin)
            VALUES (?, ?, ?, 'hierarchy', ?, ?)
            """,
            (source, parent, child, weight, origin),
        )
    # Related edges (undirected stored once as sorted pair → parent/child labels)
    for (a, b), weight in co_related.items():
        if (a, b) in final_with_origin or (b, a) in final_with_origin:
            continue
        if a not in counts or b not in counts:
            continue
        cursor.execute(
            """
            INSERT OR IGNORE INTO genre_edges
            (source, parent, child, edge_type, weight, origin)
            VALUES (?, ?, ?, 'related', ?, 'inferred')
            """,
            (source, a, b, weight),
        )
    conn.commit()
    graph = load_genre_graph(conn, source)
    print(
        f"[{source}] genre graph: {len(graph.nodes)} nodes, "
        f"{sum(1 for e,v in graph.edges.items() if v[0]=='hierarchy')} hierarchy edges, "
        f"{sum(1 for e,v in graph.edges.items() if v[0]=='related')} related edges, "
        f"{len(graph.roots())} roots"
    )

    if export_json:
        _export_graph_json(graph)

    return graph


def _export_graph_json(graph: GenreGraph) -> Path:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / f"genre_graph_{graph.source}.json"
    payload = {
        "source": graph.source,
        "nodes": graph.nodes,
        "hierarchy": [
            {
                "parent": p,
                "child": c,
                "weight": w,
                "origin": o,
            }
            for (p, c), (t, w, o) in sorted(graph.edges.items())
            if t == "hierarchy"
        ],
        "related": [
            {"a": p, "b": c, "weight": w}
            for (p, c), (t, w, _o) in sorted(graph.edges.items())
            if t == "related"
        ],
        "roots": graph.roots(),
    }
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"[{graph.source}] wrote {path}")
    return path


def load_genre_graph(conn: sqlite3.Connection, source: str) -> GenreGraph:
    ensure_genre_graph_tables(conn)
    source = (source or "rym").strip().lower()
    cursor = conn.cursor()
    cursor.execute(
        "SELECT name, album_count FROM genre_nodes WHERE source = ?", (source,)
    )
    nodes = {name: int(count or 0) for name, count in cursor.fetchall()}
    cursor.execute(
        "SELECT parent, child, edge_type, weight, origin FROM genre_edges WHERE source = ?",
        (source,),
    )
    children: Dict[str, List[str]] = defaultdict(list)
    parents: Dict[str, List[str]] = defaultdict(list)
    edges: Dict[Tuple[str, str], Tuple[str, float, str]] = {}
    for parent, child, edge_type, weight, origin in cursor.fetchall():
        edges[(parent, child)] = (edge_type, float(weight or 0), origin or "inferred")
        if edge_type == "hierarchy":
            if child not in children[parent]:
                children[parent].append(child)
            if parent not in parents[child]:
                parents[child].append(parent)

    for kids in children.values():
        kids.sort()
    for pars in parents.values():
        pars.sort()

    # Ensure every node appears even with no edges
    for name in nodes:
        children.setdefault(name, children.get(name, []))
        parents.setdefault(name, parents.get(name, []))

    return GenreGraph(
        source=source,
        nodes=nodes,
        children=dict(children),
        parents=dict(parents),
        edges=edges,
    )


def graph_has_hierarchy(conn: sqlite3.Connection, source: str) -> bool:
    ensure_genre_graph_tables(conn)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT 1 FROM genre_edges WHERE source = ? AND edge_type = 'hierarchy' LIMIT 1",
        (source,),
    )
    if cursor.fetchone():
        return True
    cursor.execute(
        "SELECT 1 FROM genre_nodes WHERE source = ? LIMIT 1", (source,)
    )
    return cursor.fetchone() is not None


def set_edge_override(
    conn: sqlite3.Connection,
    source: str,
    parent: str,
    child: str,
    action: str,
    *,
    rebuild: bool = True,
) -> None:
    """Persist an add/remove override; optionally rebuild the graph."""
    if action not in ("add", "remove"):
        raise ValueError("action must be add or remove")
    ensure_genre_graph_tables(conn)
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT OR REPLACE INTO genre_edge_overrides (source, parent, child, action)
        VALUES (?, ?, ?, ?)
        """,
        (source, parent, child, action),
    )
    conn.commit()
    if rebuild:
        rebuild_genre_graph(conn, source, export_json=True)


def clear_edge_override(
    conn: sqlite3.Connection,
    source: str,
    parent: str,
    child: str,
    *,
    rebuild: bool = True,
) -> None:
    ensure_genre_graph_tables(conn)
    cursor = conn.cursor()
    cursor.execute(
        "DELETE FROM genre_edge_overrides WHERE source = ? AND parent = ? AND child = ?",
        (source, parent, child),
    )
    conn.commit()
    if rebuild:
        rebuild_genre_graph(conn, source, export_json=True)


def mark_as_root(conn: sqlite3.Connection, source: str, name: str) -> None:
    """Remove all hierarchy parents of ``name`` via overrides."""
    graph = load_genre_graph(conn, source)
    for parent in list(graph.parents.get(name, [])):
        set_edge_override(conn, source, parent, name, "remove", rebuild=False)
    rebuild_genre_graph(conn, source, export_json=True)


def add_parent_edge(
    conn: sqlite3.Connection, source: str, parent: str, child: str
) -> None:
    set_edge_override(conn, source, parent, child, "add", rebuild=True)


def remove_parent_edge(
    conn: sqlite3.Connection, source: str, parent: str, child: str
) -> None:
    set_edge_override(conn, source, parent, child, "remove", rebuild=True)


def reparent(
    conn: sqlite3.Connection,
    source: str,
    child: str,
    new_parent: str,
    *,
    old_parent: Optional[str] = None,
) -> None:
    graph = load_genre_graph(conn, source)
    if old_parent:
        set_edge_override(
            conn, source, old_parent, child, "remove", rebuild=False
        )
    else:
        for p in list(graph.parents.get(child, [])):
            set_edge_override(conn, source, p, child, "remove", rebuild=False)
    set_edge_override(conn, source, new_parent, child, "add", rebuild=False)
    rebuild_genre_graph(conn, source, export_json=True)

def rebuild_all_sources(conn: sqlite3.Connection, sources: Optional[Iterable[str]] = None) -> None:
    for source in sources or GENRE_SOURCES:
        try:
            rebuild_genre_graph(conn, source)
        except Exception as e:
            print(f"[{source}] genre graph rebuild failed: {e}")


def rebuild_from_config(
    source: str = "rym",
    config: Optional[Config] = None,
) -> GenreGraph:
    cfg = config or get_config()
    conn = sqlite3.connect(cfg.database_name, timeout=60)
    conn.execute("PRAGMA busy_timeout = 60000")
    try:
        from musiclibrary.db.core import ensure_genre_columns

        ensure_genre_columns(conn)
        return rebuild_genre_graph(conn, source)
    finally:
        conn.close()
