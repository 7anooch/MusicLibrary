# Genre graph (Phases A–C)

Library-local genre DAG: inference, persistence, tree UI, network playground, and filter helpers. Graphs are **per source** (RYM, MusicBrainz, Discogs, Last.fm, Spotify artist) and are never merged across taxonomies.

## Data model

SQLite tables (created on demand):

| Table | Role |
|-------|------|
| `genre_nodes` | `(source, name)` → `album_count` |
| `genre_edges` | `(source, parent, child)` → `edge_type` (`hierarchy` \| `related`), `weight`, `origin` |
| `genre_overrides` | User corrections that survive rebuilds |

Optional JSON export: `data/genre_graph_<source>.json`.

In-memory type: `GenreGraph` in [`musiclibrary/genre_graph.py`](../musiclibrary/genre_graph.py) — `nodes`, `children`, `parents`, `edges`.

## Inference (Phase A)

Rebuild walks albums (or artists for Spotify) for one source and:

1. **Name containment** — e.g. `black metal` under `metal` when tokens justify a parent edge
2. **Synthetic umbrellas** — grouping parents with `album_count` 0 when many leaves share a stem
3. **Related edges** — undirected co-occurrence weights between genres that appear together on albums (not used as hierarchy parents; co-occurrence alone does not create tree edges)

User overrides (add/remove/reparent/mark root) are applied after inference.

```bash
python musiclib.py --rebuild-genre-graph --source rym
```

## Tree UX (Phase A)

[`GenreTreeWidget`](../musiclibrary/gui/genre_tree.py) in the main GUI:

- Click a parent to select the whole branch; Ctrl/Cmd-click toggles a single genre (no checkboxes)
- Multi-parent genres appear under each parent; selection syncs by name
- Genres with no hits under current **non-genre** filters are greyed out (`genre_presence` + `apply_presence`)
- **Edit hierarchy…** opens [`GenreGraphEditor`](../musiclibrary/gui/genre_graph_editor.py)

## Network playground (Phase B)

**Explore genre network…** opens [`GenreNetworkDialog`](../musiclibrary/gui/genre_network_view.py) (`QGraphicsView` + small pure-Python force layout).

| Mode | Nodes | Edges |
|------|-------|-------|
| Genre network | All genres for the source | Hierarchy (styled) + related (weight → thickness/opacity) |
| Album–genre (scoped) | Selected genres (or top by album_count) + matching albums | Bipartite album↔genre |

Controls: source, edge-type toggles, min related weight, search/jump, layout via rebuild, **Rebuild graph**.

Interaction:

- Click genre → highlight 1-hop neighbors; side panel lists parents / children / related / albums (capped)
- Double-click album → open Spotify URI (desktop)
- **Apply as filter** → pushes neighborhood into the main tree checks and closes

Performance: full RYM-scale genre mode is fine (~700 nodes); bipartite mode is always scoped so album nodes stay bounded.

## Filter enhancements (Phase C)

| Feature | Behavior |
|---------|----------|
| **Include related** | Checkbox next to genre OR/AND; when querying, expands checked names by 1-hop `related` edges above `genres.related_min_weight` (default 5) |
| Tree context menu | Select related · Select descendants · Clear related-only |
| Suggestions strip | Top related genres not yet checked; click to check |
| **More like these…** | After Run Query, Jaccard overlap of genre-token sets vs current results (dialog list; double-click opens Spotify) |

Helpers: `GenreGraph.expand_related` / `neighbors` / `related_weighted`; `LibraryStore.expand_related_genres`, `suggest_related_genres`, `albums_for_genres`, `jaccard_similar_albums`.

Config (`keys.json`):

```json
"genres": {
  "related_min_weight": 5
}
```

## LibraryStore / GUI entry points

| API | Module |
|-----|--------|
| `ensure_genre_graph` / `load_genre_graph` / `genre_presence` | `library.py` |
| `albums_for_genres` / `expand_related_genres` / `suggest_related_genres` / `jaccard_similar_albums` | `library.py` |
| `GenreTreeWidget` | `gui/genre_tree.py` |
| `GenreGraphEditor` | `gui/genre_graph_editor.py` |
| `GenreNetworkDialog` | `gui/genre_network_view.py` |

## Non-goals

- Scraping live RYM wiki taxonomy
- Merging taxonomies across sources into one graph
- Web/Electron viz or heavy new dependencies (e.g. required `networkx`)
- Full album similarity engine beyond genre Jaccard

## See also

- [Quickstart](QUICKSTART.md) — rebuild command and GUI entry points
- [API reference](API.md) — method-level docs
- [Architecture](ARCHITECTURE.md) — albums → infer → tree / network → AlbumFilter
- [Parity](PARITY.md) — smoke checklist for A–C
