# Architecture

Current structure after the OOP refactor and **structure cleanup** (`musiclibrary/` package).

## Goals

- Keep the app **runnable** (parity with the stabilized baseline)
- Prefer **simple classes** and one package over empty deep trees
- Make integrations **optional where they fail** (especially RYM)
- Avoid `foo.py` / `foo_functions.py` doubling

## Package layout

| Piece | Role |
|-------|------|
| [`musiclibrary/config.py`](../musiclibrary/config.py) | `Config` / `get_config()` |
| [`musiclibrary/database.py`](../musiclibrary/database.py) | `Database` sqlite wrapper |
| [`musiclibrary/models.py`](../musiclibrary/models.py) | `Album` / `Artist` / `Track` |
| [`musiclibrary/library.py`](../musiclibrary/library.py) | `LibraryStore` / `AlbumFilter` |
| [`musiclibrary/genres.py`](../musiclibrary/genres.py) | `GenreProvider` factory |
| [`musiclibrary/genre_graph.py`](../musiclibrary/genre_graph.py) | Library-inferred genre DAG + overrides |

| [`musiclibrary/pipeline.py`](../musiclibrary/pipeline.py) | `UpdatePipeline` |
| [`musiclibrary/update.py`](../musiclibrary/update.py) | Update orchestration |
| [`musiclibrary/db/`](../musiclibrary/db/) | SQL helpers package (`core`, `albums`, `artists`, `cleanup`, `text`, `import_csv`) |
| [`musiclibrary/lastfm.py`](../musiclibrary/lastfm.py) | `LastFmClient` + ops |
| [`musiclibrary/spotify.py`](../musiclibrary/spotify.py) | `SpotifyClient` + ops |
| [`musiclibrary/musicbrainz.py`](../musiclibrary/musicbrainz.py) | `MusicBrainzClient` + ops |
| [`musiclibrary/rym.py`](../musiclibrary/rym.py) | RYM genre loop |
| [`musiclibrary/gui/`](../musiclibrary/gui/) | `MusicLibraryApp`, `DatabaseHandler` |
| [`main.py`](../main.py) / [`musiclib.py`](../musiclib.py) | Thin entry points |

## Runtime structure

```mermaid
flowchart TD
  keys[keys.json or MUSICLIBRARY_KEYS]
  cfg[Config / get_config]
  dbFile[(SQLite DB file)]
  dbWrap[Database]
  guiEntry[main.py]
  cliEntry[musiclib.py]
  guiApp[gui.app MusicLibraryApp]
  store[LibraryStore]
  models[Album / Artist / Track]
  upipe[UpdatePipeline]
  update[update.py]
  clients[lastfm / spotify / musicbrainz]
  rym[rym.py]
  gp[GenreProvider]

  keys --> cfg
  cfg --> guiEntry
  cfg --> cliEntry
  cfg --> upipe
  cfg --> clients
  cfg --> gp
  guiEntry --> guiApp
  guiApp --> store
  store --> dbWrap
  store --> models
  dbWrap --> dbFile
  cliEntry --> upipe
  upipe --> update
  update --> clients
  update --> rym
  rym --> gp
  update --> dbFile
```

### Config flow

1. First `get_config()` loads JSON from `MUSICLIBRARY_KEYS` or `./keys.json`
2. Spotify redirect URIs containing `localhost` normalize to `127.0.0.1`
3. `MUSICLIBRARY_DB` can override the database filename

### Update pipeline

`musiclib.py` → `UpdatePipeline.run` → `musiclibrary.update.main`:

1. Last.fm scrobbles (Pro key for reads)
2. Populate / merge albums, artists, tracks
3. Optional Spotify saved albums (OAuth; local callback + refresh token)
4. MusicBrainz / cover enrichment
5. Multi-source genres (empty-only): MusicBrainz / Discogs / Last.fm album columns, RYM → `genre_rym` (+ legacy `genre` mirror), Spotify → `artists.genre_spotify` — **skip-on-failure**
6. Cleanup tracked in `executed_functions`

### GUI

`main.py` injects `Config`, `DatabaseHandler`, and `LibraryStore` into `MusicLibraryApp`. Filters use `AlbumFilter` / `list_albums` / `display_tuple`, with a **genre source** combobox and a **multi-select genre tree** from the inferred DAG (Edit hierarchy…, Explore genre network…, Include related / suggestions / More like these…). Playlist export uses `SpotifyClient`.

### Genre graph flow

```mermaid
flowchart LR
  albums[Album / artist genre columns]
  infer[infer GenreGraph]
  store[(genre_nodes / genre_edges)]
  tree[GenreTreeWidget]
  editor[GenreGraphEditor]
  network[GenreNetworkDialog]
  filter[AlbumFilter]

  albums --> infer --> store
  store --> tree
  store --> editor
  store --> network
  tree --> filter
  network -->|"Apply as filter"| tree
  editor -->|"overrides + rebuild"| store
```

See [GENRE_GRAPH.md](GENRE_GRAPH.md) for Phases A–C detail.

### Album aliases (canonical + variants)

Scrobble / Spotify ingest resolves titles through [`musiclibrary/album_identity.py`](../musiclibrary/album_identity.py) into one `albums` row; observed strings live in `album_aliases`. Edition/remaster brackets are stripped only for **matching / proposing** a display title — not as destructive identity. `(Live)` / `(Disc N)` are not auto-merged. Backfill: `python musiclib.py --backfill-album-aliases`.

Full guide: [ALBUM_ALIASES.md](ALBUM_ALIASES.md).

## Design rules

- **Default to the simplest design that stays clear**
- Explicit package imports (no circular star-imports between update/db/clients)
- Existing `MusicLibrary.db` stays compatible: legacy `albums.genre` mirrors `genre_rym`; Spotify genres stay on artists

## Related docs

- [Genre graph](GENRE_GRAPH.md)
- [Album aliases](ALBUM_ALIASES.md)
- [Quickstart](QUICKSTART.md)
- [API reference](API.md)
- [Parity checklist](PARITY.md)
- [Audit log](../AUDIT.md)
