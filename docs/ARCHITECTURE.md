# Architecture

This document describes the **current** structure after Phase 4 of the OOP refactor, how it differs from the original flat script layout, and how runtime pieces interact. Later phases tighten GUI injection and hygiene without changing this overall story.

## Goals of the refactor

- Keep the app **runnable at every step** (parity with a stabilized `main` baseline)
- Prefer **simple classes** (`Config`, `Database`, later clients / pipeline / models) over deep package trees
- Make integrations **optional where they fail** (especially RYM)
- Document structure so developers can extend the app without another blind rewrite

## Before → after (Phase 1)

### Before

- Every module opened `keys.json` and set its own globals (`SPOTIFY_CLIENT_ID`, `db_name`, …)
- SQLite connections were created ad hoc (`sqlite3.connect(...)`) in `musiclib.py`, helpers, and the GUI
- Hard imports of `rymscraper` could prevent the update stack from loading at all

### After (Phase 1)

| Piece | Role |
|-------|------|
| [`config.py`](../config.py) | Load `keys.json` once; typed `Config`; process-wide `get_config()` |
| [`database.py`](../database.py) | Thin `Database` wrapper around `sqlite3` |
| [`genres.py`](../genres.py) | `GenreProvider` + ScraperAPI / rymscraper / null implementations |
| [`models.py`](../models.py) | Light `Album` / `Artist` / `Track` dataclasses |
| [`library.py`](../library.py) | `LibraryStore` + `AlbumFilter` for domain reads |
| [`pipeline.py`](../pipeline.py) | `UpdatePipeline` wrapping `functions.main` |
| [`db_handler.py`](../db_handler.py) | GUI compatibility shim over `Database` |
| Existing `*_functions.py` / `functions.py` | Still hold most update SQL/HTTP details |
| [`main.py`](../main.py) | GUI entry — uses `get_config()`, `DatabaseHandler`, `LibraryStore` |
| [`musiclib.py`](../musiclib.py) | CLI update entry — uses `UpdatePipeline` |

Genre scraping goes through providers; `rym_functions` keeps URL helpers and the DB update loop.

## Runtime structure

```mermaid
flowchart TD
  keys[keys.json or MUSICLIBRARY_KEYS]
  cfg[Config / get_config]
  dbFile[(SQLite DB file)]
  db[Database]
  gui[main.py GUI]
  cli[musiclib.py CLI]
  store[LibraryStore]
  models[Album / Artist / Track]
  upipe[UpdatePipeline]
  pipe[functions.py pipeline]
  apis[lastfm / spotify / musicbrainz clients]
  rym[rym_functions update loop]
  gp[GenreProvider]

  keys --> cfg
  cfg --> gui
  cfg --> cli
  cfg --> upipe
  cfg --> apis
  cfg --> gp
  cli --> db
  cli --> upipe
  db --> dbFile
  gui --> store
  store --> db
  store --> models
  gui --> dbFile
  upipe --> pipe
  pipe --> apis
  pipe --> rym
  rym --> gp
  pipe --> dbFile
```

### Config flow

1. First call to `get_config()` loads JSON from `MUSICLIBRARY_KEYS` or `./keys.json`
2. Spotify redirect URIs containing `localhost` are normalized to `127.0.0.1`
3. `MUSICLIBRARY_DB` can override the database filename from keys
4. Modules keep module-level aliases (`SPOTIFY_CLIENT_ID = _cfg.spotify_client_id`, …) so legacy code keeps working during the transition

### Database flow

1. `Database(path)` or `Database.from_config()`
2. `connect()` opens sqlite3; optional `isolation_level=None` for autocommit (CLI)
3. Domain reads go through `LibraryStore` where wired; GUI album-grid filtering SQL still lives in `main.py` until Phase 5

### Update pipeline

`musiclib.py` → `UpdatePipeline.run` → `functions.main` / `first_time_functions` / `update_databases`:

1. Last.fm scrobbles (requires working Last.fm read API / Pro key)
2. Populate / merge albums, artists, tracks
3. Optional Spotify saved albums (OAuth)
4. MusicBrainz / cover enrichment
5. RYM genres — **skip-on-failure**
6. Cleanup steps tracked in `executed_functions`

Behavior is unchanged; `UpdatePipeline` is the stable call site for CLI and future tests.

### Library models / store (Phase 4)

- `Album` / `Artist` / `Track` map SQLite rows without an ORM
- `Album.display_tuple()` matches the legacy GUI grid shape
- `LibraryStore.distinct_genres()` / `list_albums(AlbumFilter)` / `counts()` for reads
- GUI `load_genres` uses `LibraryStore`; full filter path injection is Phase 5

### GUI

`main.py` builds `MusicLibraryApp` with `DatabaseHandler` + `LibraryStore`, loads genres via the store, filters albums in SQL, loads covers, optional Spotify playlist export via OAuth + `POST /me/playlists`.

## Genre providers (Phase 2)

[`genres.py`](../genres.py) defines a small `GenreProvider` API:

| Provider | When used |
|----------|-----------|
| `ScraperApiGenreProvider` | `scraperapi.use` is yes and key looks set |
| `RymscraperGenreProvider` | Fallback if rymscraper imports |
| `NullGenreProvider` | Nothing else available — leave genres empty |

`rym_functions.update_rym_genres` calls `create_genre_provider(...)` and fetches per album. Failures are logged; the pipeline continues. A future RYM replacement is a new `GenreProvider` subclass + factory tweak.

## API clients (Phase 3)

Flat client modules wrap the legacy `*_functions` modules and hold Config:

| Module | Class |
|--------|--------|
| [`lastfm.py`](../lastfm.py) | `LastFmClient` |
| [`spotify.py`](../spotify.py) | `SpotifyClient` (also owns `/me/playlists` writes) |
| [`musicbrainz.py`](../musicbrainz.py) | `MusicBrainzClient` |

The GUI playlist export uses `SpotifyClient`. CLI updates go through `UpdatePipeline`; step bodies still call many legacy `*_functions` helpers.

## Planned next phases

1. ~~Config + Database~~
2. ~~GenreProvider seam~~
3. ~~API client classes~~
4. ~~LibraryStore + light dataclasses + UpdatePipeline~~ **(this phase)**
5. GUI injected with config/store (filter path via `LibraryStore`; less globals)
6. Requirements / README hygiene + parity checklist

## Design rules

- **Default to the simplest design that stays clear**
- Add structure when it buys testability or safer integration boundaries
- Do not reintroduce empty `core/` / `services/` / `ui/` trees without real code
- Existing `MusicLibrary.db` schema stays compatible (`genre` column, etc.)

## Related docs

- [Quickstart](QUICKSTART.md)
- [API reference](API.md)
- [Audit log](../AUDIT.md)
