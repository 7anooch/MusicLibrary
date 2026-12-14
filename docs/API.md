# Developer API reference

API surface in the `musiclibrary` package. Pipeline step bodies remain largely procedural in `musiclibrary.update` / domain modules; prefer the classes below for new call sites. See also [PARITY.md](PARITY.md).

---

## `config` — application settings

**Module:** [`musiclibrary/config.py`](../musiclibrary/config.py)

### Environment

| Name | Default | Description |
|------|---------|-------------|
| `MUSICLIBRARY_KEYS` | `keys.json` | Path to the JSON settings file |
| `MUSICLIBRARY_DB` | *(from keys `database.name`)* | Override database file path |

### `Config`

Dataclass holding typed settings parsed from keys JSON.

#### Fields

| Field | Type | Description |
|-------|------|-------------|
| `path` | `Path` | Absolute path of the loaded keys file |
| `raw` | `dict` | Full JSON object (not printed in `repr`) |
| `spotify_client_id` | `str` | Spotify app client id |
| `spotify_client_secret` | `str` | Spotify app secret |
| `spotify_redirect_uri` | `str` | OAuth redirect (localhost normalized to 127.0.0.1) |
| `spotify_scope` | `str` | Space-separated OAuth scopes |
| `use_spotify` | `bool` | True when keys `spotify.use` is `"yes"` |
| `lastfm_api_key` | `str` | Last.fm API key |
| `lastfm_secret` | `str` | Last.fm shared secret |
| `lastfm_user` | `str` | Last.fm username |
| `database_name` | `str` | SQLite path (after env override) |
| `scraperapi_key` | `str` | ScraperAPI key (optional) |
| `use_scraperapi` | `bool` | True when `scraperapi.use` is `"yes"` |
| `discogs_token` | `str` | Discogs token (optional) |
| `criteria_to_keep` | `dict` | Album cleanup thresholds from keys |

#### `Config.load(path=None) -> Config`

Load and parse a keys file.

```python
from musiclibrary.config import Config

cfg = Config.load()                    # default path / MUSICLIBRARY_KEYS
cfg = Config.load("/path/to/keys.json")
print(cfg.use_spotify, cfg.database_name)
```

**Raises:** `FileNotFoundError`, `json.JSONDecodeError`, `KeyError` (missing required sections).

#### `Config.section(name) -> dict`

Return a copy of a raw top-level JSON section (`"spotify"`, `"criteria_to_keep"`, …).

### `get_config(path=None, *, reload=False) -> Config`

Process-wide singleton. First call loads; later calls reuse the instance unless `reload=True` or a new `path` is passed.

```python
from musiclibrary.config import get_config, reset_config

cfg = get_config()
cfg = get_config(reload=True)  # re-read file
reset_config()                 # clear singleton (tests)
```

### `reset_config() -> None`

Clear the singleton. Intended for tests.

---

## `database` — SQLite helper

**Module:** [`musiclibrary/database.py`](../musiclibrary/database.py)

### `Database`

Thin wrapper around `sqlite3.Connection`. Does **not** implement schema or domain queries yet.

#### Constructor

```python
Database(path, *, isolation_level="", row_factory=None)
```

| Argument | Description |
|----------|-------------|
| `path` | Database file path |
| `isolation_level` | Passed to `sqlite3.connect`. Use `None` for autocommit (legacy CLI). Default `""` = normal transactions |
| `row_factory` | Optional factory such as `sqlite3.Row` |

#### `Database.from_config(config=None, **kwargs) -> Database`

Use `config.database_name` (or `get_config()`).

```python
from musiclibrary.database import Database
from musiclibrary.config import get_config

db = Database.from_config()
db = Database.from_config(get_config(), isolation_level=None)
```

#### Connection methods

| Method | Description |
|--------|-------------|
| `connect() -> Connection` | Open if needed; return connection |
| `connection` | Property alias for `connect()` |
| `cursor() -> Cursor` | Cursor on the open connection |
| `execute(sql, params=())` | Execute one statement |
| `executemany(sql, seq)` | Execute many |
| `commit()` | Commit if connected |
| `close()` | Close and clear handle |
| `create_function(name, narg, func)` | Register a Python UDF |

#### Context manager

```python
with Database.from_config() as db:
    db.execute("SELECT COUNT(*) FROM albums")
# commits on success, then closes
```

---

## `db_handler` — GUI compatibility

**Module:** [`musiclibrary/gui/db_handler.py`](../musiclibrary/gui/db_handler.py)

### `DatabaseHandler(db_path=None)`

Used by `main.MusicLibraryApp`. Wraps `Database`.

| Method | Description |
|--------|-------------|
| `connect_db()` | Ensure connection |
| `get_albums()` | `SELECT artist_name, album_name, genre, release_year, scrobble_count` |
| `close()` | Close underlying `Database` |

Prefer `database.Database` in new code.

---

## `genres` — genre providers (Phase 2 + multi-source)

**Module:** [`musiclibrary/genres.py`](../musiclibrary/genres.py)

Album sources write separate columns (`genre_rym`, `genre_musicbrainz`, `genre_discogs`, `genre_lastfm`). Legacy `albums.genre` mirrors `genre_rym`. Spotify genres are artist-level only (`artists.genre_spotify`).

### `GenreProvider` (abstract)

| Member | Description |
|--------|-------------|
| `name` | Short id for logs |
| `available() -> bool` | Whether the provider can run |
| `fetch_genres(artist, album, *, urls=None, mbid=None) -> str \| None` | Comma-separated genres, or `None` |
| `close()` | Release resources (e.g. browser) |

### Implementations

| Class | Notes |
|-------|--------|
| `NullGenreProvider` | `available()` is False; always returns `None` |
| `ScraperApiGenreProvider(api_key)` | RYM via ScraperAPI; needs `urls` |
| `RymscraperGenreProvider()` | Optional dependency; search by artist/album |
| `MusicBrainzGenreProvider()` | Release/release-group genres (uses `mbid` when present) |
| `DiscogsGenreProvider(token)` | Release `genre` + `style` |
| `LastFmGenreProvider(api_key)` | Album top tags |

### Factories / fill helpers

- `create_genre_provider(...)` — RYM provider (ScraperAPI → rymscraper → null)
- `create_album_genre_provider(source, ...)` — provider for one album source key
- `fill_album_genres(conn, source, ...)` — empty-only fill for one album column
- `fill_genres_interleaved(conn, sources, ...)` — round-robin empty-only fills across MB/Discogs/Last.fm (+ optional Spotify artists)
- `fill_spotify_artist_genres(conn, access_token)` — empty-only `artists.genre_spotify` (used when interleave is off)
- `update_configured_genres(conn, config, ...)` — interleaved API fills by default (`genres.interleave`), then sequential RYM

```python
from musiclibrary.genres import create_genre_provider, create_album_genre_provider

with create_genre_provider() as provider:
    print(provider.name, provider.available())

lfm = create_album_genre_provider("lastfm")
print(lfm.fetch_genres("Radiohead", "OK Computer"))
```

### Pipeline hook

`update_configured_genres` (from the update pipeline) fills configured album sources and Spotify artist genres.  
`musiclibrary.rym.update_rym_genres` still fills empty `genre_rym` (+ mirrors `genre`).

---

## Entry points

### `python main.py`

Thin entry: `get_config()`, `DatabaseHandler`, `LibraryStore`, `MusicLibraryApp` from `musiclibrary.gui`.

### `python musiclib.py [--update] [--import_csv] [--reset]`

Thin entry: `UpdatePipeline.from_config(...).run(...)`, then prints table counts via `LibraryStore`.

---

## `models` / `library` / `pipeline` — domain layer (Phase 4)

### `Album` / `Artist` / `Track` ([`musiclibrary/models.py`](../musiclibrary/models.py))

Plain dataclasses. Use `Album.from_row(row, columns)`, `to_dict()`, and `Album.display_tuple()` for the legacy GUI grid shape `(artist_name, album_name, cover_art_url, spotify_url, spotify_uri)`.

### Album identity ([`musiclibrary/album_identity.py`](../musiclibrary/album_identity.py))

Canonical album + aliases (replaces destructive `clean_*_album_names`). End-to-end: [ALBUM_ALIASES.md](ALBUM_ALIASES.md).

| Helper | Description |
|--------|-------------|
| `artist_key` / `alias_key` / `propose_canonical_title` / `propose_title_key` | Normalize / edition-strip for matching |
| `ensure_album_alias_tables(conn)` | Idempotent `album_aliases` schema |
| `register_alias` / `find_album_id_by_alias` / `resolve_album` | Lookup or create canonical row |
| `backfill_album_aliases` / `rebuild_album_aliases_from_config` | Seed aliases + merge proposed-key groups |
| CLI | `python musiclib.py --backfill-album-aliases` |

Ingest: `append_and_update_albums` and `update_saved_spotify_albums` call `resolve_album`.

### `LibraryStore` / `AlbumFilter` ([`musiclibrary/library.py`](../musiclibrary/library.py))

| Method | Description |
|--------|-------------|
| `distinct_genres(source="rym")` | Sorted unique genres for a source (`rym` / `musicbrainz` / `discogs` / `lastfm` / `spotify`) |
| `ensure_genre_graph(source)` / `load_genre_graph(source)` | Library-inferred genre DAG (`GenreGraph`) |
| `genre_presence(source, AlbumFilter)` | Genre tokens present under non-genre filters (for greying the tree) |
| `albums_for_genres(source, names, limit=…)` | Capped album list for genre tokens |
| `expand_related_genres(source, names)` | Union of names + 1-hop related (uses `Config.genre_related_min_weight`) |
| `suggest_related_genres(source, selected, limit=…)` | Top related genres not already selected |
| `jaccard_similar_albums(source, seed_albums, …)` | Genre-token Jaccard neighbors of a seed set |
| `list_albums(AlbumFilter)` | Filtered album list as `Album` models; `AlbumFilter.genre_source` selects column or Spotify artist join |
| `get_album(id)` / `list_artists()` / `tracks_for_album(...)` | Point reads |
| `counts()` | Table row counts |

```python
from musiclibrary.library import LibraryStore, AlbumFilter

store = LibraryStore.from_config()
print(store.counts())
print(len(store.distinct_genres("rym")))
albums = store.list_albums(
    AlbumFilter(genres=["shoegaze"], genre_source="rym", saved_only=True)
)
print(albums[0].display_tuple() if albums else "none")
store.close()
```

### Genre graph ([`musiclibrary/genre_graph.py`](../musiclibrary/genre_graph.py))

End-to-end guide: [GENRE_GRAPH.md](GENRE_GRAPH.md).

**`GenreGraph` methods**

| Method | Description |
|--------|-------------|
| `roots()` / `descendants(name)` | Hierarchy navigation |
| `neighbors(name, include_related=True)` | 1-hop parents/children (+ related) |
| `related_weighted(name, min_weight=0)` | Related neighbors sorted by weight |
| `expand_related(names, min_weight=5)` | Seed set ∪ 1-hop related |
| `hierarchy_edges()` / `related_edges(min_weight=…)` | Edge lists for viz |

**Persistence / overrides**

- `rebuild_genre_graph(conn, source)` / `rebuild_from_config(source)` — infer hierarchy + related, apply overrides, persist + JSON export
- `add_parent_edge` / `remove_parent_edge` / `reparent` / `mark_as_root` — user overrides
- CLI: `python musiclib.py --rebuild-genre-graph --source rym`
- Config: `genres.related_min_weight` → `Config.genre_related_min_weight` (default 5)

**GUI classes**

| Class | Module | Role |
|-------|--------|------|
| `GenreTreeWidget` | `gui/genre_tree.py` | Multi-select DAG (click branch / Ctrl-toggle); context menu related/descendants |
| `GenreGraphEditor` | `gui/genre_graph_editor.py` | Manual hierarchy overrides |
| `GenreNetworkDialog` | `gui/genre_network_view.py` | Phase B playground; Apply as filter |

### `UpdatePipeline` ([`musiclibrary/pipeline.py`](../musiclibrary/pipeline.py))

```python
from musiclibrary.pipeline import UpdatePipeline

UpdatePipeline.from_config().run(update=True)  # same as musiclib.py --update
```

Delegates to `functions.main` with `config.database_name`.

---

## `lastfm` / `spotify` / `musicbrainz` — API clients (Phase 3)

### `LastFmClient` ([`musiclibrary/lastfm.py`](../musiclibrary/lastfm.py))

| Method | Wraps |
|--------|--------|
| `fetch_and_save_scrobbles(conn)` | First-time full history |
| `fetch_scrobbles(conn, from_timestamp=…)` | Incremental update fetch |
| `update_release_years(conn)` | Album years from Last.fm |
| `update_cover_arts(conn)` / `update_artist_images(conn)` | Imagery |

```python
from musiclibrary.lastfm import LastFmClient
client = LastFmClient.from_config()
# client.fetch_and_save_scrobbles(conn)
```

### `SpotifyClient` ([`musiclibrary/spotify.py`](../musiclibrary/spotify.py))

| Method | Notes |
|--------|--------|
| `authorize()` | Interactive OAuth via legacy helper |
| `save_saved_albums_to_db(conn)` | Library import |
| `create_playlist(name, …)` | `POST /me/playlists` |
| `add_playlist_items(playlist_id, uris)` | `POST /playlists/{id}/items` |
| `get_album_tracks(album_id_or_uri)` | Track URIs for playlist fill |
| `url_to_uri(url)` | Convert open.spotify.com album links |

GUI playlist export constructs a client with a spotipy access token.

### `MusicBrainzClient` ([`musiclibrary/musicbrainz.py`](../musiclibrary/musicbrainz.py))

| Method | Notes |
|--------|--------|
| `update_album_mbids(conn)` / `update_release_info(conn)` | DB enrichment |
| `get_cover_art_url` / `get_release_year` | Lookups |
| `get_discogs_*` | Discogs helpers still used as fallback |

## Legacy modules

Still hold most pipeline SQL/HTTP details:

- `musiclibrary.update` — orchestration (`main`, `update_databases`, …); called via `UpdatePipeline`
- `musiclibrary.db` — SQL helpers
- Domain ops live beside clients in `lastfm` / `spotify` / `musicbrainz` / `rym`

Prefer `LibraryStore` / clients / `UpdatePipeline` for new call sites (`from musiclibrary...`).

---

## Minimal examples

### Read config and open DB

```python
from musiclibrary.config import get_config
from musiclibrary.database import Database

cfg = get_config()
print("DB:", cfg.database_name)
print("Spotify enabled:", cfg.use_spotify)
print("Redirect:", cfg.spotify_redirect_uri)

db = Database.from_config(cfg)
cur = db.execute("SELECT COUNT(*) FROM albums")
print("albums:", cur.fetchone()[0])
db.close()
```

### Override paths for a one-off script

```python
import os
os.environ["MUSICLIBRARY_KEYS"] = "/path/to/keys.json"
os.environ["MUSICLIBRARY_DB"] = "/path/to/MusicLibrary.db"

from musiclibrary.config import reset_config, get_config
from musiclibrary.database import Database

reset_config()
cfg = get_config()
with Database.from_config(cfg) as db:
    print(db.execute("SELECT COUNT(*) FROM artists").fetchone())
```
