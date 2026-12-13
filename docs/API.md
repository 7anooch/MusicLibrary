# Developer API reference

API surface through **Phase 6**. Pipeline step bodies remain largely procedural inside `*_functions`; prefer the classes below for new call sites. See also [PARITY.md](PARITY.md).

---

## `config` — application settings

**Module:** [`config.py`](../config.py)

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
from config import Config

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
from config import get_config, reset_config

cfg = get_config()
cfg = get_config(reload=True)  # re-read file
reset_config()                 # clear singleton (tests)
```

### `reset_config() -> None`

Clear the singleton. Intended for tests.

---

## `database` — SQLite helper

**Module:** [`database.py`](../database.py)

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
from database import Database
from config import get_config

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

**Module:** [`db_handler.py`](../db_handler.py)

### `DatabaseHandler(db_path=None)`

Used by `main.MusicLibraryApp`. Wraps `Database`.

| Method | Description |
|--------|-------------|
| `connect_db()` | Ensure connection |
| `get_albums()` | `SELECT artist_name, album_name, genre, release_year, scrobble_count` |
| `close()` | Close underlying `Database` |

Prefer `database.Database` in new code.

---

## `genres` — genre providers (Phase 2)

**Module:** [`genres.py`](../genres.py)

### `GenreProvider` (abstract)

| Member | Description |
|--------|-------------|
| `name` | Short id for logs (`scraperapi`, `rymscraper`, `null`) |
| `available() -> bool` | Whether the provider can run |
| `fetch_genres(artist, album, *, urls=None) -> str \| None` | Comma-separated genres, or `None` |
| `close()` | Release resources (e.g. browser) |

Supports context manager (`with provider: ...`).

### Implementations

| Class | Notes |
|-------|--------|
| `NullGenreProvider` | `available()` is False; always returns `None` |
| `ScraperApiGenreProvider(api_key)` | Uses ScraperAPI + RYM HTML selectors; needs `urls` |
| `RymscraperGenreProvider()` | Optional dependency; search by artist/album name |

### `create_genre_provider(config=None, *, prefer_scraperapi=None) -> GenreProvider`

Factory used by the update pipeline:

1. ScraperAPI if preferred/enabled and key present  
2. Else rymscraper if importable  
3. Else `NullGenreProvider`

```python
from genres import create_genre_provider

with create_genre_provider() as provider:
    print(provider.name, provider.available())
    print(provider.fetch_genres("Radiohead", "OK Computer", urls=[
        "https://rateyourmusic.com/release/album/radiohead/ok-computer/",
    ]))
```

### Pipeline hook

`rym_functions.update_rym_genres(conn, use_scraperapi=False, provider=None)`  
builds a provider (unless one is injected) and updates rows with empty `genre`.

---

## Entry points

### `python main.py`

Loads config via `get_config()`, opens `DatabaseHandler` + `LibraryStore`, injects both (and `Config`) into `MusicLibraryApp`, starts PyQt5 GUI. Album filters use `AlbumFilter` / `LibraryStore.list_albums`.

### `python musiclib.py [--update] [--import_csv] [--reset]`

Loads config, opens `Database(..., isolation_level=None)`, registers
`IGNORE_PARENTHESIS_AND_BRACKETS`, then runs `UpdatePipeline.from_config(...).run(...)`.

---

## `models` / `library` / `pipeline` — domain layer (Phase 4)

### `Album` / `Artist` / `Track` ([`models.py`](../models.py))

Plain dataclasses. Use `Album.from_row(row, columns)`, `to_dict()`, and `Album.display_tuple()` for the legacy GUI grid shape `(artist_name, album_name, cover_art_url, spotify_url, spotify_uri)`.

### `LibraryStore` / `AlbumFilter` ([`library.py`](../library.py))

| Method | Description |
|--------|-------------|
| `distinct_genres()` | Sorted unique genres from `albums.genre` |
| `list_albums(AlbumFilter)` | Filtered album list as `Album` models |
| `get_album(id)` / `list_artists()` / `tracks_for_album(...)` | Point reads |
| `counts()` | Table row counts |

```python
from library import LibraryStore, AlbumFilter

store = LibraryStore.from_config()
print(store.counts())
print(len(store.distinct_genres()))
albums = store.list_albums(AlbumFilter(genres=["shoegaze"], saved_only=True))
print(albums[0].display_tuple() if albums else "none")
store.close()
```

### `UpdatePipeline` ([`pipeline.py`](../pipeline.py))

```python
from pipeline import UpdatePipeline

UpdatePipeline.from_config().run(update=True)  # same as musiclib.py --update
```

Delegates to `functions.main` with `config.database_name`.

---

## `lastfm` / `spotify` / `musicbrainz` — API clients (Phase 3)

### `LastFmClient` ([`lastfm.py`](../lastfm.py))

| Method | Wraps |
|--------|--------|
| `fetch_and_save_scrobbles(conn)` | First-time full history |
| `fetch_scrobbles(conn, from_timestamp=…)` | Incremental update fetch |
| `update_release_years(conn)` | Album years from Last.fm |
| `update_cover_arts(conn)` / `update_artist_images(conn)` | Imagery |

```python
from lastfm import LastFmClient
client = LastFmClient.from_config()
# client.fetch_and_save_scrobbles(conn)
```

### `SpotifyClient` ([`spotify.py`](../spotify.py))

| Method | Notes |
|--------|--------|
| `authorize()` | Interactive OAuth via legacy helper |
| `save_saved_albums_to_db(conn)` | Library import |
| `create_playlist(name, …)` | `POST /me/playlists` |
| `add_playlist_items(playlist_id, uris)` | `POST /playlists/{id}/items` |
| `get_album_tracks(album_id_or_uri)` | Track URIs for playlist fill |
| `url_to_uri(url)` | Convert open.spotify.com album links |

GUI playlist export constructs a client with a spotipy access token.

### `MusicBrainzClient` ([`musicbrainz.py`](../musicbrainz.py))

| Method | Notes |
|--------|--------|
| `update_album_mbids(conn)` / `update_release_info(conn)` | DB enrichment |
| `get_cover_art_url` / `get_release_year` | Lookups |
| `get_discogs_*` | Discogs helpers still used as fallback |

## Legacy modules

Still hold most pipeline SQL/HTTP details:

- `functions.py` — orchestration (`main`, `update_databases`, `first_time_functions`, …); called via `UpdatePipeline`
- `db_functions.py` — SQL helpers
- `lastfm_functions.py`, `spotify_functions.py`, `musicbrainz_functions.py`, `rym_functions.py`

Prefer `LibraryStore` / clients / `UpdatePipeline` for new call sites; prefer `get_config()` / `Database` for settings and connections.

---

## Minimal examples

### Read config and open DB

```python
from config import get_config
from database import Database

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

from config import reset_config, get_config
from database import Database

reset_config()
cfg = get_config()
with Database.from_config(cfg) as db:
    print(db.execute("SELECT COUNT(*) FROM artists").fetchone())
```
