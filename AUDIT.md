# Phase A audit: `main` @ `316a52c`

- Date: 2026-12-12
- Method: clean git worktree `_main_audit` on `main`; live API checks with keys from `../new/keys.json`; GUI/DB checks against `../new/MusicLibrary.db` (7410 albums).
- Status legend: **works** | **clunky** | **broken** | **not tested** (needs interactive OAuth / long run)

## Executive summary

`main` is **not healthy as an updater**, but **the genre-filter GUI still works** against an existing populated database.

Highest-severity live breakages:

1. **Last.fm read API requires Pro** (since ~2026-12-01). `user.getrecenttracks`, `album.getinfo`, `artist.getinfo` all return error 33 — this blocks the core update pipeline.
2. **RYM scraping is broken** both direct (403) and via ScraperAPI (500; protected domain / needs premium flags). `rymscraper` is missing and hard-imported, so update modules fail to import.
3. **Spotify playlist create** via spotipy still posts to removed `POST /users/{id}/playlists`. Catalog reads still work. User-library reads need OAuth (not fully live-tested here).
4. Workspace `keys.json` / empty `MusicLibrary.db` under `refactorbranch` are **not** a usable install — real keys/DB live under `musiclibrary/new/`.

---

## Inventory

| Area | Status | Evidence / notes | Fix before refactor? |
|------|--------|------------------|----------------------|
| Fresh import of update stack (`functions`, `*_functions`, `musiclib`) | **broken** | `ModuleNotFoundError: rymscraper` via top-level imports | **Y** — make optional immediately |
| `main.py` GUI import (no rym path) | **works** | Imports with anaconda env + PyQt5 | — |
| `requirements.txt` | **clunky** | Lists invalid `datetime`; omits install story for `rymscraper` git dep; bare pins | Y (hygiene) |
| Existing DB + genre GUI | **works** | Offscreen GUI: 688 genres, 7410 albums listed/filtered | — |
| Cover URLs in DB | **works** (data) | ~7366 albums have `cover_art_url` | — |
| Cover loading in GUI | **not tested** | Code path exists (`CoverLoader`); not visually verified | N |
| `--update` / scrobble fetch | **broken** | Last.fm `user.getrecenttracks` → 403 Pro Required | **Y** (policy/workaround) |
| Last.fm album/artist metadata | **broken** | `album.getinfo` / `artist.getinfo` → same Pro error | **Y** |
| Spotify app credentials | **works** | Client-credentials token 200 with `new/keys.json` | — |
| Spotify `GET /v1/albums/{id}`, search | **works** | 200 in live smoke | — |
| Spotify `GET /me/albums` | **not tested** (needs user token) | Endpoint still documented; client-credentials correctly 401 | Y to smoke with OAuth |
| Spotify OAuth redirect | **clunky / likely broken on main defaults** | `main` hardcodes `http://localhost:8080/callback`; Spotify disallows `localhost` aliases (use `127.0.0.1`). `new/keys.json` already uses `127.0.0.1` but `main.py` overwrites from keys then **forces localhost again** | **Y** |
| Spotify create playlist (GUI) | **broken** (static + spotipy source) | `spotipy.Spotify.user_playlist_create` → `POST users/{user}/playlists` (removed Feb 2026). Dead raw helper in `main.py` same URL. `playlist_add_items` already uses `/playlists/{id}/items` (OK) | **Y** if playlist save is parity |
| Spotify scopes in `new/keys.json` | **clunky** | Scope is `user-top-read user-library-read` only — **missing** `playlist-modify-public` for playlist save (though GUI hardcodes that scope in SpotifyOAuth) | Y |
| RYM via `rymscraper` | **broken** | Not installed; user reports non-functional; hard import | **Y** (optionalize); replace later |
| RYM direct HTTP | **broken** | 403 to rateyourmusic.com | — |
| RYM via ScraperAPI | **broken** (today) | 500: protected domain; suggests `premium=true` / `ultra_premium=true` | Investigate in Phase B |
| Genre filter on already-scraped data | **works** | 5735/7410 albums have `genre` in `new` DB; GUI loads DISTINCT genres | — |
| Multi-source genres (MB/Discogs/Last.fm album + Spotify artist) | **added** | Separate album `genre_*` columns; Spotify on `artists.genre_spotify`; GUI source switch | Live fill depends on APIs; Spotify artist `genres` field is deprecated/sparse |
| MusicBrainz | **clunky / flaky** | Live 503 “busy” during audit; may be transient | Retest; not proven permanently broken |
| Discogs | **not tested** | Token present in `new/keys.json` | N |
| CSV import / `--reset` | **not tested** | Code paths exist in `functions.main` | N for audit; smoke in Phase B |
| Pipeline resumability (`executed_functions`) | **clunky** | Design still present; can’t run end-to-end while Last.fm/RYM/Spotify playlist broken | — |
| Circular / star imports | **clunky** | Almost every module `from functions import *` and reloads `keys.json` | Refactor concern |
| Schema: `genre` vs AI `genres` | **works on main DBs** | Real DBs use `genre`; empty refactor DB used `genres` — do not use AI DB | — |
| `export_csv` | **clunky** | Side effect on import (“Data successfully saved…”); OK on main schema | N |

---

## Detail notes

### A1. Environment / keys / DB

- Audit worktree: `_main_audit` @ `316a52c`.
- `refactorbranch/MusicLibrary/keys.json` is **placeholders**; usable keys are in `musiclibrary/new/keys.json`.
- `refactorbranch` `MusicLibrary.db` is **empty** and schema-drifted (`genres`, `migrations`) from the AI experiment. Real libraries:
  - `new/MusicLibrary.db` — 7410 albums, 5735 with genre (used for GUI smoke)
  - larger copies under `new/everything`, `skeletrex`, etc.

### A2. Update pipeline (static)

`first_time_functions` / `update_databases` in `functions.py` still encode the full intended flow (scrobbles → populate albums/artists → Spotify saved → MB → RYM → covers). That design is sound but **cannot run** until Last.fm reads work and imports don’t require `rymscraper`.

### A3. RYM

- Hard `from rymscraper import …` in `functions.py`, `db_functions.py`, `rym_functions.py`.
- Even with ScraperAPI key + `use: yes`, RYM fetch failed (500 protected domain).
- **GUI genre filtering does not need live RYM** if the DB already has genres.

### A4. Spotify

- Credentials valid; catalog OK.
- `main.py` line 23 forces `SPOTIFY_REDIRECT_URI = 'http://localhost:8080/callback'` after reading keys — fights the fixed `127.0.0.1` in `new/keys.json`.
- Playlist create path needs migration to `POST /me/playlists` (or newer spotipy).
- Interactive user OAuth for `/me/albums` **not completed** in this audit (requires browser paste).

### A5. GUI

- Constructs offscreen; loads genres; lists all albums with empty filters.
- Primary product value (filter library by genre) **still usable offline** on existing data.
- Playlist button likely broken when clicked (spotipy + possible scope/redirect issues).

### A6. Last.fm Pro (new since Dec 2026)

Reading scrobbles/metadata via API now requires the **API key owner** to have Last.fm Pro. Scrobbling-only methods stay free; this app is a **reader**, so it is in the paid bucket unless we change data source (e.g. ListenBrainz, manual CSV export, or user pays for Pro).

---

## Recommended Phase B priorities (must-fix vs defer)

**Decided:**
- Last.fm: Pro API key (confirmed working against `new/keys.json`).
- RYM: optional skip-on-failure; empty genres OK for now; keep provider seam for later.
- Dev: placeholder keys/DB on refactorbranch is intentional; live secrets/DBs may live under `musiclibrary/new/`.

**Phase B code (branch `phase-b-stabilize` in `_main_audit` worktree) — done in code:**

1. Optionalize `rymscraper` / skip-on-failure RYM — **done** (imports OK without rymscraper).
2. Spotify redirect: stop forcing `localhost`; normalize to `127.0.0.1` — **done**.
3. Playlist create → `POST /me/playlists` — **done** in GUI path.

**Still needs your interactive smoke (browser):**

1. In Spotify Developer Dashboard, ensure redirect URI is exactly `http://127.0.0.1:8080/callback` (not `localhost`).
2. From `_main_audit` with real `keys.json` (e.g. copy from `musiclibrary/new/`): run `python main.py`, try “save to Spotify playlist” once, and/or run an update with Spotify enabled to paste the OAuth redirect URL when prompted.
3. Confirm saved-albums fetch with a user token after that OAuth.

**Defer (post-parity / integration pass):**

- Restoring live RYM scraping / ScraperAPI premium tuning.
- MusicBrainz flakiness hardening.
- Cleaning star-imports / regex warnings / `export_csv` import side effects (handle during OOP).
- UX polish.

---

## Parity baseline (updated)

- **Guaranteed:** browse/filter existing SQLite library by genre in the GUI; app runs without RYM.
- **In scope once Phase B Spotify fixes land:** Last.fm `--update` with Pro key; Spotify saved albums + playlist export.
- **Out of scope for first runnable cut:** fetching new RYM genres (leave empty; provider seam retained).

## Phase 1 note (2026-12-12)

Introduced `config.Config` / `get_config()` and `database.Database`; entry points and modules read settings through Config. Docs: `docs/QUICKSTART.md`, `docs/ARCHITECTURE.md`, `docs/API.md`. Pipeline SQL still procedural — next phase is GenreProvider.

## Phase 2 note (2026-12-12)

Added `genres.GenreProvider` (`ScraperApiGenreProvider`, `RymscraperGenreProvider`, `NullGenreProvider`) and `create_genre_provider()`. `rym_functions.update_rym_genres` uses the factory; failures leave genres empty. Next: API client classes.

## Phase 3 note (2026-12-12)

Added `LastFmClient`, `SpotifyClient`, `MusicBrainzClient`. GUI playlist export uses `SpotifyClient` and derives album URIs from `spotify_url` when `spotify_uri` is missing. Pipeline still mostly calls `*_functions` directly until Phase 4.

## Phase 4 note (2026-12-12)

Added `models` (`Album`/`Artist`/`Track`), `LibraryStore`/`AlbumFilter`, and `UpdatePipeline`. CLI updates go through the pipeline wrapper; GUI genre load uses the store. Album-grid SQL filter path remains in `main.py` until Phase 5.

## Phase 5 note (2026-12-12)

GUI injects `Config` + `LibraryStore`. `update_album_list` builds `AlbumFilter` and uses `list_albums` / `display_tuple` (no inline filter SQL). Spotify playlist OAuth reads from `self.config`. Next: Phase 6 hygiene + parity checklist.

## Phase 6 note (2026-12-12)

Hygiene + parity close-out: fixed `requirements.txt` (dropped invalid `datetime`; documented optional rymscraper), refreshed README/`keys_template`, `export_csv` only runs under `__main__`, removed dead GUI Spotify helpers, raw-string regex cleanup in `db_functions`, added [docs/PARITY.md](docs/PARITY.md). OOP refactor cut complete; deferred: live RYM, star-import cleanup.


## Structure cleanup note (2026-12-13)

Moved code into `musiclibrary/` package; merged client façades with former `*_functions` modules (`lastfm` / `spotify` / `musicbrainz`); renamed `functions`→`update`, `db_functions`→`db`, `rym_functions`→`rym`; GUI under `musiclibrary.gui`. Explicit imports replace circular star-imports / `_pull_sibling_exports`. Root keeps thin `main.py` / `musiclib.py` entries.

## db package split (2026-12-13)

Split monolithic `musiclibrary/db.py` into `musiclibrary/db/` (`core`, `albums`, `artists`, `cleanup`, `text`, `import_csv`) with `__init__.py` re-exports so `from musiclibrary.db import …` stays stable.
