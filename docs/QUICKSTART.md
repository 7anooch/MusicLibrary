# Quickstart

Get Music Library running for day-to-day use (GUI + optional updates).

## Requirements

- Python 3.8+
- A populated (or empty) SQLite database file
- API keys in `keys.json` (copy from `keys_template.json`)

Install dependencies:

```bash
pip install -r requirements.txt
```

Optional:

- **Last.fm Pro** on the account that owns your API key (required to *read* scrobbles via API as of Dec 2026)
- **Spotify** developer app with redirect URI `http://127.0.0.1:8080/callback`
- **rymscraper** / ScraperAPI — optional; the app runs without them and leaves genres empty when scrape fails

## Configure

```bash
cp keys_template.json keys.json
# edit keys.json with your Last.fm / Spotify / optional ScraperAPI / Discogs values
```

Important Spotify settings:

- Dashboard redirect URI must be exactly `http://127.0.0.1:8080/callback` (not `localhost`)
- Set `"use": "yes"` under `spotify` if you want Spotify features

Paths (optional):

| Variable | Purpose |
|----------|---------|
| `MUSICLIBRARY_KEYS` | Path to `keys.json` (default: `./keys.json`) |
| `MUSICLIBRARY_DB` | Overrides `database.name` from keys |

Example using keys/DB from another folder:

```bash
export MUSICLIBRARY_KEYS=/path/to/new/keys.json
export MUSICLIBRARY_DB=/path/to/new/MusicLibrary.db
python main.py
```

## Run the GUI

```bash
python main.py
```

Filter albums by genre, year, scrobbles, etc. Cover art loads from URLs stored in the DB.

### Save filtered albums to a Spotify playlist

1. Apply filters so the list shows what you want
2. Use **Save to Spotify**
3. Complete browser login / consent if prompted

**Note:** Playlist export uses `SpotifyClient` and falls back from `spotify_uri` to converting `spotify_url`, so albums with only a Spotify URL should populate tracks.

## Update the database

```bash
python musiclib.py          # setup / scheduled-style update path
python musiclib.py --update # force update
python musiclib.py --reset  # reset executed-function tracking
python musiclib.py --import_csv
```

First-time and incremental updates can take a long time (Last.fm history, Spotify saved albums, MusicBrainz, optional RYM). The pipeline resumes via `executed_functions` / `setup_functions` tables.

Genres are **multi-source**. Album columns: `genre_rym` (preferred; legacy `genre` mirrors it), `genre_musicbrainz`, `genre_discogs`, `genre_lastfm`. Spotify genres are **artist-level** (`artists.genre_spotify`) and are not copied onto albums. Configure fetch order in `keys.json` under `"genres"`. Providers live in `musiclibrary.genres`; failures never stop the rest of the update. In the GUI, switch **Genre source** to filter/view by one taxonomy at a time (Spotify mode filters albums via their artist’s Spotify genres).

CLI updates run through `UpdatePipeline` (`musiclibrary.pipeline`), which still delegates to the existing `functions.main` behavior.

## Smoke checks

```bash
python -c "from musiclibrary.config import get_config; c=get_config(); print(c.database_name, c.use_spotify)"
python -c "from musiclibrary.database import Database; d=Database.from_config(); print(d.connect()); d.close()"
python -c "from musiclibrary.library import LibraryStore; s=LibraryStore.from_config(); print(s.counts()); s.close()"
```

Full parity walkthrough: [PARITY.md](PARITY.md).

Optional CSV export (no side effects on import):

```bash
python export_csv.py
```

## More documentation

- [Architecture](ARCHITECTURE.md) — how the project is structured and how pieces interact
- [API reference](API.md) — `Config`, `Database`, store, pipeline, clients
- [Parity checklist](PARITY.md) — feature-parity smoke list
- [AUDIT.md](../AUDIT.md) — known broken / deferred integrations (RYM, etc.)
