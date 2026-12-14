# Music Library

Local library built from Last.fm (and optionally Spotify), with multi-source genres and a PyQt UI to **filter by genre** (hierarchy tree, network explorer, related expansion — see [Genre graph](docs/GENRE_GRAPH.md)).

![image](https://github.com/7anooch/MusicLibrary/assets/129010989/4306824f-9e66-4c95-a706-8cee3ccfd5b0)

## Documentation

| Doc | Audience |
|-----|----------|
| **[Quickstart](docs/QUICKSTART.md)** | Install, keys, run GUI / updates |
| **[Genre graph](docs/GENRE_GRAPH.md)** | Genre DAG, tree, network playground, related filters |
| **[Album aliases](docs/ALBUM_ALIASES.md)** | Canonical albums, variants, backfill |
| **[Architecture](docs/ARCHITECTURE.md)** | Package layout and runtime flow |
| **[API reference](docs/API.md)** | `Config`, `Database`, clients, store, pipeline |
| **[Parity checklist](docs/PARITY.md)** | Smoke tests vs baseline |
| **[AUDIT.md](AUDIT.md)** | What works / breaks on current APIs |

## Quick start

```bash
pip install -r requirements.txt
cp keys_template.json keys.json   # then edit keys.json
python main.py                    # GUI
python musiclib.py --update       # database update (when ready)
```

Spotify Developer Dashboard redirect URI must be:

```text
http://127.0.0.1:8080/callback
```

(not `localhost`). Last.fm **read** APIs currently require Pro on the key owner’s account. RYM scraping is optional; the app continues if it fails.

See [Quickstart](docs/QUICKSTART.md) for env vars (`MUSICLIBRARY_KEYS`, `MUSICLIBRARY_DB`) and details. After setup, walk through [Parity](docs/PARITY.md).

## Project layout

```text
main.py                 # GUI entry
musiclib.py             # CLI update entry
export_csv.py           # optional TSV export CLI
musiclibrary/
  config.py             # Config + get_config()
  database.py           # Database sqlite wrapper
  models.py             # Album / Artist / Track
  library.py            # LibraryStore + AlbumFilter
  genres.py             # GenreProvider
  genre_graph.py        # Library-inferred genre DAG
  album_identity.py     # Canonical album + aliases
  pipeline.py           # UpdatePipeline
  update.py             # update orchestration
  db/                   # SQL helpers (core, albums, artists, cleanup, text, import_csv)
  lastfm.py             # LastFmClient + Last.fm ops
  spotify.py            # SpotifyClient + Spotify ops
  musicbrainz.py        # MusicBrainzClient + MB/Discogs ops
  rym.py                # RYM genre update loop
  gui/
    app.py              # MusicLibraryApp
    genre_tree.py       # Checkable genre DAG
    genre_graph_editor.py
    genre_network_view.py
    db_handler.py       # GUI DB shim
docs/
```

## Beginner install (Windows)

On macOS/Linux, skip steps 1–2 and use your normal terminal instead of Git Bash.

1. Install [Python](https://www.python.org/downloads/windows/) (check “Add Python to PATH”).
2. Install [Git for Windows](https://gitforwindows.org/) (keep “Git Bash Here”).
3. Clone this repo, then:

   ```bash
   ./install.sh
   cp keys_template.json keys.json
   ```

4. Edit `keys.json` with your API keys. Spotify callback: `http://127.0.0.1:8080/callback`.

5. Run `python musiclib.py` to build/update the DB (can take a long time) and `python main.py` for the GUI.

ScraperAPI is optional (`scraperapi.use`). Without a working RYM path, genres already in the DB still filter in the UI; new genres may stay empty.

## Status

OOP refactor + structure cleanup: code lives under `musiclibrary/`. Prefer client classes / `LibraryStore` / `UpdatePipeline` for new call sites. See [Architecture](docs/ARCHITECTURE.md) and [Parity](docs/PARITY.md).
