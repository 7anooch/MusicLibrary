# Music Library

Local library built from Last.fm (and optionally Spotify), with genres from RateYourMusic when available, and a PyQt UI to **filter by genre**.

![image](https://github.com/7anooch/MusicLibrary/assets/129010989/4306824f-9e66-4c95-a706-8cee3ccfd5b0)

## Documentation

| Doc | Audience |
|-----|----------|
| **[Quickstart](docs/QUICKSTART.md)** | Install, keys, run GUI / updates |
| **[Architecture](docs/ARCHITECTURE.md)** | Structure after the OOP refactor (Phase 1+) |
| **[API reference](docs/API.md)** | `Config`, `Database`, entry points |
| **[AUDIT.md](AUDIT.md)** | What works / breaks on current APIs |

## Quick start

```bash
pip install -r requirements.txt
cp keys_template.json keys.json   # then edit keys.json
python main.py                    # GUI
python musiclib.py --update       # database update
```

Spotify Developer Dashboard redirect URI must be:

```text
http://127.0.0.1:8080/callback
```

(not `localhost`). Last.fm **read** APIs currently require Pro on the key owner’s account. RYM scraping is optional; the app continues if it fails.

See [Quickstart](docs/QUICKSTART.md) for env vars (`MUSICLIBRARY_KEYS`, `MUSICLIBRARY_DB`) and details.

## Project layout (Phase 1)

```text
config.py           # Config + get_config()
database.py         # Database sqlite wrapper
genres.py           # GenreProvider (ScraperAPI / rymscraper / null)
lastfm.py           # LastFmClient
spotify.py          # SpotifyClient
musicbrainz.py      # MusicBrainzClient
db_handler.py       # GUI-facing helper over Database
main.py             # GUI
musiclib.py         # CLI updates
functions.py        # update orchestration (legacy procedural)
db_functions.py     # SQL helpers
*_functions.py      # Last.fm / Spotify / MusicBrainz / RYM helpers
docs/               # Quickstart, architecture, API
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

This branch is an incremental OOP refactor. Phase 1 introduces shared **Config** and **Database**. Pipeline/GUI logic is still mostly in the original function modules and will move into classes in later phases—see [Architecture](docs/ARCHITECTURE.md).
