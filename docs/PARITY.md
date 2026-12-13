# Parity checklist

Feature parity target for the OOP refactor vs the stabilized `main` baseline (GUI + updates with optional RYM). Use after install / before relying on a full `--update`.

## Install / config

- [ ] `pip install -r requirements.txt` succeeds (no bogus `datetime` package)
- [ ] `cp keys_template.json keys.json` and fill Last.fm (+ Spotify if used)
- [ ] Spotify Dashboard redirect is exactly `http://127.0.0.1:8080/callback`
- [ ] `keys.json` Spotify `scope` includes `playlist-modify-public` if you use playlist save
- [ ] Optional: `MUSICLIBRARY_KEYS` / `MUSICLIBRARY_DB` point at real keys/DB

## GUI (offline DB)

- [ ] `python main.py` opens
- [ ] Genre list populates from DB (default RYM source)
- [ ] Genre source combobox switches list (RYM / MusicBrainz / Discogs / Last.fm / Spotify artist)
- [ ] Run Query filters by genre / year / scrobbles / saved / last-heard
- [ ] Spotify (artist) source filters albums by `artists.genre_spotify`
- [ ] Covers load (cache or network)
- [ ] App runs without `rymscraper` installed

## Spotify (interactive)

- [ ] Save to Spotify creates a playlist (`POST /me/playlists`)
- [ ] Tracks added for albums that have `spotify_uri` or convertible `spotify_url`

## Updates (when ready — uses Last.fm / Spotify quota)

- [ ] `python musiclib.py --help` works
- [ ] `python musiclib.py --update` starts via `UpdatePipeline` (Last.fm Pro key required for reads)
- [ ] RYM / other genre-provider failures are skipped; pipeline continues; empty source columns OK
- [ ] Album genre columns fill empty-only; Spotify fills `artists.genre_spotify` only
- [ ] `--reset` clears executed-function tracking when needed

## Refactor seams (sanity)

```bash
python -c "from musiclibrary.config import get_config; print(get_config().database_name)"
python -c "from musiclibrary.library import LibraryStore; s=LibraryStore.from_config(); print(s.counts(), len(s.distinct_genres('rym'))); s.close()"
python -c "from musiclibrary.pipeline import UpdatePipeline; print(UpdatePipeline.from_config())"
python -c "from musiclibrary.genres import create_genre_provider, create_album_genre_provider; p=create_genre_provider(); print(p.name, p.available()); p.close(); q=create_album_genre_provider('lastfm'); print(q.name, q.available())"
```

## Out of scope for this cut

- Restoring reliable live RYM / ScraperAPI premium tuning
- Merging taxonomies across genre sources
- Multi-source genre columns on artists beyond Spotify
