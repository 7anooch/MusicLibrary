# Album aliases (canonical + variants)

Library albums are identified by a **canonical** `albums` row. Every title string you’ve actually seen (Last.fm, Spotify, deluxe/remaster wording, etc.) can be stored as an **alias** pointing at that row. Matching uses normalization and edition stripping only as a **proposer** — titles are not rewritten as the identity strategy.

Module: [`musiclibrary/album_identity.py`](../musiclibrary/album_identity.py).

## Why

Older pipelines called `clean_*_album_names` / `remove_special_editions` and mutated `album_name` in place so merges could collide on exact strings. That:

- Lost the original variant text
- Had to re-clean on every ingest path
- Drifted between setup vs update cleaners

Aliases keep variants and make “new deluxe scrobbles of an album you already have” a lookup, not another clean+hope cycle.

## Data model

| Store | Role |
|-------|------|
| `albums.album_name` | Preferred **display** title (usually the plain master) |
| `album_aliases` | Observed variants → `album_id` |

```text
album_aliases
  alias_id      INTEGER PK
  album_id      INTEGER NOT NULL   -- logical FK to albums
  artist_key    TEXT NOT NULL     -- normalized artist
  alias_name    TEXT NOT NULL     -- as observed
  alias_key     TEXT NOT NULL     -- normalized title for lookup
  source        TEXT              -- lastfm | spotify | backfill | manual
  UNIQUE(artist_key, alias_key)
```

Created idempotently by `ensure_album_alias_tables` (also via [`db/core.py`](../musiclibrary/db/core.py)).

**Tracks / playlist** still use denormalized `artist_name` + `album_name` strings (no `album_id` FK). On merge, those strings are rewritten to the canonical title so existing joins keep working; aliases retain the raw variants for ingest.

## Normalize / propose

| Helper | Behavior |
|--------|----------|
| `artist_key(name)` | NFKC, casefold, collapse whitespace |
| `alias_key(title)` | Same light normalize; **keeps** `(Live)`, `(Disc N)`, etc. |
| `propose_canonical_title(title)` | Strip `(…)`, `[…]`, `{…}` blocks that contain edition keywords only |
| `propose_title_key(title)` | `alias_key(propose_canonical_title(title))` |

**Edition keywords** (bracket text only):  
`edition`, `anniversary`, `bonus`, `reissue`, `issue`, `deluxe`, `remaster`, `remastered`, `version`.

**Not stripped / not auto-merged:** `(Live)`, `(Disc 2)`, soundtracks, arbitrary parentheticals without those words.

Release MBID and Spotify URI are **not** merge keys here (variants usually have different IDs). They stay on `albums` for enrichment / open-in-Spotify.

## Resolve flow

`resolve_album(conn, artist, title, *, source=…, create=True, …) -> album_id`

```mermaid
flowchart TD
  scrobble["artist + title"]
  resolve["resolve_album"]
  aliasHit["alias or canonical hit"]
  propose["propose_title_key lookup"]
  create["INSERT albums + aliases"]
  attach["register alias / return id"]

  scrobble --> resolve
  resolve -->|"exact alias_key"| aliasHit
  resolve -->|"exact albums row"| aliasHit
  resolve -->|"miss"| propose
  propose -->|"key matches"| aliasHit
  propose -->|"no match"| create
  aliasHit --> attach
  create --> attach
```

1. Exact `(artist_key, alias_key)` in `album_aliases`
2. Exact canonical `(artist_name, album_name)` (plus case-insensitive artist fallback)
3. Same artist + `propose_title_key(title)` against aliases or canonical titles
4. If `create`: insert `albums` with `album_name = propose_canonical_title(title)` (fallback to raw), register raw + proposed aliases

Fuzzy matching is **not** part of resolve (v1).

## Ingest wiring

| Path | Behavior |
|------|----------|
| Incremental Last.fm | [`append_and_update_albums`](../musiclibrary/db/albums.py) resolves each `new_albums` row; adds scrobble counts on the canonical id; does **not** rename the master to the variant |
| Spotify saved | [`update_saved_spotify_albums`](../musiclibrary/db/albums.py) resolves with `source=spotify`, sets `saved` |
| Staging counts | Track/scrobble aggregation on `new_*` matches by exact title or shared `propose_title_key` |
| Setup | No more `clean_album_names` / `clean_saved_album_names` on playlist/saved tables |

Old `clean_*_album_names` helpers are removed. `remove_special_editions` in [`db/text.py`](../musiclibrary/db/text.py) remains as a thin wrapper around `propose_canonical_title` for any leftover callers (e.g. RYM URL generation uses propose directly).

## Backfill (existing DB)

You do **not** need to rebuild the whole library from Last.fm for aliases to work.

```bash
python musiclib.py --backfill-album-aliases
```

Steps:

1. `ensure_album_alias_tables`
2. For every `albums` row: register alias(es) for current title (+ proposed plain title if different)
3. Group by `(artist_key, propose_title_key(album_name))`
4. Groups with more than one row: pick keeper (prefer `saved`, then higher `scrobble_count`, then lower `album_id`); merge counts/metadata; set display name to best non-edition title; rewrite `tracks` / `playlist` (and staging tables if present) from loser titles → keeper; move aliases; delete loser rows
5. Log merges to stdout

**When backfill is enough:** albums already exist (even if partly cleaned). Future deluxe scrobbles attach via resolve.

**When a full scrobble rebuild would help:** you need original variant strings that an old cleaner already wiped from `playlist`/`tracks`. Those aren’t inventable from cleaned data; re-fetch only if you care about restoring them. Otherwise the next time Last.fm sends the deluxe title, resolve registers it as a new alias.

## API surface

| Function | Role |
|----------|------|
| `register_alias` | Idempotent insert |
| `find_album_id_by_alias` | Exact alias lookup |
| `resolve_album` | Full resolve / create |
| `backfill_album_aliases` / `rebuild_album_aliases_from_config` | Seed + merge |

See also [API.md](API.md).

## Non-goals

- Release-group MBID or Spotify URI as merge keys
- `album_id` FK on `tracks` / `playlist`
- Fuzzy auto-merge inside `resolve_album`
- GUI alias editor

## See also

- [Quickstart](QUICKSTART.md) — CLI flag
- [Architecture](ARCHITECTURE.md) — pipeline context
- [Parity](PARITY.md) — smoke checklist
