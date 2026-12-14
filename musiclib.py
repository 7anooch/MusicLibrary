"""CLI entry point for database setup and updates."""
import argparse

from musiclibrary.album_identity import rebuild_album_aliases_from_config
from musiclibrary.config import get_config
from musiclibrary.genre_graph import GENRE_SOURCES, rebuild_from_config
from musiclibrary.library import LibraryStore
from musiclibrary.pipeline import UpdatePipeline


def main():
    parser = argparse.ArgumentParser(description="Music Library database setup and updates")
    parser.add_argument("--update", action="store_true", help="update the database")
    parser.add_argument("--import_csv", action="store_true", help="import data from csv")
    parser.add_argument("--reset", action="store_true", help="reset executed-function tracking")
    parser.add_argument(
        "--rebuild-genre-graph",
        action="store_true",
        help="rebuild library-inferred genre DAG (hierarchy) for a source",
    )
    parser.add_argument(
        "--source",
        default="rym",
        choices=list(GENRE_SOURCES),
        help="genre source for --rebuild-genre-graph (default: rym)",
    )
    parser.add_argument(
        "--backfill-album-aliases",
        action="store_true",
        help="seed album_aliases and merge edition-title variants into canonical albums",
    )
    args = parser.parse_args()

    config = get_config()

    if args.rebuild_genre_graph:
        rebuild_from_config(args.source, config)
        return

    if args.backfill_album_aliases:
        rebuild_album_aliases_from_config(config)
        return

    UpdatePipeline.from_config(config).run(
        update=args.update,
        import_csv=args.import_csv,
        reset=args.reset,
    )

    store = LibraryStore.from_config(config)
    counts = store.counts()
    if config.use_spotify:
        print(f"The saved_albums table has {counts['saved_albums']} entries.")
    print(f"The albums table has {counts['albums']} entries.")
    print(f"The artists table has {counts['artists']} entries.")
    store.close()


if __name__ == "__main__":
    main()
