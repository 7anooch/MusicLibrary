"""GUI entry point."""
import sys

from PyQt5.QtWidgets import QApplication

from musiclibrary.config import get_config
from musiclibrary.gui.app import MusicLibraryApp
from musiclibrary.gui.db_handler import DatabaseHandler
from musiclibrary.library import LibraryStore


def main():
    app = QApplication(sys.argv)
    config = get_config()
    db_handler = DatabaseHandler(config.database_name)
    store = LibraryStore(db_handler.db, config)
    window = MusicLibraryApp(
        db_handler=db_handler,
        library_store=store,
        config=config,
    )
    window.show()
    sys.exit(app.exec_())


if __name__ == "__main__":
    main()
