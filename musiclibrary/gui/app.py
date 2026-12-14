"""PyQt Music Library GUI."""
import sys
from PyQt5.QtWidgets import QApplication, QWidget, QAbstractItemView, QListWidget, QSpacerItem, QAction, qApp, QSizePolicy
from PyQt5.QtWidgets import QVBoxLayout, QLabel, QLineEdit, QComboBox, QScrollArea, QGridLayout, QPushButton, QScrollArea, QMainWindow
from PyQt5.QtCore import QUrl, Qt, QByteArray, QBuffer, QSize, QIODevice, QTimer, QThreadPool, QRunnable, pyqtSignal, QObject
from PyQt5.QtGui import QPixmap, QImageReader, QIcon, QResizeEvent, QWheelEvent, QDesktopServices, QIntValidator
from PyQt5.QtNetwork import QNetworkAccessManager, QNetworkRequest
from musiclibrary.config import get_config
from musiclibrary.gui.db_handler import DatabaseHandler
from musiclibrary.gui.genre_graph_editor import GenreGraphEditor
from musiclibrary.gui.genre_network_view import GenreNetworkDialog
from musiclibrary.gui.genre_tree import GenreTreeWidget
from musiclibrary.library import AlbumFilter, LibraryStore
from musiclibrary.spotify import SpotifyClient
import sqlite3, os, requests, shutil
from spotipy.oauth2 import SpotifyOAuth
import spotipy
from PyQt5.QtWidgets import QCheckBox, QDialog, QHBoxLayout, QInputDialog, QListWidgetItem


class CoverLoader(QRunnable):
    def __init__(self, app, cover_url, album_name, artist_name, signal_handler):
        super().__init__()
        self.app = app
        self.cover_url = cover_url
        self.album_name = album_name
        self.artist_name = artist_name
        self.signal_handler = signal_handler

    def run(self):
        pixmap = self.app.load_cover(self.cover_url, self.album_name)
        self.signal_handler.cover_loaded.emit(pixmap, self.album_name, self.artist_name, self.cover_url)

class CoverSignalHandler(QObject):
    cover_loaded = pyqtSignal(QPixmap, str, str, str)

class MusicLibraryApp(QWidget):
    def connect_db(self, db_path):
        self.conn = sqlite3.connect(db_path)

    def __init__(self, db_handler=None, library_store=None, config=None):
        super().__init__()
        self.thread_pool = QThreadPool()
        self.config = config or get_config()
        if db_handler:
            self.db_handler = db_handler
        self.library_store = library_store
        if self.library_store is None and getattr(self, "db_handler", None) is not None:
            self.library_store = LibraryStore(self.db_handler.db, self.config)
        self.displayed_albums = []
        self.current_album_ids = []

        #self.clearing_filters = False
        self.init_ui()

    def are_filters_active(self):
        selected_genres = self.genre_tree.checked_genres() if hasattr(self, "genre_tree") else []
        lower_year_filter = self.lower_year_edit.text().strip()
        upper_year_filter = self.upper_year_edit.text().strip()
        scrobble_count_filter = self.scrobble_count_edit.text().strip()
        selected_filter = self.filter_combobox.currentText()

        # Return True if any of the filters are active
        return bool(
            selected_genres
            or lower_year_filter
            or upper_year_filter
            or scrobble_count_filter
            or selected_filter != "All albums"
        )

    def _genre_source_key(self) -> str:
        """Map GUI label to AlbumFilter.genre_source."""
        label = self.genre_source_combobox.currentText()
        return {
            "RYM": "rym",
            "MusicBrainz": "musicbrainz",
            "Discogs": "discogs",
            "Last.fm": "lastfm",
            "Spotify (artist)": "spotify",
        }.get(label, "rym")

    def load_genres(self):
        source = self._genre_source_key() if hasattr(self, "genre_source_combobox") else "rym"
        graph = self.library_store.ensure_genre_graph(source)
        self.genre_tree.load_graph(graph)
        self.genre_tree.set_related_params(
            graph, min_weight=self.config.genre_related_min_weight
        )
        self.refresh_genre_availability()
        self.refresh_genre_suggestions()

    def refresh_genre_availability(self):
        """Grey out genres with no hits under current non-genre filters."""
        if not hasattr(self, "genre_tree"):
            return
        base = self.current_album_filter(include_related_expand=False)
        present = self.library_store.genre_presence(base.genre_source, base)
        # Synthetic umbrella parents (album_count 0) stay enabled if any child is present —
        # genre_presence only returns tagged tokens; apply_presence walks subtrees.
        self.genre_tree.apply_presence(present)

    def refresh_genre_suggestions(self):
        """Populate the related-genre suggestions strip."""
        if not hasattr(self, "suggestions_list"):
            return
        self.suggestions_list.clear()
        selected = self.genre_tree.checked_genres()
        if not selected:
            self.suggestions_label.setText("Suggestions: (select a genre)")
            return
        source = self._genre_source_key()
        suggestions = self.library_store.suggest_related_genres(
            source, selected, limit=12
        )
        self.suggestions_label.setText("Suggestions (click to add):")
        for name, weight in suggestions:
            item = QListWidgetItem(f"{name} ({weight:.0f})")
            item.setData(Qt.UserRole, name)
            self.suggestions_list.addItem(item)

    def on_suggestion_clicked(self, item: QListWidgetItem) -> None:
        name = item.data(Qt.UserRole)
        if name:
            self.genre_tree.check_extra_genres([name], as_related=True)
            self.refresh_genre_suggestions()

    def on_genre_source_changed(self, _text=None):
        is_spotify = self._genre_source_key() == "spotify"
        if hasattr(self, "genre_source_hint"):
            self.genre_source_hint.setText(
                "Spotify genres are artist-level" if is_spotify else ""
            )
        self.load_genres()

    def open_genre_graph_editor(self):
        dlg = GenreGraphEditor(self.library_store, self)
        dlg.exec_()
        self.load_genres()

    def open_genre_network(self):
        dlg = GenreNetworkDialog(
            self.library_store,
            initial_source=self._genre_source_key(),
            initial_genres=self.genre_tree.checked_genres(),
            parent=self,
        )
        if dlg.exec_() == QDialog.Accepted and dlg.apply_genres:
            # Match source combobox to dialog source
            source = dlg.source_combo.currentText()
            label = {
                "rym": "RYM",
                "musicbrainz": "MusicBrainz",
                "discogs": "Discogs",
                "lastfm": "Last.fm",
                "spotify": "Spotify (artist)",
            }.get(source, "RYM")
            self.genre_source_combobox.blockSignals(True)
            self.genre_source_combobox.setCurrentText(label)
            self.genre_source_combobox.blockSignals(False)
            self.load_genres()
            self.genre_tree.set_checked_genres(dlg.apply_genres, replace=True)

    def current_album_filter(self, *, include_related_expand: bool = True) -> AlbumFilter:
        """Build an AlbumFilter from the current GUI controls."""
        selected_genres = (
            self.genre_tree.checked_genres() if hasattr(self, "genre_tree") else []
        )
        if (
            include_related_expand
            and selected_genres
            and hasattr(self, "include_related_checkbox")
            and self.include_related_checkbox.isChecked()
        ):
            selected_genres = sorted(
                self.library_store.expand_related_genres(
                    self._genre_source_key(), selected_genres
                )
            )
        selected_filter = self.filter_combobox.currentText()
        return AlbumFilter(
            genres=selected_genres,
            genre_operator=self.genre_operator_combobox.currentText(),
            genre_source=self._genre_source_key(),
            lower_year=self.lower_year_edit.text().strip() or None,
            upper_year=self.upper_year_edit.text().strip() or None,
            lower_scrobbles=self.lower_scrob_edit.text().strip() or None,
            upper_scrobbles=self.upper_scrob_edit.text().strip() or None,
            saved_only=selected_filter == "Saved albums",
            exclude_saved=selected_filter == "Not saved albums",
            last_heard=self.last_heard_combobox.currentText(),
        )

    def clear_filters(self):
        if hasattr(self, "genre_tree"):
            self.genre_tree.clear_checks()

        # Reset filter combobox to default value
        index = self.filter_combobox.findText("All albums")
        if index >= 0:
            self.filter_combobox.setCurrentIndex(index)

        # Reset last_heard_combobox to default value
        index = self.last_heard_combobox.findText("Anytime")
        if index >= 0:
            self.last_heard_combobox.setCurrentIndex(index)

        # Clear year and scrobble count fields
        self.lower_year_edit.clear()
        self.upper_year_edit.clear()
        self.lower_scrob_edit.clear()
        self.upper_scrob_edit.clear()

        self.refresh_genre_availability()
        self.refresh_genre_suggestions()
        if hasattr(self, "more_like_these_button"):
            self.more_like_these_button.setEnabled(False)
        self._last_query_albums = []

        # Clear the existing album buttons in the scroll area
        for i in reversed(range(self.scroll_content_layout.count())):
            widget = self.scroll_content_layout.takeAt(i).widget()
            if widget:
                widget.deleteLater()

    def init_ui(self):
        self.setWindowTitle("Music Library")
        self.setGeometry(100, 100, 800, 600)

        grid_layout = QGridLayout()

        clear_button = QPushButton("Clear")
        clear_button.clicked.connect(self.clear_filters)

        self.execute_query_button = QPushButton("Run Query")
        grid_layout.addWidget(self.execute_query_button, 2, 4)
        self.execute_query_button.clicked.connect(self.update_album_list)

        # In your init_ui function, add the following lines to create the button
        self.save_to_spotify_button = QPushButton("Save to Spotify")
        self.save_to_spotify_button.clicked.connect(self.save_album_list_to_playlist)
        grid_layout.addWidget(self.save_to_spotify_button, 1, 4)  # Adjust the position as needed


        # Genre operator + include-related (Phase C)
        self.genre_operator_combobox = QComboBox()
        self.genre_operator_combobox.addItems(["OR", "AND"])
        self.include_related_checkbox = QCheckBox("Include related")
        self.include_related_checkbox.setToolTip(
            "Expand selected genres by 1-hop related edges when querying"
        )
        op_row = QHBoxLayout()
        op_row.addWidget(self.genre_operator_combobox)
        op_row.addWidget(self.include_related_checkbox)
        op_wrap = QWidget()
        op_wrap.setLayout(op_row)
        grid_layout.addWidget(op_wrap, 0, 3)

        # Genre source: album taxonomies + Spotify artist-level
        self.genre_source_combobox = QComboBox()
        self.genre_source_combobox.addItems(
            ["RYM", "MusicBrainz", "Discogs", "Last.fm", "Spotify (artist)"]
        )
        self.genre_source_combobox.setCurrentText("RYM")
        self.genre_source_combobox.currentTextChanged.connect(self.on_genre_source_changed)
        grid_layout.addWidget(QLabel("Genre source:"), 5, 2)
        grid_layout.addWidget(self.genre_source_combobox, 5, 3)
        self.genre_source_hint = QLabel("")
        self.genre_source_hint.setStyleSheet("color: gray;")
        grid_layout.addWidget(self.genre_source_hint, 5, 0, 1, 2)

        # Genre hierarchy tree (checkable DAG)
        self.genre_tree = GenreTreeWidget()
        self.genre_tree.setMaximumHeight(260)
        self.genre_tree.checksChanged.connect(self.refresh_genre_suggestions)
        edit_hierarchy_btn = QPushButton("Edit hierarchy…")
        edit_hierarchy_btn.clicked.connect(self.open_genre_graph_editor)
        explore_network_btn = QPushButton("Explore genre network…")
        explore_network_btn.clicked.connect(self.open_genre_network)

        # Create the filter combobox
        self.filter_combobox = QComboBox()
        self.filter_combobox.addItem("All albums")
        self.filter_combobox.addItem("Saved albums")
        self.filter_combobox.addItem("Not saved albums")
        self.filter_combobox.currentTextChanged.connect(
            lambda *_: self.refresh_genre_availability()
        )
        # Connect the filter combobox signal
        #self.filter_combobox.currentTextChanged.connect(self.update_album_list)
        self.lower_year_edit = QLineEdit()
        self.lower_year_edit.setPlaceholderText("From Year")
        self.lower_year_edit.setValidator(QIntValidator(0, 9999))
        grid_layout.addWidget(self.lower_year_edit, 3, 2)

        # Create QLineEdit for upper year bound
        self.upper_year_edit = QLineEdit()
        self.upper_year_edit.setPlaceholderText("To Year")
        self.upper_year_edit.setValidator(QIntValidator(0, 9999))
        grid_layout.addWidget(self.upper_year_edit, 4, 2)

        scrobble_count_label = QLabel("Filter by scrobble count:")
        self.scrobble_count_edit = QLineEdit()

        grid_layout.addWidget(scrobble_count_label, 2, 3)
        self.lower_scrob_edit = QLineEdit()
        self.lower_scrob_edit.setPlaceholderText("Min album scrobbles")
        self.lower_scrob_edit.setValidator(QIntValidator(0, 9999))
        grid_layout.addWidget(self.lower_scrob_edit, 3, 3)

        # Create QLineEdit for upper year bound
        self.upper_scrob_edit = QLineEdit()
        self.upper_scrob_edit.setPlaceholderText("Max album scrobbles")
        self.upper_scrob_edit.setValidator(QIntValidator(0, 9999))
        grid_layout.addWidget(self.upper_scrob_edit, 4, 3)
        #self.lower_year_edit.returnPressed.connect(self.update_album_list)
        #self.upper_year_edit.returnPressed.connect(self.update_album_list)
        #self.lower_scrob_edit.returnPressed.connect(self.update_album_list)
        #self.upper_scrob_edit.returnPressed.connect(self.update_album_list)


        heard_label = QLabel("Last listened:")
        self.last_heard_combobox = QComboBox()
        self.last_heard_combobox.addItem("Anytime")
        self.last_heard_combobox.addItem("Past week")
        self.last_heard_combobox.addItem("Past month")
        self.last_heard_combobox.addItem("Past 3 months")
        self.last_heard_combobox.addItem("Past 6 months")
        self.last_heard_combobox.addItem("Past year")
        self.last_heard_combobox.addItem("Years")
        self.last_heard_combobox.addItem("Half a decade or more")
        #self.last_heard_combobox.currentTextChanged.connect(self.update_album_list)
        grid_layout.addWidget(self.last_heard_combobox, 1, 3)
        #self.last_heard_combobox.currentTextChanged.connect(self.update_album_list)
        grid_layout.addWidget(heard_label, 1, 2)
        clear_button.clicked.connect(self.clear_filters)

        year_label = QLabel("Filter by release year:")
        grid_layout.addWidget(year_label, 2, 2)
        grid_layout.addWidget(clear_button, 0, 4, 1, 1)
        grid_layout.addWidget(self.genre_tree, 0, 0, 5, 2)
        hierarchy_row = QHBoxLayout()
        hierarchy_row.addWidget(edit_hierarchy_btn)
        hierarchy_row.addWidget(explore_network_btn)
        hierarchy_wrap = QWidget()
        hierarchy_wrap.setLayout(hierarchy_row)
        grid_layout.addWidget(hierarchy_wrap, 6, 0, 1, 2)
        grid_layout.addWidget(self.filter_combobox, 0, 2, 1, 1)

        # Suggestions strip under the tree
        self.suggestions_label = QLabel("Suggestions: (select a genre)")
        self.suggestions_list = QListWidget()
        self.suggestions_list.setMaximumHeight(72)
        self.suggestions_list.setFlow(QListWidget.LeftToRight)
        self.suggestions_list.setWrapping(True)
        self.suggestions_list.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.suggestions_list.itemClicked.connect(self.on_suggestion_clicked)
        grid_layout.addWidget(self.suggestions_label, 7, 0, 1, 4)
        grid_layout.addWidget(self.suggestions_list, 8, 0, 1, 4)

        self.more_like_these_button = QPushButton("More like these…")
        self.more_like_these_button.setEnabled(False)
        self.more_like_these_button.clicked.connect(self.show_similar_albums)
        grid_layout.addWidget(self.more_like_these_button, 3, 4)

        for edit in (
            self.lower_year_edit,
            self.upper_year_edit,
            self.lower_scrob_edit,
            self.upper_scrob_edit,
        ):
            edit.textChanged.connect(lambda *_: self.refresh_genre_availability())
        self.last_heard_combobox.currentTextChanged.connect(
            lambda *_: self.refresh_genre_availability()
        )

        self.load_genres()

        # Add scroll area for albums
        scroll_area = QScrollArea()
        scroll_area.setWidgetResizable(True)

        scroll_content = QWidget()
        self.scroll_content_layout = QGridLayout() # Make this an instance variable

        # Dummy album buttons
        for i in range(10):
            album_button = QPushButton(f"Album {i+1}")
            self.scroll_content_layout.addWidget(album_button)

        scroll_content.setLayout(self.scroll_content_layout)
        scroll_area.setWidget(scroll_content)

        layout = QVBoxLayout()
        layout.addLayout(grid_layout)
        layout.addWidget(scroll_area)

        self.setLayout(layout)

    def get_album_uris_from_current_album_list(self):
        """Prefer spotify_uri; fall back to converting spotify_url."""
        album_uris = []
        for album in self.displayed_albums:
            uri = album[4]
            url = album[3]
            if uri:
                album_uris.append(uri)
            elif url:
                converted = SpotifyClient.url_to_uri(url)
                if converted:
                    album_uris.append(converted)
        return album_uris




    def load_cover(self, cover_url, album_name):
        if cover_url:
            try:
                response = requests.get(cover_url)
                if response.status_code == 200:
                    image_data = response.content

                    buffer = QBuffer()
                    buffer.setData(image_data)
                    buffer.open(QBuffer.ReadWrite)

                    image_reader = QImageReader()
                    image_reader.setDevice(buffer)

                    if image_reader.canRead():
                        pixmap = QPixmap.fromImageReader(image_reader)
                        buffer.close()
                        return pixmap.scaled(150, 150, Qt.KeepAspectRatio, Qt.SmoothTransformation)
            except Exception as e:
                print(f"Error downloading cover for {album_name}: {e}")

        pixmap = QPixmap()
        pixmap.fill(Qt.transparent)
        return pixmap.scaled(150, 150, Qt.KeepAspectRatio, Qt.SmoothTransformation)

    def update_album_list(self, start=0):
        self.current_album_ids = []
        self.displayed_albums = []

        self.refresh_genre_availability()
        album_filter = self.current_album_filter()
        album_models = self.library_store.list_albums(album_filter)
        albums = [a.display_tuple() for a in album_models]
        self.current_album_ids = [a.album_id for a in album_models]
        self.displayed_albums = albums

        print(f"Filter: {album_filter}")
        print(f"Filtered albums count: {len(albums)}")

        # Clear the existing album buttons in the scroll area
        for i in reversed(range(self.scroll_content_layout.count())):
            widget = self.scroll_content_layout.takeAt(i).widget()
            if widget:
                widget.deleteLater()

        if hasattr(self, "more_like_these_button"):
            self.more_like_these_button.setEnabled(len(albums) > 0)
        self._last_query_albums = album_models

        if len(albums) == 0:
            no_albums_label = QLabel("No albums found.")
            no_albums_label.setAlignment(Qt.AlignCenter)
            self.scroll_content_layout.addWidget(no_albums_label, 0, 0, 1, 4)
            return

        def load_album_button(index, row, col):
            album = albums[index]
            album_widget = self.create_album_button(
                album[0], album[1], album[2], album[3], album[4] if len(album) > 4 else None
            )
            self.scroll_content_layout.addWidget(album_widget, row, col)
            self.scroll_content_layout.update()

        row = 0
        col = 0
        for index, album in enumerate(albums):
            QTimer.singleShot(index * 100, lambda i=index, r=row, c=col: load_album_button(i, r, c))
            col += 1
            if col == 4:
                col = 0
                row += 1

    def create_album_button(self, artist_name, album_name, cover_url, spotify_url, spotify_uri=None):
        cache_folder = "cache"
        cover_art_filename = f"{artist_name}_{album_name}.jpg".replace(" ", "_").replace("/", "_")
        cover_art_path = os.path.join(cache_folder, cover_art_filename)

        # Load the album cover from the cache folder
        pixmap = QPixmap(cover_art_path)

        layout = QVBoxLayout()
        button = QPushButton()

        # Download the album cover and save it to the cache folder if it doesn't exist
        if not os.path.exists(cover_art_path) and cover_url and cover_url != "None":
            if cover_url and cover_url != "None":
                try:
                    response = requests.get(cover_url, stream=True)
                except requests.exceptions.SSLError as e:
                    print(f"SSL Error while downloading album cover: {e}")
                    response = None
            else:
                response = None

            if response and response.status_code == 200:
                os.makedirs(cache_folder, exist_ok=True)
                with open(cover_art_path, "wb") as f:
                    response.raw.decode_content = True
                    shutil.copyfileobj(response.raw, f)
            else:
                response = None
        else:
            response = None

        if response is not None or not pixmap.isNull():
            icon = QIcon(pixmap.scaled(115, 115, Qt.KeepAspectRatio, Qt.SmoothTransformation))
            button.setIcon(icon)
            button.setIconSize(QSize(115, 115))
        else:
            button.setText(album_name)

        button.clicked.connect(
            lambda _=False, u=spotify_url, uri=spotify_uri: self.open_spotify_url(u, uri)
        )

        layout.addWidget(button)

        artist_label = QLabel(artist_name)
        layout.addWidget(artist_label)

        container = QWidget()
        container.setLayout(layout)
        return container

    def open_spotify_url(self, url, spotify_uri=None):
        """Open in the Spotify desktop app via spotify: URI when possible."""
        target = None
        if spotify_uri and str(spotify_uri).startswith("spotify:"):
            target = str(spotify_uri).split("?")[0].split("#")[0]
        elif url:
            if str(url).startswith("spotify:"):
                target = str(url).split("?")[0].split("#")[0]
            else:
                target = SpotifyClient.url_to_uri(str(url))
        if not target:
            target = url
        if target:
            QDesktopServices.openUrl(QUrl(target))

    def show_similar_albums(self):
        """Jaccard genre-overlap dialog against the current result set (Phase C)."""
        seeds = getattr(self, "_last_query_albums", None) or []
        if not seeds:
            return
        source = self._genre_source_key()
        exclude = {a.album_id for a in seeds}
        similar = self.library_store.jaccard_similar_albums(
            source, seeds[:40], exclude_ids=exclude, limit=40
        )
        dlg = QDialog(self)
        dlg.setWindowTitle("More like these")
        dlg.resize(480, 420)
        layout = QVBoxLayout(dlg)
        layout.addWidget(
            QLabel(
                f"Albums with overlapping {source} genres "
                f"(vs current {len(seeds)} results):"
            )
        )
        lst = QListWidget()
        for album, score in similar:
            item = QListWidgetItem(
                f"{score:.2f}  {album.artist_name} — {album.album_name}"
            )
            item.setData(Qt.UserRole, (album.spotify_url, album.spotify_uri))
            lst.addItem(item)
        lst.itemDoubleClicked.connect(
            lambda it: self.open_spotify_url(*(it.data(Qt.UserRole) or (None, None)))
        )
        layout.addWidget(lst)
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(dlg.accept)
        layout.addWidget(close_btn)
        if not similar:
            layout.insertWidget(1, QLabel("No similar albums found."))
        dlg.exec_()

    def save_album_list_to_playlist(self):
        # Prompt the user to enter a playlist name
        playlist_name, ok = QInputDialog.getText(self, 'Playlist Name', 'Enter a name for your playlist:')
        if not ok or not playlist_name:
            return

        album_uris = self.get_album_uris_from_current_album_list()
        if not album_uris:
            print("No Spotify album URIs/URLs in the current list; nothing to add.")
            return

        # OAuth via spotipy (browser); playlist writes via SpotifyClient (/me/playlists).
        cfg = self.config
        sp = spotipy.Spotify(
            auth_manager=SpotifyOAuth(
                client_id=cfg.spotify_client_id,
                client_secret=cfg.spotify_client_secret,
                redirect_uri=cfg.spotify_redirect_uri,
                scope="playlist-modify-public",
            )
        )
        # as_dict=False avoids DeprecationWarning (dict return is going away).
        token = sp.auth_manager.get_access_token(as_dict=False)
        if isinstance(token, dict):
            token = token.get("access_token")
        if not token:
            print("Failed to obtain Spotify access token.")
            return
        client = SpotifyClient.from_config(cfg, access_token=token)

        playlist = client.create_playlist(
            playlist_name,
            description="Playlist created by my Music Library App",
        )
        if not playlist:
            print("Failed to create Spotify playlist.")
            return

        added = 0
        for album_uri in album_uris:
            track_uris = client.get_album_tracks(album_uri)
            if not track_uris:
                continue
            # Spotify limits ~100 items per request
            for i in range(0, len(track_uris), 100):
                chunk = track_uris[i : i + 100]
                if client.add_playlist_items(playlist["id"], chunk):
                    added += len(chunk)

        print(
            f"Playlist created: {playlist['name']} (ID: {playlist['id']}); "
            f"added {added} tracks from {len(album_uris)} albums."
        )
