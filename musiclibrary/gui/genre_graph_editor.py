"""PyQt tool to review and correct inferred genre hierarchy edges."""
from __future__ import annotations

from typing import Optional

from PyQt5.QtCore import Qt
from PyQt5.QtWidgets import (
    QComboBox,
    QDialog,
    QFormLayout,
    QHBoxLayout,
    QInputDialog,
    QLabel,
    QLineEdit,
    QListWidget,
    QMessageBox,
    QPushButton,
    QSplitter,
    QVBoxLayout,
    QWidget,
)

from musiclibrary.genre_graph import (
    GENRE_SOURCES,
    add_parent_edge,
    load_genre_graph,
    mark_as_root,
    rebuild_genre_graph,
    remove_parent_edge,
    reparent,
)
from musiclibrary.gui.genre_tree import GenreTreeWidget
from musiclibrary.library import LibraryStore


class GenreGraphEditor(QDialog):
    """Review/edit hierarchy for one genre source."""

    def __init__(self, library_store: LibraryStore, parent=None):
        super().__init__(parent)
        self.store = library_store
        self.setWindowTitle("Edit genre hierarchy")
        self.resize(900, 600)
        self._selected_name: Optional[str] = None

        root = QVBoxLayout(self)

        top = QHBoxLayout()
        top.addWidget(QLabel("Source:"))
        self.source_combo = QComboBox()
        self.source_combo.addItems(list(GENRE_SOURCES))
        self.source_combo.setCurrentText("rym")
        self.source_combo.currentTextChanged.connect(self.reload)
        top.addWidget(self.source_combo)
        self.search_edit = QLineEdit()
        self.search_edit.setPlaceholderText("Filter genres…")
        self.search_edit.textChanged.connect(self._filter_tree)
        top.addWidget(self.search_edit)
        rebuild_btn = QPushButton("Rebuild from library")
        rebuild_btn.clicked.connect(self._rebuild)
        top.addWidget(rebuild_btn)
        root.addLayout(top)

        splitter = QSplitter()
        root.addWidget(splitter)

        left = QWidget()
        left_layout = QVBoxLayout(left)
        left_layout.setContentsMargins(0, 0, 0, 0)
        self.tree = GenreTreeWidget()
        self.tree.itemSelectionChanged.connect(self._on_select)
        left_layout.addWidget(self.tree)
        splitter.addWidget(left)

        right = QWidget()
        right_layout = QVBoxLayout(right)
        self.detail_label = QLabel("Select a genre")
        self.detail_label.setWordWrap(True)
        right_layout.addWidget(self.detail_label)

        form = QFormLayout()
        self.parents_list = QListWidget()
        self.children_list = QListWidget()
        self.related_list = QListWidget()
        form.addRow("Parents", self.parents_list)
        form.addRow("Children", self.children_list)
        form.addRow("Related", self.related_list)
        right_layout.addLayout(form)

        actions = QHBoxLayout()
        add_parent_btn = QPushButton("Add parent…")
        add_parent_btn.clicked.connect(self._add_parent)
        remove_edge_btn = QPushButton("Remove parent edge")
        remove_edge_btn.clicked.connect(self._remove_parent)
        reparent_btn = QPushButton("Reparent…")
        reparent_btn.clicked.connect(self._reparent)
        root_btn = QPushButton("Mark as root")
        root_btn.clicked.connect(self._mark_root)
        actions.addWidget(add_parent_btn)
        actions.addWidget(remove_edge_btn)
        actions.addWidget(reparent_btn)
        actions.addWidget(root_btn)
        right_layout.addLayout(actions)
        splitter.addWidget(right)
        splitter.setStretchFactor(0, 2)
        splitter.setStretchFactor(1, 2)

        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.accept)
        root.addWidget(close_btn)

        self.reload()

    def _source(self) -> str:
        return self.source_combo.currentText()

    def _conn(self):
        return self.store.db.connect()

    def reload(self, *_args) -> None:
        source = self._source()
        graph = self.store.ensure_genre_graph(source)
        self.tree.load_graph(graph)
        self.detail_label.setText(
            f"{source}: {len(graph.nodes)} nodes, {len(graph.roots())} roots"
        )
        self.parents_list.clear()
        self.children_list.clear()
        self.related_list.clear()
        self._selected_name = None

    def _rebuild(self) -> None:
        source = self._source()
        rebuild_genre_graph(self._conn(), source)
        self.reload()
        QMessageBox.information(self, "Rebuild", f"Rebuilt genre graph for {source}.")

    def _filter_tree(self, text: str) -> None:
        needle = (text or "").strip().lower()
        for name, items in self.tree._items_by_name.items():
            visible = (not needle) or (needle in name.lower())
            for it in items:
                it.setHidden(not visible)
                if visible:
                    # Reveal ancestors
                    p = it.parent()
                    while p is not None:
                        p.setHidden(False)
                        p.setExpanded(True)
                        p = p.parent()

    def _on_select(self) -> None:
        items = self.tree.selectedItems()
        if not items:
            return
        name = items[0].data(0, Qt.UserRole)
        self._selected_name = name
        graph = self.store.load_genre_graph(self._source())
        count = graph.nodes.get(name, 0)
        self.detail_label.setText(f"{name}  (album_count={count})")

        self.parents_list.clear()
        for p in graph.parents.get(name, []):
            edge = graph.edges.get((p, name))
            origin = edge[2] if edge else "?"
            weight = edge[1] if edge else 0
            self.parents_list.addItem(f"{p}  [{origin}, w={weight:.1f}]")

        self.children_list.clear()
        for c in graph.children.get(name, []):
            edge = graph.edges.get((name, c))
            origin = edge[2] if edge else "?"
            self.children_list.addItem(f"{c}  [{origin}]")

        self.related_list.clear()
        for (a, b), (etype, weight, _o) in graph.edges.items():
            if etype != "related":
                continue
            if a == name:
                self.related_list.addItem(f"{b}  (w={weight:.0f})")
            elif b == name:
                self.related_list.addItem(f"{a}  (w={weight:.0f})")

    def _pick_genre(self, title: str) -> Optional[str]:
        graph = self.store.load_genre_graph(self._source())
        names = sorted(graph.nodes)
        name, ok = QInputDialog.getItem(self, title, "Genre:", names, 0, True)
        if ok and name:
            return name
        return None

    def _add_parent(self) -> None:
        if not self._selected_name:
            return
        parent = self._pick_genre("Add parent")
        if not parent or parent == self._selected_name:
            return
        add_parent_edge(self._conn(), self._source(), parent, self._selected_name)
        self.reload()

    def _remove_parent(self) -> None:
        if not self._selected_name:
            return
        row = self.parents_list.currentItem()
        if not row:
            QMessageBox.warning(self, "Remove", "Select a parent in the list first.")
            return
        parent = row.text().split("  [")[0].strip()
        remove_parent_edge(self._conn(), self._source(), parent, self._selected_name)
        self.reload()

    def _reparent(self) -> None:
        if not self._selected_name:
            return
        new_parent = self._pick_genre("New parent")
        if not new_parent or new_parent == self._selected_name:
            return
        old = None
        row = self.parents_list.currentItem()
        if row:
            old = row.text().split("  [")[0].strip()
        reparent(
            self._conn(),
            self._source(),
            self._selected_name,
            new_parent,
            old_parent=old,
        )
        self.reload()

    def _mark_root(self) -> None:
        if not self._selected_name:
            return
        mark_as_root(self._conn(), self._source(), self._selected_name)
        self.reload()
