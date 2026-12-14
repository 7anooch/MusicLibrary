"""Interactive genre / album–genre network playground (Phase B)."""
from __future__ import annotations

import math
import random
from typing import Callable, Dict, List, Optional, Set, Tuple

from PyQt5.QtCore import Qt, pyqtSignal
from PyQt5.QtGui import QBrush, QColor, QFont, QPainter, QPen, QTransform, QWheelEvent
from PyQt5.QtWidgets import (
    QCheckBox,
    QComboBox,
    QDialog,
    QDoubleSpinBox,
    QGraphicsEllipseItem,
    QGraphicsLineItem,
    QGraphicsScene,
    QGraphicsSimpleTextItem,
    QGraphicsView,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QPushButton,
    QSlider,
    QSplitter,
    QToolButton,
    QVBoxLayout,
    QWidget,
)

from musiclibrary.genre_graph import GenreGraph, GENRE_SOURCES, rebuild_genre_graph
from musiclibrary.library import LibraryStore
from musiclibrary.spotify import SpotifyClient


def _force_layout(
    nodes: List[str],
    edges: List[Tuple[str, str]],
    *,
    iterations: int = 80,
) -> Dict[str, Tuple[float, float]]:
    """
    Fruchterman–Reingold-style layout without hard box clamping.

    Soft centering keeps the cloud from drifting; clusters can form organic
    (non-rectangular) shapes.
    """
    if not nodes:
        return {}
    n = len(nodes)
    rnd = random.Random(42)
    # Start in a circle so the initial shape isn't a filled rectangle.
    radius = max(80.0, 18.0 * math.sqrt(n))
    pos: Dict[str, Tuple[float, float]] = {}
    for i, name in enumerate(nodes):
        angle = 2.0 * math.pi * i / n + rnd.uniform(-0.05, 0.05)
        jitter = rnd.uniform(0.85, 1.15)
        pos[name] = (math.cos(angle) * radius * jitter, math.sin(angle) * radius * jitter)
    if n == 1:
        return {nodes[0]: (0.0, 0.0)}

    k = max(12.0, radius * 1.4 / math.sqrt(n))
    adj = {name: set() for name in nodes}
    for a, b in edges:
        if a in adj and b in adj and a != b:
            adj[a].add(b)
            adj[b].add(a)

    t = radius * 0.35
    dt = t / (iterations + 1)
    for _ in range(iterations):
        disp = {name: [0.0, 0.0] for name in nodes}
        # Repulsion
        for i, v in enumerate(nodes):
            for u in nodes[i + 1 :]:
                dx = pos[v][0] - pos[u][0]
                dy = pos[v][1] - pos[u][1]
                dist = math.hypot(dx, dy) or 0.01
                force = (k * k) / dist
                fx, fy = (dx / dist) * force, (dy / dist) * force
                disp[v][0] += fx
                disp[v][1] += fy
                disp[u][0] -= fx
                disp[u][1] -= fy
        # Attraction along edges
        for v in nodes:
            for u in adj[v]:
                if u <= v:
                    continue
                dx = pos[v][0] - pos[u][0]
                dy = pos[v][1] - pos[u][1]
                dist = math.hypot(dx, dy) or 0.01
                force = (dist * dist) / k
                fx, fy = (dx / dist) * force, (dy / dist) * force
                disp[v][0] -= fx
                disp[v][1] -= fy
                disp[u][0] += fx
                disp[u][1] += fy
        # Soft gravity toward origin (no hard walls → no forced box)
        gravity = 0.015
        for v in nodes:
            disp[v][0] -= pos[v][0] * gravity
            disp[v][1] -= pos[v][1] * gravity
        # Move
        for v in nodes:
            dx, dy = disp[v]
            dist = math.hypot(dx, dy) or 0.01
            step = min(dist, t)
            pos[v] = (
                pos[v][0] + (dx / dist) * step,
                pos[v][1] + (dy / dist) * step,
            )
        t -= dt
    return pos


class _NodeItem(QGraphicsEllipseItem):
    def __init__(
        self,
        name: str,
        kind: str,
        radius: float,
        viewer: "GenreNetworkCanvas",
    ):
        super().__init__(-radius, -radius, radius * 2, radius * 2)
        self.node_name = name
        self.kind = kind  # genre | album
        self.viewer = viewer
        self.setFlag(QGraphicsEllipseItem.ItemIsSelectable, True)
        self.setAcceptHoverEvents(True)
        if kind == "genre":
            self.setBrush(QBrush(QColor(70, 130, 180)))
            self.setPen(QPen(QColor(30, 60, 90), 1.5))
        else:
            self.setBrush(QBrush(QColor(120, 160, 100)))
            self.setPen(QPen(QColor(40, 70, 40), 1.2))
        label = QGraphicsSimpleTextItem(name[:28] + ("…" if len(name) > 28 else ""), self)
        label.setBrush(QBrush(QColor(20, 20, 20)))
        label.setFont(QFont("Sans Serif", 8))
        label.setPos(radius + 2, -6)

    def mousePressEvent(self, event):
        self.viewer.on_node_clicked(self.node_name, self.kind)
        super().mousePressEvent(event)

    def mouseDoubleClickEvent(self, event):
        self.viewer.on_node_double_clicked(self.node_name, self.kind)
        super().mouseDoubleClickEvent(event)


class GenreNetworkCanvas(QGraphicsView):
    selectionChanged = pyqtSignal(str, str)  # name, kind
    zoomChanged = pyqtSignal(float)  # scale factor

    def __init__(self, parent=None):
        super().__init__(parent)
        self._scene = QGraphicsScene(self)
        self.setScene(self._scene)
        self.setRenderHint(QPainter.Antialiasing)
        self.setDragMode(QGraphicsView.ScrollHandDrag)
        self.setTransformationAnchor(QGraphicsView.AnchorUnderMouse)
        self.setResizeAnchor(QGraphicsView.AnchorViewCenter)
        self.setViewportUpdateMode(QGraphicsView.SmartViewportUpdate)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self.setVerticalScrollBarPolicy(Qt.ScrollBarAsNeeded)
        self._nodes: Dict[str, _NodeItem] = {}
        self._open_album: Optional[Callable[[str, str], None]] = None
        self._album_meta: Dict[str, Tuple[str, str, Optional[str], Optional[str]]] = {}
        self._min_scale = 0.05
        self._max_scale = 8.0

    def set_open_album_handler(self, fn: Callable[[str, str], None]) -> None:
        self._open_album = fn

    def wheelEvent(self, event: QWheelEvent) -> None:
        if event.angleDelta().y() == 0:
            return super().wheelEvent(event)
        factor = 1.15 if event.angleDelta().y() > 0 else 1 / 1.15
        self.zoom_by(factor)

    def current_scale(self) -> float:
        return self.transform().m11()

    def zoom_by(self, factor: float) -> None:
        new_scale = self.current_scale() * factor
        if new_scale < self._min_scale or new_scale > self._max_scale:
            return
        self.scale(factor, factor)
        self.zoomChanged.emit(self.current_scale())

    def set_zoom(self, scale: float) -> None:
        scale = max(self._min_scale, min(self._max_scale, float(scale)))
        t = QTransform()
        t.scale(scale, scale)
        self.setTransform(t)
        self.zoomChanged.emit(self.current_scale())

    def zoom_in(self) -> None:
        self.zoom_by(1.25)

    def zoom_out(self) -> None:
        self.zoom_by(1 / 1.25)

    def zoom_reset(self) -> None:
        self.set_zoom(1.0)
        self.fit_view(margin=40)

    def fit_view(self, margin: float = 40.0) -> None:
        rect = self._scene.itemsBoundingRect().adjusted(-margin, -margin, margin, margin)
        if rect.isNull() or rect.width() < 1 or rect.height() < 1:
            return
        self._scene.setSceneRect(rect.adjusted(-200, -200, 200, 200))
        self.fitInView(rect, Qt.KeepAspectRatio)
        # Clamp after fit
        s = self.current_scale()
        if s < self._min_scale:
            self.set_zoom(self._min_scale)
        elif s > self._max_scale:
            self.set_zoom(self._max_scale)
        else:
            self.zoomChanged.emit(s)

    def clear_graph(self) -> None:
        self._scene.clear()
        self._nodes.clear()
        self._album_meta.clear()

    def draw_genre_graph(
        self,
        graph: GenreGraph,
        *,
        show_hierarchy: bool = True,
        show_related: bool = True,
        min_related_weight: float = 5.0,
    ) -> None:
        self.clear_graph()
        nodes = list(graph.nodes.keys())
        edges: List[Tuple[str, str]] = []
        edge_meta: List[Tuple[str, str, str, float]] = []  # a,b,type,weight
        if show_hierarchy:
            for p, c, w, _o in graph.hierarchy_edges():
                edges.append((p, c))
                edge_meta.append((p, c, "hierarchy", w))
        if show_related:
            for a, b, w in graph.related_edges(min_weight=min_related_weight):
                edges.append((a, b))
                edge_meta.append((a, b, "related", w))

        # Cap related edges for readability if huge
        if len(edge_meta) > 2500:
            related = [e for e in edge_meta if e[2] == "related"]
            hier = [e for e in edge_meta if e[2] == "hierarchy"]
            related.sort(key=lambda e: -e[3])
            edge_meta = hier + related[:1500]
            edges = [(a, b) for a, b, _t, _w in edge_meta]

        pos = _force_layout(nodes, edges)
        for a, b, etype, weight in edge_meta:
            if a not in pos or b not in pos:
                continue
            line = QGraphicsLineItem(pos[a][0], pos[a][1], pos[b][0], pos[b][1])
            if etype == "hierarchy":
                line.setPen(QPen(QColor(80, 80, 120, 180), 1.4))
            else:
                alpha = max(40, min(200, int(40 + weight)))
                thick = max(0.6, min(3.0, weight / 40.0))
                line.setPen(QPen(QColor(160, 100, 60, alpha), thick))
            line.setZValue(-1)
            self._scene.addItem(line)

        for name in nodes:
            x, y = pos[name]
            r = 6 + min(14, math.sqrt(max(graph.nodes.get(name, 0), 0)) * 0.4)
            item = _NodeItem(name, "genre", r, self)
            item.setPos(x, y)
            self._scene.addItem(item)
            self._nodes[name] = item
        self.fit_view()

    def draw_bipartite(
        self,
        graph: GenreGraph,
        album_rows: List[Tuple[str, str, str, Optional[str], Optional[str], Set[str]]],
        # artist, album, key, spotify_url, spotify_uri, genres
    ) -> None:
        self.clear_graph()
        genre_names = sorted({g for row in album_rows for g in row[5]})
        album_keys = [row[2] for row in album_rows]
        nodes = genre_names + album_keys
        edges: List[Tuple[str, str]] = []
        for artist, album, key, url, uri, genres in album_rows:
            self._album_meta[key] = (artist, album, url, uri)
            for g in genres:
                edges.append((g, key))

        pos = _force_layout(nodes, edges)
        for a, b in edges:
            if a not in pos or b not in pos:
                continue
            line = QGraphicsLineItem(pos[a][0], pos[a][1], pos[b][0], pos[b][1])
            line.setPen(QPen(QColor(100, 100, 100, 120), 0.8))
            line.setZValue(-1)
            self._scene.addItem(line)

        for g in genre_names:
            x, y = pos[g]
            item = _NodeItem(g, "genre", 8, self)
            item.setPos(x, y)
            self._scene.addItem(item)
            self._nodes[g] = item
        for key in album_keys:
            x, y = pos[key]
            label = self._album_meta[key][1]
            item = _NodeItem(label, "album", 5, self)
            item.node_name = key
            item.setPos(x, y)
            self._scene.addItem(item)
            self._nodes[key] = item
        self.fit_view()

    def highlight(self, names: Set[str]) -> None:
        for name, item in self._nodes.items():
            if name in names:
                item.setPen(QPen(QColor(220, 60, 60), 3))
                item.setZValue(2)
            else:
                if item.kind == "genre":
                    item.setPen(QPen(QColor(30, 60, 90), 1.5))
                else:
                    item.setPen(QPen(QColor(40, 70, 40), 1.2))
                item.setZValue(0)

    def focus_node(self, name: str) -> None:
        item = self._nodes.get(name)
        if item:
            self.centerOn(item)

    def on_node_clicked(self, name: str, kind: str) -> None:
        self.selectionChanged.emit(name, kind)

    def on_node_double_clicked(self, name: str, kind: str) -> None:
        if kind == "album" and self._open_album:
            meta = self._album_meta.get(name)
            if meta:
                self._open_album(meta[2] or "", meta[3] or "")


class GenreNetworkDialog(QDialog):
    """Explore genre / album–genre networks; optionally apply selection as filter."""

    def __init__(
        self,
        library_store: LibraryStore,
        *,
        initial_source: str = "rym",
        initial_genres: Optional[List[str]] = None,
        parent=None,
    ):
        super().__init__(parent)
        self.store = library_store
        self.setWindowTitle("Explore genre network")
        self.resize(1100, 720)
        self._selected_genres: Set[str] = set(initial_genres or [])
        self.apply_genres: List[str] = []
        self._updating_zoom_ui = False

        root = QVBoxLayout(self)
        controls = QHBoxLayout()
        controls.addWidget(QLabel("Source:"))
        self.source_combo = QComboBox()
        self.source_combo.addItems(list(GENRE_SOURCES))
        self.source_combo.setCurrentText(initial_source if initial_source in GENRE_SOURCES else "rym")
        self.source_combo.currentTextChanged.connect(self.reload)
        controls.addWidget(self.source_combo)

        self.mode_combo = QComboBox()
        self.mode_combo.addItems(["Genre network", "Album–genre (scoped)"])
        self.mode_combo.currentTextChanged.connect(self.reload)
        controls.addWidget(self.mode_combo)

        self.show_hierarchy = QCheckBox("Hierarchy")
        self.show_hierarchy.setChecked(True)
        self.show_hierarchy.stateChanged.connect(self.reload)
        controls.addWidget(self.show_hierarchy)
        self.show_related = QCheckBox("Related")
        self.show_related.setChecked(True)
        self.show_related.stateChanged.connect(self.reload)
        controls.addWidget(self.show_related)

        controls.addWidget(QLabel("Min related w:"))
        self.min_weight = QDoubleSpinBox()
        self.min_weight.setRange(0, 500)
        self.min_weight.setValue(float(self.store.config.genre_related_min_weight))
        self.min_weight.valueChanged.connect(self.reload)
        controls.addWidget(self.min_weight)

        self.search = QLineEdit()
        self.search.setPlaceholderText("Jump to genre…")
        self.search.returnPressed.connect(self._jump)
        controls.addWidget(self.search)

        rebuild_btn = QPushButton("Rebuild graph")
        rebuild_btn.clicked.connect(self._rebuild)
        controls.addWidget(rebuild_btn)
        root.addLayout(controls)

        self.canvas = GenreNetworkCanvas()
        self.canvas.selectionChanged.connect(self._on_select)
        self.canvas.zoomChanged.connect(self._on_canvas_zoom)
        self.canvas.set_open_album_handler(self._open_spotify)

        # Navigation toolbar: pan (drag), zoom, fit
        nav = QHBoxLayout()
        nav.addWidget(QLabel("Nav:"))
        zoom_out_btn = QToolButton()
        zoom_out_btn.setText("−")
        zoom_out_btn.setToolTip("Zoom out (scroll wheel)")
        zoom_out_btn.clicked.connect(self.canvas.zoom_out)
        nav.addWidget(zoom_out_btn)

        self.zoom_slider = QSlider(Qt.Horizontal)
        self.zoom_slider.setRange(5, 400)  # percent
        self.zoom_slider.setValue(100)
        self.zoom_slider.setFixedWidth(140)
        self.zoom_slider.setToolTip("Zoom level")
        self.zoom_slider.valueChanged.connect(self._on_zoom_slider)
        nav.addWidget(self.zoom_slider)

        self.zoom_label = QLabel("100%")
        self.zoom_label.setMinimumWidth(44)
        nav.addWidget(self.zoom_label)

        zoom_in_btn = QToolButton()
        zoom_in_btn.setText("+")
        zoom_in_btn.setToolTip("Zoom in (scroll wheel)")
        zoom_in_btn.clicked.connect(self.canvas.zoom_in)
        nav.addWidget(zoom_in_btn)

        fit_btn = QPushButton("Fit")
        fit_btn.setToolTip("Fit graph in view")
        fit_btn.clicked.connect(self.canvas.fit_view)
        nav.addWidget(fit_btn)

        reset_btn = QPushButton("Reset view")
        reset_btn.setToolTip("Fit and recenter")
        reset_btn.clicked.connect(self.canvas.zoom_reset)
        nav.addWidget(reset_btn)

        nav.addWidget(QLabel("· Drag to pan · Scroll to zoom"))
        nav.addStretch(1)
        root.addLayout(nav)

        splitter = QSplitter()
        root.addWidget(splitter)
        splitter.addWidget(self.canvas)

        side = QWidget()
        side_layout = QVBoxLayout(side)
        self.detail = QLabel("Click a node")
        self.detail.setWordWrap(True)
        side_layout.addWidget(self.detail)
        side_layout.addWidget(QLabel("Neighborhood / albums"))
        self.list = QListWidget()
        side_layout.addWidget(self.list)
        apply_btn = QPushButton("Apply as filter")
        apply_btn.clicked.connect(self._apply_filter)
        side_layout.addWidget(apply_btn)
        close_btn = QPushButton("Close")
        close_btn.clicked.connect(self.reject)
        side_layout.addWidget(close_btn)
        splitter.addWidget(side)
        splitter.setStretchFactor(0, 3)
        splitter.setStretchFactor(1, 1)

        self.reload()

    def _on_zoom_slider(self, value: int) -> None:
        if self._updating_zoom_ui:
            return
        self.canvas.set_zoom(value / 100.0)

    def _on_canvas_zoom(self, scale: float) -> None:
        self._updating_zoom_ui = True
        pct = int(round(scale * 100))
        self.zoom_slider.setValue(max(5, min(400, pct)))
        self.zoom_label.setText(f"{pct}%")
        self._updating_zoom_ui = False

    def _source(self) -> str:
        return self.source_combo.currentText()

    def _rebuild(self) -> None:
        rebuild_genre_graph(self.store.db.connect(), self._source())
        self.reload()

    def reload(self, *_args) -> None:
        graph = self.store.ensure_genre_graph(self._source())
        mode = self.mode_combo.currentText()
        if mode.startswith("Album"):
            seeds = list(self._selected_genres) or [
                n
                for n, _c in sorted(graph.nodes.items(), key=lambda t: -t[1])[:8]
                if graph.nodes.get(n, 0) > 0
            ]
            albums = self.store.albums_for_genres(self._source(), seeds, limit=80)
            rows = []
            for a in albums:
                key = f"{a.artist_name}|||{a.album_name}"
                cell = a.genres_for_source(self._source()) if self._source() != "spotify" else None
                if self._source() == "spotify":
                    r = self.store.db.execute(
                        "SELECT genre_spotify FROM artists WHERE artist_name = ?",
                        (a.artist_name,),
                    ).fetchone()
                    cell = r[0] if r else None
                tokens = {p.strip() for p in (cell or "").split(",") if p.strip()}
                if seeds:
                    tokens = {t for t in tokens if t in seeds} or tokens
                rows.append(
                    (a.artist_name, a.album_name, key, a.spotify_url, a.spotify_uri, tokens)
                )
            self.canvas.draw_bipartite(graph, rows)
        else:
            self.canvas.draw_genre_graph(
                graph,
                show_hierarchy=self.show_hierarchy.isChecked(),
                show_related=self.show_related.isChecked(),
                min_related_weight=self.min_weight.value(),
            )
        if self._selected_genres:
            focus = next(iter(self._selected_genres))
            self.canvas.focus_node(focus)
            self._on_select(focus, "genre")

    def _jump(self) -> None:
        name = self.search.text().strip()
        if not name:
            return
        graph = self.store.load_genre_graph(self._source())
        # case-insensitive match
        match = next((n for n in graph.nodes if n.lower() == name.lower()), None)
        if not match:
            match = next((n for n in graph.nodes if name.lower() in n.lower()), None)
        if match:
            self.canvas.focus_node(match)
            self._on_select(match, "genre")

    def _on_select(self, name: str, kind: str) -> None:
        self.list.clear()
        if kind == "album":
            meta = self.canvas._album_meta.get(name)
            if meta:
                self.detail.setText(f"Album: {meta[0]} — {meta[1]}")
                self.list.addItem("Double-click node to open in Spotify")
            return

        graph = self.store.load_genre_graph(self._source())
        self._selected_genres = {name}
        neigh = graph.neighbors(name, include_related=True)
        self.canvas.highlight({name} | neigh)
        self.detail.setText(
            f"Genre: {name} (albums tagged≈{graph.nodes.get(name, 0)})"
        )
        self.list.addItem("— Parents —")
        for p in graph.parents.get(name, []):
            self.list.addItem(f"↑ {p}")
        self.list.addItem("— Children —")
        for c in graph.children.get(name, []):
            self.list.addItem(f"↓ {c}")
        self.list.addItem("— Related —")
        for other, w in graph.related_weighted(
            name, min_weight=self.min_weight.value()
        )[:30]:
            self.list.addItem(f"↔ {other} ({w:.0f})")
        self.list.addItem("— Albums —")
        for album in self.store.albums_for_genres(self._source(), [name], limit=40):
            self.list.addItem(f"♪ {album.artist_name} — {album.album_name}")

    def _apply_filter(self) -> None:
        graph = self.store.load_genre_graph(self._source())
        names = set(self._selected_genres)
        for n in list(names):
            names |= graph.neighbors(n, include_related=True)
        self.apply_genres = sorted(names)
        self.accept()

    def _open_spotify(self, url: str, uri: str) -> None:
        target = None
        if uri and str(uri).startswith("spotify:"):
            target = str(uri).split("?")[0]
        elif url:
            target = SpotifyClient.url_to_uri(str(url)) or url
        if target:
            from PyQt5.QtCore import QUrl
            from PyQt5.QtGui import QDesktopServices

            QDesktopServices.openUrl(QUrl(target))
