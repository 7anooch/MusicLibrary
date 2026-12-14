"""Genre QTreeWidget with compact multi-select (no checkboxes)."""
from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Set

from PyQt5.QtCore import Qt, pyqtSignal
from PyQt5.QtGui import QBrush, QColor
from PyQt5.QtWidgets import (
    QAbstractItemView,
    QAction,
    QApplication,
    QMenu,
    QTreeWidget,
    QTreeWidgetItem,
)

from musiclibrary.genre_graph import GenreGraph


class GenreTreeWidget(QTreeWidget):
    """
    Expand/collapse genre DAG with multi-select highlighting.

    Plain click selects a genre (parents select the whole branch). Ctrl/Cmd-click
    toggles a single name. Multi-parent copies stay in sync by genre name.
    """

    checksChanged = pyqtSignal()  # fired when selection changes (compat name)

    def __init__(self, parent=None):
        super().__init__(parent)
        self.setHeaderHidden(True)
        self.setUniformRowHeights(True)
        self.setAnimated(False)
        self.setItemsExpandable(True)
        self.setExpandsOnDoubleClick(True)
        self.setRootIsDecorated(True)
        self.setIndentation(12)
        self.setVerticalScrollMode(QTreeWidget.ScrollPerPixel)
        # Manage highlight ourselves so plain/Ctrl-click semantics aren't fought by Qt.
        self.setSelectionMode(QAbstractItemView.NoSelection)
        font = self.font()
        font.setPointSize(max(9, font.pointSize() - 1))
        self.setFont(font)
        self.setStyleSheet(
            "QTreeWidget { outline: none; }"
            "QTreeWidget::item { padding: 0px; margin: 0px; min-height: 14px; }"
            "QTreeWidget::item:selected { background: #3d7ea6; color: white; }"
            "QTreeWidget::branch { width: 12px; }"
        )
        self.setContextMenuPolicy(Qt.CustomContextMenu)
        self.customContextMenuRequested.connect(self._show_context_menu)
        self.itemClicked.connect(self._on_item_clicked)
        self._items_by_name: Dict[str, List[QTreeWidgetItem]] = {}
        self._selected: Set[str] = set()
        self._updating = False
        self._related_extra: Set[str] = set()
        self._graph: Optional[GenreGraph] = None
        self._related_min_weight: float = 5.0
        self._enabled_brush = QBrush()
        self._disabled_brush = QBrush(QColor(160, 160, 160))
        self._selected_bg = QBrush(QColor(61, 126, 166))
        self._selected_fg = QBrush(QColor(255, 255, 255))
        self._clear_bg = QBrush()

    def clear_tree(self) -> None:
        self._updating = True
        self.clear()
        self._items_by_name.clear()
        self._selected.clear()
        self._updating = False

    def set_related_params(
        self, graph: Optional[GenreGraph], *, min_weight: float = 5.0
    ) -> None:
        self._graph = graph
        self._related_min_weight = float(min_weight)

    def load_graph(self, graph: GenreGraph) -> None:
        self.clear_tree()
        self._graph = graph
        self._related_extra.clear()
        self._updating = True
        roots = graph.roots()
        placed: Set[str] = set()

        def add_child(parent_item: Optional[QTreeWidgetItem], name: str) -> QTreeWidgetItem:
            item = QTreeWidgetItem([name])
            item.setFlags(Qt.ItemIsEnabled | Qt.ItemIsSelectable)
            item.setData(0, Qt.UserRole, name)
            if parent_item is None:
                self.addTopLevelItem(item)
            else:
                parent_item.addChild(item)
            self._items_by_name.setdefault(name, []).append(item)
            return item

        def build(parent_item: Optional[QTreeWidgetItem], name: str, stack: Set[str]) -> None:
            if name in stack:
                return
            item = add_child(parent_item, name)
            placed.add(name)
            stack.add(name)
            for child in graph.children.get(name, []):
                build(item, child, stack)
            stack.discard(name)

        for root in roots:
            build(None, root, set())

        for name in sorted(graph.nodes):
            if name not in placed:
                add_child(None, name)

        self._updating = False

    def checked_genres(self) -> List[str]:
        """Selected genre names (compat name for filter building)."""
        return sorted(self._selected)

    def clear_checks(self) -> None:
        """Clear genre selection (compat name)."""
        self._updating = True
        self._selected.clear()
        self._related_extra.clear()
        self.clearSelection()
        self._updating = False
        self.checksChanged.emit()

    def set_checked_genres(
        self, names: Iterable[str], *, replace: bool = True
    ) -> None:
        """Select the given genre names (expand ancestors for visibility)."""
        wanted = {n for n in names if n}
        if replace:
            self._selected = set(wanted)
            self._related_extra.clear()
        else:
            self._selected |= wanted
        self._expand_for_names(self._selected)
        self._apply_selection_to_items()
        self.checksChanged.emit()

    def check_extra_genres(self, names: Iterable[str], *, as_related: bool = True) -> None:
        """Add genres to the current selection."""
        extras = {n for n in names if n}
        for name in extras:
            if as_related:
                self._related_extra.add(name)
            self._selected.add(name)
        self._expand_for_names(extras)
        self._apply_selection_to_items()
        self.checksChanged.emit()

    def clear_related_only(self) -> None:
        """Deselect genres that were added via Select related / suggestions."""
        if not self._related_extra:
            return
        self._selected -= self._related_extra
        self._related_extra.clear()
        self._apply_selection_to_items()
        self.checksChanged.emit()

    def select_related_of_checked(self) -> None:
        if not self._graph:
            return
        current = set(self.checked_genres())
        expanded = self._graph.expand_related(
            current, min_weight=self._related_min_weight
        )
        self.check_extra_genres(expanded - current, as_related=True)

    def select_descendants_of_checked(self) -> None:
        if not self._graph:
            return
        current = set(self.checked_genres())
        extras: Set[str] = set()
        for name in current:
            extras |= self._graph.descendants(name)
        self.check_extra_genres(extras - current, as_related=False)

    def apply_presence(self, present: Set[str]) -> None:
        """Grey out / disable genres not in ``present`` (parents stay if any child present)."""
        self._updating = True

        def subtree_present(name: str) -> bool:
            if name in present:
                return True
            items = self._items_by_name.get(name) or []
            for it in items:
                for i in range(it.childCount()):
                    child_name = it.child(i).data(0, Qt.UserRole)
                    if child_name and subtree_present(child_name):
                        return True
            return False

        disabled: Set[str] = set()
        for name, items in self._items_by_name.items():
            ok = subtree_present(name)
            if not ok:
                disabled.add(name)
            for it in items:
                it.setDisabled(not ok)
                it.setForeground(0, self._enabled_brush if ok else self._disabled_brush)

        if disabled & self._selected:
            self._selected -= disabled
            self._related_extra -= disabled
            self._apply_selection_to_items()
        self._updating = False

    def _expand_for_names(self, names: Iterable[str]) -> None:
        for name in names:
            for it in self._items_by_name.get(name, []):
                parent = it.parent()
                while parent is not None:
                    parent.setExpanded(True)
                    parent = parent.parent()

    def _descendant_names(self, item: QTreeWidgetItem) -> Set[str]:
        out: Set[str] = set()
        stack = [item.child(i) for i in range(item.childCount())]
        while stack:
            cur = stack.pop()
            name = cur.data(0, Qt.UserRole)
            if name:
                out.add(name)
            for i in range(cur.childCount()):
                stack.append(cur.child(i))
        return out

    def _apply_selection_to_items(self) -> None:
        """Paint selection via background (works with NoSelection mode)."""
        self._updating = True
        self.clearSelection()
        for name, items in self._items_by_name.items():
            on = name in self._selected
            for it in items:
                if on and not it.isDisabled():
                    it.setSelected(True)
                    it.setBackground(0, self._selected_bg)
                    it.setForeground(0, self._selected_fg)
                else:
                    it.setSelected(False)
                    it.setBackground(0, self._clear_bg)
                    if not it.isDisabled():
                        it.setForeground(0, self._enabled_brush)
        self._updating = False

    def _on_item_clicked(self, item: QTreeWidgetItem, _column: int) -> None:
        if self._updating or item.isDisabled():
            return
        name = item.data(0, Qt.UserRole)
        if not name:
            return
        mods = QApplication.keyboardModifiers()
        ctrl = bool(mods & (Qt.ControlModifier | Qt.MetaModifier))

        if ctrl:
            if name in self._selected:
                self._selected.discard(name)
                self._related_extra.discard(name)
            else:
                self._selected.add(name)
        else:
            # Replace selection: parents take the whole visible branch.
            if item.childCount() > 0:
                item.setExpanded(True)
                self._selected = {name} | self._descendant_names(item)
            else:
                self._selected = {name}
            self._related_extra.clear()

        self._apply_selection_to_items()
        self.checksChanged.emit()

    def _show_context_menu(self, pos) -> None:
        menu = QMenu(self)
        act_related = QAction("Select related", self)
        act_related.triggered.connect(self.select_related_of_checked)
        menu.addAction(act_related)
        act_desc = QAction("Select descendants", self)
        act_desc.triggered.connect(self.select_descendants_of_checked)
        menu.addAction(act_desc)
        act_clear_rel = QAction("Clear related-only", self)
        act_clear_rel.triggered.connect(self.clear_related_only)
        menu.addAction(act_clear_rel)
        menu.exec_(self.viewport().mapToGlobal(pos))
