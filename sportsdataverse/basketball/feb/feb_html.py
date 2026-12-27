"""The small HTML tree that the FEB page parsers read (stdlib ``html.parser``)."""

from __future__ import annotations

import re
from html.parser import HTMLParser
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

__all__: List[str] = []

_VOID = frozenset(
    {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
)


class _Node:
    """One element: tag, attributes, children (``_Node`` or text) and parent."""

    __slots__ = ("attrs", "children", "parent", "tag")

    def __init__(self, tag: str, attrs: Sequence[Tuple[str, Optional[str]]], parent: Optional["_Node"]) -> None:
        self.tag = tag
        self.attrs: Dict[str, Optional[str]] = dict(attrs)
        self.children: List[Union["_Node", str]] = []
        self.parent = parent

    def iter(self) -> Iterator["_Node"]:
        """Descendants in document order through an explicit stack (deep pages cannot recurse)."""
        stack: List[Union["_Node", str]] = list(reversed(self.children))
        while stack:
            node = stack.pop()
            if isinstance(node, _Node):
                yield node
                stack.extend(reversed(node.children))

    def text(self) -> str:
        """Collapsed text of the subtree; ``<br>`` separates words (``SABADO<br/>17/10/2026``)."""
        parts: List[str] = []
        stack: List[Union["_Node", str]] = list(reversed(self.children))
        while stack:
            node = stack.pop()
            if isinstance(node, _Node):
                if node.tag == "br":
                    parts.append(" ")
                stack.extend(reversed(node.children))
            else:
                parts.append(node)
        return re.sub(r"\s+", " ", "".join(parts)).strip()

    def classes(self) -> set:
        """The element's CSS classes."""
        return set((self.attrs.get("class") or "").split())

    def find(
        self,
        tag: Optional[str] = None,
        cls: Optional[str] = None,
        id_end: Optional[str] = None,
        name_end: Optional[str] = None,
    ) -> Optional["_Node"]:
        """First descendant matching every given criterion, else ``None``."""
        return next(self.findall(tag, cls, id_end, name_end), None)

    def findall(
        self,
        tag: Optional[str] = None,
        cls: Optional[str] = None,
        id_end: Optional[str] = None,
        name_end: Optional[str] = None,
    ) -> Iterator["_Node"]:
        """Descendants matching every given criterion (tag, class, id suffix, name suffix)."""
        for n in self.iter():
            if tag and n.tag != tag:
                continue
            if cls and cls not in n.classes():
                continue
            if id_end and not (n.attrs.get("id") or "").endswith(id_end):
                continue
            if name_end and not (n.attrs.get("name") or "").endswith(name_end):
                continue
            yield n


class _Builder(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = self.cur = _Node("#root", (), None)

    def handle_starttag(self, tag: str, attrs: Any) -> None:
        node = _Node(tag, attrs, self.cur)
        self.cur.children.append(node)
        if tag not in _VOID:
            self.cur = node

    def handle_startendtag(self, tag: str, attrs: Any) -> None:
        self.cur.children.append(_Node(tag, attrs, self.cur))

    def handle_endtag(self, tag: str) -> None:
        n: Optional[_Node] = self.cur
        while n is not None and n.tag != tag:
            n = n.parent
        if n is not None and n.parent is not None:  # unmatched end tags are ignored
            self.cur = n.parent

    def handle_data(self, data: str) -> None:
        self.cur.children.append(data)


def _dom(html: str) -> _Node:
    b = _Builder()
    b.feed(html)
    b.close()
    return b.root
