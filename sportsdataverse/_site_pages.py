"""Read the data a league's own web page carries, for leagues whose site has no public JSON route.

A family's runtime owns a :class:`SitePages`, which maps each page's path to one of the readers here:
:func:`next_props`, :func:`flight`, :func:`flights`, :func:`tables` or :func:`articles`. A reader turns the page's text
into a JSON-shaped dict, so parsers and their fixtures work as they do for a JSON feed.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
from collections.abc import Callable, Iterator, Mapping
from html.parser import HTMLParser
from typing import Any
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import _RETRY, REQUEST_KEY, LeagueFeed
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError

__all__: list = []

Reader = Callable[[str], "dict[str, Any] | None"]

_NEXT = re.compile(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.DOTALL)
_PUSH = re.compile(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', re.DOTALL)
_ROW = re.compile(r"(?:^|\n)[0-9a-f]+:(?=[\[{])")
_HEADINGS = frozenset({"h1", "h2", "h3", "h4"})


class SitePages(LeagueFeed):
    """A :class:`LeagueFeed` whose routes are web pages.

    Args:
        pages: A page's path as a regular expression (its named groups are the path arguments the answer is
            stamped with), and the reader for that page.
        feed: The feed of the same source, whose request slot the pages then share.
    """

    def __init__(self, pages: Mapping[str, Reader], feed: LeagueFeed | None = None) -> None:
        super().__init__(routes=pages, headers={"Accept": "text/html"})
        self.readers = list(zip(self.routes, pages.values(), strict=True))
        self.feed = feed

    @contextlib.contextmanager
    def throttle(self) -> Iterator[None]:
        """The request slot: the shared feed's, or this one's own."""
        with self.feed.throttle() if self.feed else super().throttle():
            yield

    def get(
        self, url: str, params: dict | None = None, *, stamp: dict[str, Any] | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        """GET one page and read its data; the arguments are :meth:`LeagueFeed.get`'s.

        Raises:
            AssetFetchError: the page came without its data, which is a changed site and not an empty answer.
        """
        wire = {k: _rt._wire_text(v) for k, v in (params or {}).items() if v is not None}
        headers = {**self.headers, **(kwargs.pop("headers", None) or {})}
        with self.throttle(), _rt._transport_errors(url):
            resp = download(url=url, params=wire, headers=headers, retry_statuses=_RETRY, **kwargs)
        _rt._check_no_content(getattr(resp, "status_code", None))
        page = _rt._text_body(resp, url)
        path = urlsplit(url).path
        read = next(reader for route, reader in self.readers if route.fullmatch(path))
        data = read(page)
        if data is None:
            raise AssetFetchError(f"{_rt._where(url)} answered with a page that does not carry its data")
        return {**data, REQUEST_KEY: {**self.path_args(url), **wire} if stamp is None else stamp}


def next_props(*keys: str) -> Reader:
    """Reader of a Next.js pages-router page: its ``pageProps`` when they have every key, cut to ``keys``."""

    def read(html: str) -> dict[str, Any] | None:
        found = _NEXT.search(html)
        props = json.loads(found[1]).get("props", {}).get("pageProps", {}) if found else {}
        return {k: props[k] for k in keys} if all(k in props for k in keys) else None

    return read


def _objects(node: Any) -> Iterator[dict[str, Any]]:
    if isinstance(node, dict):
        yield node
        node = list(node.values())
    if isinstance(node, list):
        for child in node:
            yield from _objects(child)


def flight(*keys: str) -> Reader:
    """Reader of a Next.js app-router page: the first object in its stream with every key, cut to ``keys``.

    A value the stream sends once and points to everywhere else is put in every place, and its ``undefined`` is null.
    """

    def read(html: str) -> dict[str, Any] | None:
        return next(iter(_flights(html, keys)), None)

    return read


def flights(*keys: str) -> Reader:
    """:func:`flight`, for a page that prints one table per group: ``{"blocks": [...]}``, every object with the keys."""

    def read(html: str) -> dict[str, Any] | None:
        blocks = _flights(html, keys)
        return {"blocks": blocks} if blocks else None

    return read


def _flights(html: str, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    text = "".join(json.loads(chunk) for chunk in _PUSH.findall(html))
    decoder = json.JSONDecoder()
    rows: dict[str, Any] = {}
    for row in _ROW.finditer(text):
        # a row of another kind is a module reference or plain text
        with contextlib.suppress(json.JSONDecodeError):
            rows[row[0].strip().rstrip(":")] = decoder.raw_decode(text, row.end())[0]
    found = [node for tree in rows.values() for node in _objects(tree) if all(k in node for k in keys)]
    return [block for i, node in enumerate(found, 1) if (block := _read_block(i, node, keys, rows)) is not None]


def _read_block(i: int, node: dict[str, Any], keys: tuple[str, ...], rows: Mapping[str, Any]) -> dict[str, Any] | None:
    try:
        return {k: _follow(node[k], rows) for k in keys}
    except ValueError as exc:
        logging.getLogger(__name__).warning("Skipping page block %d with invalid reference: %s", i, exc)
        return None


_REF = re.compile(r"\$([0-9a-f]+)((?::[^:]+)*)")


def _follow(value: Any, rows: Mapping[str, Any], path: tuple[str, ...] = ()) -> Any:
    """Resolve a stream reference without discarding unrelated blocks on a broken path."""
    if isinstance(value, list):
        return [_follow(v, rows, path) for v in value]
    if isinstance(value, dict):
        return {k: _follow(v, rows, path) for k, v in value.items()}
    if value == "$undefined":
        return None
    ref = _REF.fullmatch(value) if isinstance(value, str) else None
    if not ref:
        return value
    if ref[1] not in rows:
        if ref[2]:
            raise ValueError(f"missing stream row {ref[1]}")
        return value  # a bare literal such as a price
    if value in path or len(path) > 5:
        raise ValueError(f"cycle or excessive nesting at row {ref[1]}")
    node = _resolve_path(rows[ref[1]], ref)
    return _follow(node, rows, (*path, value))


def _resolve_path(node: Any, ref: re.Match[str]) -> Any:
    for i, key in enumerate(ref[2].split(":")[1:], 1):
        if isinstance(node, dict) and key in node:
            node = node[key]
        elif isinstance(node, list) and (key == "props" or key.isdecimal()):
            index = 3 if key == "props" else int(key)
            if index >= len(node):
                raise ValueError(f"row {ref[1]} segment {i} index out of range")
            node = node[index]
        else:
            raise ValueError(f"row {ref[1]} segment {i} missing or invalid")
    return node


class _Tables(HTMLParser):
    """Collects every table under the heading above it."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: list[dict[str, Any]] = []
        self.heading = ""
        self.row: dict[str, Any] | None = None
        self.text: list[str] | None = None
        self.all_headers = True

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        names = dict(attrs)
        if tag in _HEADINGS:
            self.text = []
        elif tag == "table":
            self.tables.append({"title": self.heading, "columns": [], "rows": []})
        elif tag == "tr" and self.tables:
            self.row, self.all_headers = {"cells": [], "href": None, "images": []}, True
        elif self.row is not None:
            self._in_row(tag, names)

    def _in_row(self, tag: str, names: dict[str, str | None]) -> None:
        assert self.row is not None
        if tag in {"td", "th"}:
            self.text = []
            self.all_headers = self.all_headers and tag == "th"
        elif tag == "a" and self.row["href"] is None:
            self.row["href"] = names.get("href")
        elif tag == "img" and names.get("alt"):
            self.row["images"].append(names["alt"])

    def _take(self) -> str:
        text, self.text = " ".join("".join(self.text or []).split()), None
        return text

    def handle_endtag(self, tag: str) -> None:
        if tag in _HEADINGS and self.text is not None:
            self.heading = self._take()
        elif tag == "tr" and self.row is not None:
            table = self.tables[-1]
            if self.all_headers and not table["columns"]:
                table["columns"] = self.row["cells"]
            else:
                table["rows"].append(self.row)
            self.row = None
        elif self.text is None:
            return
        elif tag in {"td", "th"} and self.row is not None:
            self.row["cells"].append(self._take())
        elif tag in {"span", "div"}:
            self.text.append(" ")

    def handle_data(self, data: str) -> None:
        if self.text is not None:
            self.text.append(data)


def tables(html: str) -> dict[str, Any] | None:
    """Reader of a page's HTML tables: ``{"tables": [{title, columns, rows: [{cells, href, images}]}]}``."""
    parser = _Tables()
    parser.feed(html)
    return {"tables": parser.tables} if parser.tables else None


class _Articles(HTMLParser):
    """Collects every ``<article id>`` block."""

    def __init__(self) -> None:
        super().__init__()
        self.articles: list[dict[str, Any]] = []
        self.card: dict[str, Any] | None = None
        self.in_title = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        names = dict(attrs)
        if tag == "article" and names.get("id"):
            self.card = {"id": names["id"], "date": None, "title": None, "texts": [], "links": []}
            self.articles.append(self.card)
        elif self.card is None:
            return
        elif tag == "time" and self.card["date"] is None:
            self.card["date"] = names.get("datetime")
        elif tag == "a" and names.get("aria-label"):
            self.card["links"].append({"label": names["aria-label"], "href": names.get("href")})
        elif tag == "img" and names.get("alt"):
            self.card["texts"].append(names["alt"])
        elif tag in _HEADINGS:
            self.in_title = True

    def handle_endtag(self, tag: str) -> None:
        if tag == "article":
            self.card = None
        elif tag in _HEADINGS:
            self.in_title = False

    def handle_data(self, data: str) -> None:
        text = " ".join(data.split())
        if self.card is None or not text:
            return
        if self.in_title:
            self.card["title"] = f"{self.card['title'] or ''} {text}".strip()
        else:
            self.card["texts"].append(text)


def articles(html: str) -> dict[str, Any] | None:
    """Reader of a page's ``<article id>`` blocks: ``{"articles": [{id, date, title, texts, links}]}``."""
    parser = _Articles()
    parser.feed(html)
    return {"articles": parser.articles} if parser.articles else None
