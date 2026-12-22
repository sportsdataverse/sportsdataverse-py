"""Getter for Cricsheet's downloads (cricsheet.org): the download index, archives of match files, and registers.

Cricsheet publishes files, not a query API. A set of matches is one zip of JSON files, read here a match at a time as
the parsers ask for it, so the largest sets fit in memory. The data is under the Open Data Commons Attribution
License.
"""

from __future__ import annotations

import csv
import io
import json
import re
import time
import zipfile
from collections.abc import Iterator, Sequence
from html import unescape
from typing import Any, overload

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import _RETRY, ITEMS_KEY, LeagueFeed
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

FEED = LeagueFeed(min_interval=1.0)
_GENDERS = ("female", "male")
#: Seconds the last archive is kept, so the frames read from one set of matches cost one download.
KEEP_SECONDS = 900.0
_kept: tuple[str, float, bytes] | None = None

_SECTION = re.compile(r"<h5>(.*?)</h5>\s*<table>(.*?)</table>", re.DOTALL)
_COUNT = re.compile(r"<td>\s*([\d,]+)\s*<ul[^>]*>\s*<li><a href=\"/downloads/(\w+?)(?:_(female|male))?_json\.zip\"")
_NAME = re.compile(r'<td class="name">\s*(.*?)\s*(?:<|$)', re.DOTALL)
_WITHHELD = re.compile(r"([\d,]+)\s+match(?:es)?\s+withheld")


class MatchFiles(Sequence[dict[str, Any]]):
    """The matches of one archive, each decoded when it is asked for; ``match_id`` is the file's name."""

    def __init__(self, archive: bytes, match_id: str | None = None) -> None:
        self._zip = zipfile.ZipFile(io.BytesIO(archive))
        names = [n for n in self._zip.namelist() if n.endswith(".json")]
        self._names = [n for n in names if match_id is None or n == f"{match_id}.json"]

    def __len__(self) -> int:
        return len(self._names)

    @overload
    def __getitem__(self, i: int) -> dict[str, Any]: ...
    @overload
    def __getitem__(self, i: slice) -> list[dict[str, Any]]: ...
    def __getitem__(self, i: int | slice) -> dict[str, Any] | list[dict[str, Any]]:
        if isinstance(i, slice):
            return [self._read(n) for n in self._names[i]]
        return self._read(self._names[i])

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return (self._read(n) for n in self._names)

    def _read(self, name: str) -> dict[str, Any]:
        return {"match_id": name.removesuffix(".json"), **json.loads(self._zip.read(name))}


def _index(page: str) -> list[dict[str, Any]]:
    """The download page's sets of matches, one object each."""
    rows = []
    for title, body in _SECTION.findall(page):
        for tr in body.split("<tr>")[1:]:
            name, counts = _NAME.search(tr), _COUNT.findall(tr)
            if not name or not counts:
                continue
            withheld = _WITHHELD.search(re.sub(r"<[^>]*>", " ", tr))
            number = {gender or "matches": int(n.replace(",", "")) for n, _, gender in counts}
            rows.append(
                {
                    "dataset": counts[0][1],
                    "name": unescape(name[1]),
                    "group": re.sub(r"^By | matches$", "", unescape(title)).lower(),
                    **{k: number.get(k, 0) for k in ("matches", *_GENDERS)},
                    "withheld": int(withheld[1].replace(",", "")) if withheld else 0,
                }
            )
    return rows


def _fetch(url: str, **kwargs: Any) -> Any:
    with FEED.throttle(), _rt._transport_errors(url):
        resp = download(url=url, retry_statuses=_RETRY, **kwargs)
    _rt._check_no_content(getattr(resp, "status_code", None))
    _rt._check_response(resp, url)
    return resp


def _archive(url: str, **kwargs: Any) -> bytes:
    global _kept
    kept = _kept
    if kept and kept[0] == url and time.monotonic() - kept[1] < KEEP_SECONDS:
        return kept[2]
    content: bytes = _fetch(url, **kwargs).content
    if not zipfile.is_zipfile(io.BytesIO(content)):
        # After many requests in a row the site answers a "One moment, please..." page with HTTP 200.
        raise AssetFetchError(
            f"{_rt._where(url)} answered with a page in place of the archive: Cricsheet does this after many "
            "requests in a row. Wait a few minutes before asking again."
        )
    _kept = (url, time.monotonic(), content)
    return content


def _route_query(_url: str, _params: dict[str, Any]) -> dict[str, Any]:
    """Nothing is sent as a query: ``gender`` picks the file to read and ``match_id`` a match in it."""
    return {}


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one download and read its rows.

    Args:
        url: The fully built URL.
        params: For an archive, ``gender`` (``"female"`` or ``"male"``, for that half of it) and ``match_id``.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        ``{"items": rows}``: the sets of matches, the lines of a register, or a :class:`MatchFiles`.

    Raises:
        NoDataError: no such set of matches, or no such match in it.
        ValueError: an unknown ``gender``, or HTTP 400 or 422.
        AssetFetchError: any other failed request, or a web page in place of the file.
    """
    asked = {k: v for k, v in (params or {}).items() if v is not None}
    if url.endswith("_json.zip"):
        gender = asked.get("gender")
        if gender is not None and gender not in _GENDERS:
            raise ValueError(f"gender must be female or male, not {gender!r}")
        if gender:
            url = url.replace("_json.zip", f"_{gender}_json.zip")
        match_id = _rt._wire_text(asked["match_id"]) if "match_id" in asked else None
        matches = MatchFiles(_archive(url, **kwargs), match_id)
        if match_id is not None and not matches:
            raise NoDataError(f"{_rt._where(url)} holds no match {match_id}")
        return {ITEMS_KEY: matches}
    resp = _fetch(url, **kwargs)
    if url.endswith(".csv"):
        text = resp.content.decode("utf-8-sig")
        if not text.startswith("identifier,"):
            raise AssetFetchError(f"{_rt._where(url)} answered with something other than the register")
        return {ITEMS_KEY: list(csv.DictReader(io.StringIO(text)))}
    rows = _index(_rt._text_body(resp, url))
    if not rows:
        raise AssetFetchError(f"{_rt._where(url)} answered with a page that lists no downloads")
    return {ITEMS_KEY: rows}
