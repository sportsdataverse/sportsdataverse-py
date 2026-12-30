"""Shared transport and table helpers for the small league feeds (NASCAR, MotoGP, UFC, World Rugby, ...).

Each of these leagues serves the JSON its own site reads: a handful of routes, no key, no published
rate limit. A family's ``<stem>_runtime`` owns a :class:`LeagueFeed` (host manners, request stamp), and its
``<stem>_parsers`` declares one column table per frame and hands it to :func:`table`.

A column table maps the output column to where its value comes from and its dtype::

    BOUTS = {
        "bout_id": ("id", INT),            # a key of the row
        "red_name": ("a.name", STR),       # a dotted path into the row
        "title": BOOL,                     # the column's own name is the key
        "winner_id": (_winner, INT),       # a function of the row
    }

so the frame's schema is fixed whatever the payload holds: an empty or malformed answer is a zero-row frame
with the same columns.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import math
import re
import threading
import time
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping
from typing import Any
from urllib.parse import unquote, urlsplit

import pandas as pd
import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.errors import AssetFetchError, SchemaDriftWarning

__all__: list = []

#: Key the request (its path arguments and query values) is stamped under in a getter's answer.
REQUEST_KEY = "_request"
#: Key a body that is a bare JSON array comes back under, beside the stamp.
ITEMS_KEY = "items"

STR, INT, FLOAT, BOOL, DATE = pl.String, pl.Int64, pl.Float64, pl.Boolean, pl.Date
#: A clock time published without an offset (the venue's or the league's own), kept naive.
LOCAL = pl.Datetime("ms")
#: An instant: an ISO string (UTC when it names no offset), or an epoch in milliseconds.
UTC = pl.Datetime("ms", "UTC")
INTS, STRS = pl.List(pl.Int64), pl.List(pl.String)

# A refusal (403) is answered at once: download() would otherwise back off and ask again.
_RETRY = frozenset({429, 500, 502, 503, 504})


class LeagueFeed:
    """One league host's JSON getter: a request at a time, a pause between two, the request stamped.

    Args:
        routes: Regular expressions with named groups; the first one matching a URL's path names the path
            arguments that go into the stamp (``{"season": "2026", "race_id": "5596"}``).
        headers: Headers every request carries; a caller's ``headers`` win key by key.
        min_interval: Seconds kept between the end of one request and the start of the next.
        retry: Statuses asked again, after a pause. Leave 429 out for a host that asks callers not to.
    """

    def __init__(
        self,
        routes: Iterable[str] = (),
        headers: Mapping[str, str] | None = None,
        min_interval: float = 0.5,
        retry: frozenset[int] = _RETRY,
    ) -> None:
        self.routes = [re.compile(r) for r in routes]
        self.headers = {"Accept": "application/json", **(headers or {})}
        self.min_interval = min_interval
        self.retry = retry
        self._lock = threading.Lock()
        self._last = 0.0

    @contextlib.contextmanager
    def throttle(self) -> Iterator[None]:
        """Hold the feed's one request slot across the send."""
        with self._lock:
            wait = self._last + self.min_interval - time.monotonic()
            if self._last and wait > 0:
                time.sleep(wait)
            try:
                yield
            finally:
                self._last = time.monotonic()

    def path_args(self, url: str) -> dict[str, str]:
        """The path arguments of ``url``, by the names in :attr:`routes`."""
        path = urlsplit(url).path
        for route in self.routes:
            m = route.fullmatch(path)
            if m:
                return {k: unquote(v) for k, v in m.groupdict().items() if v is not None}
        return {}

    def get(
        self, url: str, params: dict | None = None, *, stamp: dict[str, Any] | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        """GET (or POST, with ``data=``) ``url`` as JSON under the shared error vocabulary.

        Args:
            url: The fully built route URL.
            params: Query values; ``None`` is dropped, ``True`` is ``"true"``, ``2026.0`` is ``2026``.
            stamp: What to stamp instead of the path arguments and query values.
            **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

        Returns:
            The JSON object with :data:`REQUEST_KEY` added. A JSON array comes back as
            ``{"items": [...], "_request": {...}}``.
        """
        wire = {k: v if isinstance(v, str) else _rt._wire_text(v) for k, v in (params or {}).items() if v is not None}
        headers = {**self.headers, **(kwargs.pop("headers", None) or {})}
        with self.throttle():
            body = _rt._get(
                url,
                params=wire,
                headers=headers,
                transport=_rt._no_content_transport(),
                retry_statuses=self.retry,
                **kwargs,
            )
        request = {**self.path_args(url), **wire} if stamp is None else stamp
        return {**(body if isinstance(body, dict) else {ITEMS_KEY: body}), REQUEST_KEY: request}

    def pages(self, url: str, params: dict | None, page_count: str, limit: int = 40, **kwargs: Any) -> dict[str, Any]:
        """:meth:`get`, plus the pages after the first (``page`` counts from 0) when the caller named no page.

        Args:
            url: The fully built route URL.
            params: Query values. With a ``page`` among them only that page is fetched.
            page_count: Dotted path of the number of pages in the answer.
            limit: Pages one call may fetch.
            **kwargs: Forwarded to :meth:`get`.

        Returns:
            The first page's answer, its row lists extended by the later pages'.

        Raises:
            ValueError: the answer has more than ``limit`` pages. Nothing is cut short silently.
            AssetFetchError: a later page came without its list.
        """
        body = self.get(url, params, **kwargs)
        if (params or {}).get("page") is not None:
            return body
        count = at(body, page_count) or 1
        if count > limit:
            raise ValueError(f"{url} has {count} pages for these arguments, over {limit}: narrow them, or pass page=")
        if count > 1:
            # Extend only our own page lists. Keep nested row objects unchanged.
            body = {k: list(v) if isinstance(v, list) else v for k, v in body.items()}
        for page in range(1, count):
            with later_page(url, page + 1):
                more = self.get(url, {**(params or {}), "page": page}, **kwargs)
            lists = [k for k, rows in body.items() if isinstance(rows, list) and isinstance(more.get(k), list)]
            if not lists:
                raise AssetFetchError(f"{url} answered page {page + 1} of {count} without its list")
            for key in lists:
                body[key].extend(more[key])
        return body


@contextlib.contextmanager
def later_page(url: str, page: int) -> Iterator[None]:
    """Fetch a page the first one promised: a 204 there is a failed fetch, where a whole answer of 204 is empty."""
    try:
        yield
    except _rt._NoContent as exc:
        raise AssetFetchError(f"{url} answered page {page} without content") from exc


def us_date(path: str) -> Callable[[dict[str, Any]], str | None]:
    """A column source reading the ``mm/dd/yyyy`` date at ``path`` as ``yyyy-mm-dd``."""

    def iso(row: dict[str, Any]) -> str | None:
        month, day, year = [*str(at(row, path) or "").split("/"), "", "", ""][:3]
        return f"{year}-{month:0>2}-{day:0>2}" if year else at(row, path)

    return iso


def without(path: str, *placeholders: Any) -> Callable[[dict[str, Any]], Any]:
    """A column source reading the value at ``path``, null where the feed wrote one of ``placeholders``."""

    def value(row: dict[str, Any]) -> Any:
        found = at(row, path)
        return None if found in placeholders else found

    return value


def without_birth_dates(value: Any, *also: str) -> Any:
    """``value`` without birth dates, at every depth: keys that speak of birth in any spelling, ``DOB``, and ``also``."""
    if isinstance(value, list):
        return [without_birth_dates(item, *also) for item in value]
    if isinstance(value, dict):
        return {
            key: without_birth_dates(item, *also)
            for key, item in value.items()
            if "birth" not in key.lower() and key.lower() not in {"dob", *also}
        }
    return value


def request_of(raw: Any) -> dict[str, Any]:
    """The request stamp of a getter's answer (``{}`` when there is none)."""
    stamp = raw.get(REQUEST_KEY) if isinstance(raw, dict) else None
    return stamp if isinstance(stamp, dict) else {}


def at(node: Any, path: str) -> Any:
    """The value at a dotted ``path`` of nested objects, or ``None``."""
    for key in path.split("."):
        node = node.get(key) if isinstance(node, dict) else None
    return node


def nodes(raw: Any, path: str = ITEMS_KEY) -> list[dict[str, Any]]:
    """The objects at a dotted ``path``: a list's members, or the one object there. Anything else is dropped."""
    found = at(raw, path)
    return [n for n in (found if isinstance(found, list) else [found]) if isinstance(n, dict)]


# Texts the feeds print where a number or a date is missing.
_MISSING = frozenset({"", "-", "--", "n/a", "na", "nan", "null", "none", "tba", "tbd"})
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_WHOLE = re.compile(r"[+-]?\d+(?:\.0+)?")
_BOOLS = {"true": True, "1": True, "y": True, "yes": True, "false": False, "0": False, "n": False, "no": False}


def _to_int(value: Any) -> int | None:
    if isinstance(value, str):
        text = value.strip().replace(",", "")
        if not _WHOLE.fullmatch(text):
            raise ValueError(value)
        return int(text.split(".")[0])
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, float) and not value.is_integer():
        raise ValueError(value)
    return int(value)


def _to_float(value: Any) -> float | None:
    number = float(value.strip().replace(",", "").rstrip("%") if isinstance(value, str) else value)
    return number if math.isfinite(number) else None


def _to_str(value: Any) -> str | None:
    if isinstance(value, (dict, list)):
        raise TypeError("nested value")
    return (value.strip() if isinstance(value, str) else _rt._wire_text(value)) or None


def _to_bool(value: Any) -> bool:
    return _BOOLS[str(value).strip().lower()]


def _to_datetime(value: Any) -> dt.datetime | None:
    if isinstance(value, dt.datetime):
        return value
    if isinstance(value, (int, float)):  # not fromtimestamp(): Windows refuses an instant before 1970
        return _EPOCH + dt.timedelta(milliseconds=value)
    text = re.sub(r"(\.\d{3})\d+", r"\1", value.strip().replace("Z", "+00:00"))
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", re.sub(r"\.(\d{1,2})(?=\D|$)", _pad_fraction, text))
    when = dt.datetime.fromisoformat(text)
    return when if when.year > 1 else None  # 0001-01-01 is .NET's empty date


def _pad_fraction(m: re.Match[str]) -> str:
    return "." + m.group(1).ljust(3, "0")


def _to_utc(value: Any) -> dt.datetime | None:
    when = _to_datetime(value)
    if when is None:
        return None
    return when.replace(tzinfo=dt.timezone.utc) if when.tzinfo is None else when.astimezone(dt.timezone.utc)


def _to_local(value: Any) -> dt.datetime | None:
    when = _to_datetime(value)
    return when.replace(tzinfo=None) if when else None


def _to_date(value: Any) -> dt.date | None:
    if isinstance(value, dt.date) and not isinstance(value, dt.datetime):
        return value
    when = _to_datetime(value[:10] if isinstance(value, str) else value)
    return when.date() if when else None


def _list_of(one: Callable[[Any], Any]) -> Callable[[Any], list]:
    def many(value: Any) -> list:
        if not isinstance(value, list):
            raise TypeError("not a list")
        return [one(v) for v in value if v is not None]

    return many


_CASTS: list[tuple[Any, Callable[[Any], Any]]] = [
    (STR, _to_str),
    (INT, _to_int),
    (FLOAT, _to_float),
    (BOOL, _to_bool),
    (DATE, _to_date),
    (LOCAL, _to_local),
    (UTC, _to_utc),
    (INTS, _list_of(_to_int)),
    (STRS, _list_of(_to_str)),
]


def _cast_for(dtype: Any) -> Callable[[Any], Any]:
    return next(cast for known, cast in _CASTS if known == dtype)


def _column(rows: list[dict[str, Any]], source: Any, dtype: Any) -> tuple[list[Any], list[Any]]:
    """One column's cells, and the values that were there but are not of its dtype."""
    cast = _cast_for(dtype)
    cells: list[Any] = []
    refused: list[Any] = []
    for row in rows:
        value: Any = row
        try:
            value = source(row) if callable(source) else at(row, source)
            missing = value is None or (dtype != STR and isinstance(value, str) and value.strip().lower() in _MISSING)
            cells.append(None if missing else cast(value))
        except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
            cells.append(None)
            refused.append(value)
    return cells, refused


def schema_of(columns: Mapping[str, Any]) -> dict[str, Any]:
    """The polars schema a column table declares."""
    return {name: spec[1] if isinstance(spec, tuple) else spec for name, spec in columns.items()}


def table(
    rows: Iterable[Any], columns: Mapping[str, Any], return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """One output row per object in ``rows``, with exactly the columns and dtypes of ``columns``.

    A value that is not of its column's dtype is null, and :class:`~sportsdataverse.errors.SchemaDriftWarning`
    names the column and one such value, so an upstream change is never silent. Blank texts, ``"-"`` and ``"N/A"``
    are missing values, not drift.

    Args:
        rows: The payload's row objects; anything that is not an object is skipped.
        columns: The column table (see the module docstring).
        return_as_pandas: Return a pandas DataFrame, its ids in a nullable integer dtype.
    """
    kept = [r for r in rows if isinstance(r, dict)]
    schema = schema_of(columns)
    data: dict[str, list[Any]] = {}
    drift: list[str] = []
    for name, spec in columns.items():
        source, dtype = spec if isinstance(spec, tuple) else (name, spec)
        data[name], refused = _column(kept, source, dtype)
        if refused:
            drift.append(f"{name} ({dtype}): {len(refused)} of {len(kept)} values, e.g. {str(refused[0])[:60]!r}")
    if drift:
        warnings.warn(f"values of an unexpected type are null: {'; '.join(drift)}", SchemaDriftWarning, stacklevel=3)
    df = pl.DataFrame(data, schema=schema)
    return _rt._pandas_ids(df) if return_as_pandas else df
