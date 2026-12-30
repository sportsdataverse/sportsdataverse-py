"""Parser for the generated ``kalshi`` wrappers (Kalshi Trade API v2, market data).

Kalshi wraps each resource in a named key beside a paging ``cursor``, and
``/events`` ships a second list (``milestones``) next to the one you asked for,
so "the single list key" is not a usable rule. Rows come from the first key
present in :data:`RESOURCE_KEYS`, in that order:

* **list** under the resource key (``events``, ``markets``, ``trades``,
  ``series``) -> one row per element;
* **object** under the resource key (``market``, ``event``, and ``series`` on the
  single-series route, which reuses the plural key for one object) -> one row;
* **order book** (``{"orderbook_fp": {"yes_dollars": [[price, size], ...],
  "no_dollars": [...]}}``) -> one row per price level, tagged ``side`` = ``yes``
  / ``no``, with ``price`` and ``size`` kept as the **strings** the API sends
  (they are fixed-point dollar amounts; a float would round them);
* **no resource key at all** (``/exchange/status`` is flat scalars) -> one row.

An order-book row carries only ``side`` / ``price`` / ``size``: the market is a path
parameter and appears nowhere in the body, so add the ticker yourself before concatenating
two books. Polymarket's book, by contrast, repeats its own ``market`` / ``asset_id`` scalars
on every level, because that host puts them in the body.

Tickers (``ticker``, ``event_ticker``, ``series_ticker``) are identifiers such as
``KXNFLGAME-26OCT08TBDAL-DAL`` and are pinned to ``Utf8`` alongside the id
columns.

Only market data is wrapped: ``/portfolio/*`` and order placement need an
RSA-signed ``KALSHI-ACCESS-KEY`` and are out of scope.

Follows the package-wide parser contract: polars by default, pandas via
``return_as_pandas=True``, a zero-row frame (never an exception) on an empty or
malformed payload, snake_cased columns.
"""

from __future__ import annotations

import math
import re
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._parser_common import _normalize_rows
from sportsdataverse.errors import _data_only

__all__ = ["parse_kalshi"]

_ID = re.compile(r"(^|_)(id|code|ticker)$")

# Checked in order: /events ships `milestones` beside `events`, and
# /events/{event_ticker} ships `markets` beside `event`.
RESOURCE_KEYS = ("events", "event", "markets", "market", "trades", "series")

_BOOK_KEY = "orderbook_fp"
_BOOK_SIDES = {"yes_dollars": "yes", "no_dollars": "no"}


def _is_amount(cell: Any) -> bool:
    """Check fixed-point text without rounding. The quote reader checks price bounds."""
    if isinstance(cell, str):
        return re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", cell) is not None
    return type(cell) is int or (isinstance(cell, float) and math.isfinite(cell))


def _is_level(level: Any) -> bool:
    """The first two cells must both contain a fixed-point amount. Ignore trailing metadata."""
    return isinstance(level, (list, tuple)) and len(level) >= 2 and _is_amount(level[0]) and _is_amount(level[1])


def _book_rows(book: dict[str, Any]) -> list[dict[str, Any]]:
    """Omit malformed sides and levels without rounding or sorting valid quotes."""
    rows: list[dict[str, Any]] = []
    for key, side in _BOOK_SIDES.items():
        levels = book.get(key)
        if isinstance(levels, (list, tuple)):
            rows.extend(
                {"side": side, "price": str(level[0]), "size": str(level[1])} for level in levels if _is_level(level)
            )
    return rows


def _as_rows(raw: Any) -> list[dict[str, Any]]:
    """Apply the module row rule; ``[]`` for anything unusable."""
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, dict)]
    if not isinstance(raw, dict) or not raw:
        return []
    book = raw.get(_BOOK_KEY)
    if isinstance(book, dict):
        return _book_rows(book)
    for key in RESOURCE_KEYS:
        value = raw.get(key)
        if isinstance(value, list):
            return [r for r in value if isinstance(r, dict)]
        if isinstance(value, dict):
            return [value]
    scalars = {k: v for k, v in raw.items() if not isinstance(v, (list, dict))}
    # /exchange/status has no resource key; its own scalars are the row. A body of
    # nothing but a cursor is an exhausted page, not a row.
    if scalars and set(scalars) != {"cursor"}:
        return [raw]
    return []


def _to_frame(rows: list[dict[str, Any]]) -> pl.DataFrame:
    return _normalize_rows(rows, text_ids=_ID)


@_data_only
def parse_kalshi(
    raw: dict[str, Any] | list[Any] | None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Parse any Kalshi market-data body into a tidy frame.

    Args:
        raw: a decoded Kalshi v2 body -- a resource envelope, an order book, or
            the flat ``/exchange/status`` object (see the module docstring).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per event / market / trade / series / price level, snake_cased,
        with id and ticker columns pinned to ``Utf8`` and nested lists
        JSON-encoded. A zero-row frame when the payload is ``None``, empty,
        malformed, or an exhausted page carrying only a cursor.

    Example:
        Quick start::

            from sportsdataverse.odds import kalshi_markets

            df = kalshi_markets(event_ticker="KXNFLGAME-26OCT08TBDAL", limit="100")
            print(df.shape)

        Pipeline next step (one line)::

            df.select("ticker", "title", "yes_bid_dollars", "yes_ask_dollars", "volume_fp")

    See Also:
        * `Kalshi API docs`_ -- the market-data routes this family wraps.

    .. _Kalshi API docs: https://docs.kalshi.com/
    """
    df = _to_frame(_as_rows(raw))
    return _as_pandas(df) if return_as_pandas else df
