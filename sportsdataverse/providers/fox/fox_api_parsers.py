"""Parsers for the generated ``fox_api_*`` wrappers (``api.foxsports.com``).

Fox's Bifrost API is a layout API (sections -> tables -> rows -> cells), so a
handful of payload shapes cover the 38 endpoints. The dedicated parsers here are
thin adapters over the proven row builders in :mod:`sportsdataverse._fox_layout`
(the hand-written ``fox_<league>_*`` wrappers use the same ones); everything else
falls through to :func:`parse_fox_api`, a generic "largest record list" flattener. A dedicated parser falls
through only when the body lacks the keys it reads; present but empty is a zero-row frame.

Parser contract: polars by default, pandas via ``return_as_pandas=True``, a
zero-row frame (never an exception) on empty / malformed input, snake_case
column names via :func:`sportsdataverse.dl_utils.underscore`. Bifrost ids stay
strings (``"11195"``); nothing here ever routes an id through a float.
"""

from __future__ import annotations

import json
from collections import deque
from typing import TYPE_CHECKING, Any, Union
from collections.abc import Callable

import polars as pl

from sportsdataverse import _fox_layout as _fx
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _data_only

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "parse_fox_api",
    "parse_fox_api_events",
    "parse_fox_api_header",
    "parse_fox_api_nav",
    "parse_fox_api_polls",
    "parse_fox_api_roster",
    "parse_fox_api_scorechip",
    "parse_fox_api_search",
    "parse_fox_api_standings",
    "parse_fox_api_trending",
]

_Frame = Union[pl.DataFrame, "pd.DataFrame"]


def _flatten(rec: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in rec.items():
        key = f"{prefix}{underscore(str(k))}"
        if isinstance(v, dict):
            out.update(_flatten(v, f"{key}_"))
        elif isinstance(v, list):
            out[key] = json.dumps(v, default=str)
        else:
            out[key] = v
    return out


def _largest_record_list(payload: Any) -> list[dict[str, Any]]:
    """Breadth-first search for the longest list of dicts anywhere in ``payload``."""
    best: list[dict[str, Any]] = []
    queue: deque = deque([payload])
    while queue:
        node = queue.popleft()
        if isinstance(node, dict):
            queue.extend(node.values())
        elif isinstance(node, list):
            recs = [x for x in node if isinstance(x, dict)]
            if len(recs) > len(best):
                best = recs
            queue.extend(recs)
    return best


def _homogenize(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Make each column single-typed (polars refuses mixed ones): an int/float mix is
    promoted to float, any other mix is stringified."""
    kinds: dict[str, set] = {}
    for r in rows:
        for k, v in r.items():
            if v is not None:
                kinds.setdefault(k, set()).add(bool if isinstance(v, bool) else type(v))
    to_float = {k for k, t in kinds.items() if t == {int, float}}
    to_str = {k for k, t in kinds.items() if len(t) > 1} - to_float
    if not (to_float or to_str):
        return rows

    def fix(k: str, v: Any) -> Any:
        if v is None:
            return v
        return float(v) if k in to_float else (str(v) if k in to_str else v)

    return [{k: fix(k, v) for k, v in r.items()} for r in rows]


def _out(rows: list[dict[str, Any]], return_as_pandas: bool) -> _Frame:
    if not rows:
        if return_as_pandas:
            import pandas as pd

            return pd.DataFrame()
        return pl.DataFrame()
    return _fx.frame(_homogenize(rows), return_as_pandas)


@_data_only
def parse_fox_api(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Generic Bifrost / Fox payload -> one row per record of the largest record list.

    Args:
        raw: Decoded JSON body (any Fox endpoint).
        return_as_pandas: Return pandas instead of polars.

    Returns:
        Flattened rows (nested dicts joined with ``_``, lists JSON-encoded); an
        empty frame when the body holds no record list.
        Empty or malformed input returns an empty frame.

    Example:
        Flatten any Fox body::

            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api
            df = parse_fox_api({"items": [{"id": 1, "meta": {"a": "x"}}]})
    """
    try:
        rows = [_flatten(r) for r in _largest_record_list(raw)]
    except (AttributeError, TypeError, ValueError, RecursionError):
        rows = []
    return _out(rows, return_as_pandas)


def _dedicated(builder: Callable[[dict], list[dict]], keys: tuple) -> Callable[..., _Frame]:
    """A layout parser that falls back to :func:`parse_fox_api` only when ``builder`` cannot read the body.

    It cannot when the body carries none of ``keys`` (the top-level keys ``builder`` reads) or
    ``builder`` raised. A body that carries them with an empty table is a zero-row frame: the
    largest-record-list flattener would return rows of whatever other list the body holds, the
    nav and section lists of a standings page (B-GB-02)."""

    def parse(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
        try:
            rows = builder(raw) if isinstance(raw, dict) else []
        except (AttributeError, KeyError, IndexError, TypeError, ValueError, RecursionError):
            rows = None
        if rows or (rows is not None and isinstance(raw, dict) and any(k in raw for k in keys)):
            return _out(rows, return_as_pandas)
        return parse_fox_api(raw, return_as_pandas=return_as_pandas)

    return parse


def _roster_rows(raw: dict) -> list[dict]:
    rows = _fx.parse_roster(raw, "")
    return [{k: v for k, v in r.items() if k != "team_id"} for r in rows]


_events = _dedicated(_fx.parse_segment_events, ("sectionList",))
_standings = _dedicated(_fx.parse_standings, ("standingsSections",))
_polls = _dedicated(_fx.parse_polls, ("standingsSections",))
_nav = _dedicated(_fx.parse_nav_items, ("navItems", "groups"))
_header = _dedicated(_fx.parse_header, ("title", "contentUri"))
_search = _dedicated(_fx.parse_search_results, ("results",))
_trending = _dedicated(_fx.parse_trending, ("data",))
_roster = _dedicated(_roster_rows, ("groups",))


@_data_only
def parse_fox_api_events(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Scoreboard / schedule / segment payloads -> one row per game.

    A body carrying ``sectionList`` with no games is zero rows; only a body without it (the nav shell) goes to
    :func:`parse_fox_api`, the largest-record-list flattener.

    Args:
        raw: What ``fox_api_scoreboard()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_scoreboard
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_events

            df = parse_fox_api_events(fox_api_scoreboard(sport="nfl", return_parsed=False))
            print(df.shape)
    """
    return _events(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_standings(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """``standingsSections`` tables -> wide rows (one per team).

    Zero rows when ``standingsSections`` is present but its tables are empty; :func:`parse_fox_api` only when the
    key is absent.

    Args:
        raw: What ``fox_api_team_standings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_team_standings
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_standings

            df = parse_fox_api_standings(fox_api_team_standings(sport="nfl", team_id="25", return_parsed=False))
            print(df.shape)
    """
    return _standings(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_polls(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """League poll tables -> one row per ranked team.

    Zero rows when ``standingsSections`` is present but its tables are empty; :func:`parse_fox_api` only when the
    key is absent.

    Args:
        raw: What ``fox_api_league_polls()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_league_polls
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_polls

            df = parse_fox_api_polls(fox_api_league_polls(sport="cfb", return_parsed=False))
            print(df.shape)
    """
    return _polls(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_nav(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """teamnav / conferences / explore-browse -> one row per navigable entity.

    Args:
        raw: What ``fox_api_league_teamnav()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_league_teamnav
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_nav

            df = parse_fox_api_nav(fox_api_league_teamnav(sport="nfl", return_parsed=False))
            print(df.shape)
    """
    return _nav(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_header(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Entity header (league or team) -> a single descriptive row.

    Args:
        raw: What ``fox_api_team_header()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_team_header
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_header

            df = parse_fox_api_header(fox_api_team_header(sport="nfl", team_id="25", return_parsed=False))
            print(df.shape)
    """
    return _header(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_search(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Search content / entities / popular -> one row per hit.

    Args:
        raw: What ``fox_api_search_content()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_search_content
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_search

            df = parse_fox_api_search(fox_api_search_content(text="mahomes", return_parsed=False))
            print(df.shape)
    """
    return _search(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_trending(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Trending articles / videos -> one row per item.

    Args:
        raw: What ``fox_api_trending_videos()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_trending_videos
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_trending

            df = parse_fox_api_trending(fox_api_trending_videos(return_parsed=False))
            print(df.shape)
    """
    return _trending(raw, return_as_pandas=return_as_pandas)


@_data_only
def parse_fox_api_roster(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Team roster groups -> one row per athlete (``athlete_id`` as a string).

    Args:
        raw: What ``fox_api_team_roster()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_team_roster
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_roster

            df = parse_fox_api_roster(fox_api_team_roster(sport="nfl", team_id="25", return_parsed=False))
            print(df.shape)
    """
    return _roster(raw, return_as_pandas=return_as_pandas)


def parse_fox_api_scorechip(raw: Any, *, return_as_pandas: bool = False) -> _Frame:
    """Single score chip (one game) -> a one-row frame; empty unless the body carries an ``id``.

    Args:
        raw: What ``fox_api_scorechip()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.providers.fox import fox_api_scorechip
            from sportsdataverse.providers.fox.fox_api_parsers import parse_fox_api_scorechip

            df = parse_fox_api_scorechip(fox_api_scorechip(sport="nfl", chip_id="nfl11195", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(raw, dict) or not raw.get("id"):
        return _out([], return_as_pandas)
    return _out([_flatten(raw)], return_as_pandas)
