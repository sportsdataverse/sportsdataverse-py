"""Getter for the National Lacrosse League's stats feed, ``nllstatsapp.aordev.com`` (the data behind nll.com).

The feed has one route; ``data_type`` names the query. It answers a season, phase or week it does not have with
HTTP 200 and a body without rows, which becomes :class:`~sportsdataverse.errors.NoDataError` here.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, at, nodes
from sportsdataverse.errors import NoDataError

__all__: list = []

FEED = LeagueFeed(min_interval=1.0)
#: The feed's season id is 200 for 2000-01, whose END year is 2001.
SEASON_OFFSET = 1801
PHASES = ("REG", "PO")
# Where each query's rows are; an answer with nothing there is the feed's way of saying "not found".
_ROWS = {"standings": "standings_pretty", "teams": "map", "players": "map", "match": "details"}


def _current_season() -> int:
    """The END year of the season in progress, or of the next one from September."""
    today = dt.date.today()
    return today.year + (today.month >= 9)


def _route_query(_url: str, params: dict[str, Any]) -> dict[str, Any]:
    """The feed's own query for a wrapper's arguments."""
    query = {k: v for k, v in params.items() if v is not None}
    if query.get("data_type") not in ("schedule", "standings", "teams", "players"):
        return query  # a match is asked for by its id alone
    season = int(query.pop("season", None) or _current_season())
    query["season_id"] = season - SEASON_OFFSET
    if query["data_type"] == "schedule":
        if query.setdefault("phase", "REG") not in PHASES:
            raise ValueError(f"phase must be one of {', '.join(PHASES)}, not {query['phase']!r}")
        if "week" not in query:
            query["mode"] = "full"
    return query


def _has_rows(kind: str, body: dict[str, Any]) -> bool:
    if kind == "schedule":
        return any(match.get("id") is not None for week in nodes(body) for match in nodes(week, "matches"))
    return bool(at(body, _ROWS[kind]))


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """Send one query to the feed.

    Args:
        url: The feed's address.
        params: ``data_type``, and the query's arguments. ``season`` is the END year (2027 = 2026-27); left out,
            the season in progress.
        **kwargs: Forwarded to :func:`sportsdataverse.dl_utils.download`.

    Returns:
        The JSON object stamped with the request; the schedule's bare array comes back under ``items``.

    Raises:
        NoDataError: the feed has no such season, phase, week or match.
        ValueError: an unknown ``phase``, or HTTP 400 or 422.
        AssetFetchError: any other failed request.
    """
    query = _route_query(url, params or {})
    stamp = {**query}
    if "season_id" in stamp:
        stamp["season"] = stamp["season_id"] + SEASON_OFFSET
    body = FEED.get(url, query, stamp=stamp, **kwargs)
    kind = query.get("data_type")
    if kind and not _has_rows(kind, body):
        asked = ", ".join(f"{k}={v}" for k, v in stamp.items() if k not in ("data_type", "season_id", "mode"))
        raise NoDataError(f"the National Lacrosse League feed has no {kind} for {asked}")
    return body
