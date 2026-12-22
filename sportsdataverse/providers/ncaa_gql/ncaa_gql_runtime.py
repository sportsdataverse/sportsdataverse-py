"""HTTP getter for the GraphQL gateway behind ncaa.com's scoreboards and game pages (``sdataprod.ncaa.com``).

No key. The gateway answers stored queries only: a GET names a query by its hash and passes its variables as JSON. The
wrappers pass a query name and plain values, and this module picks the hash (box scores, team statistics and plays have
one per sport). ncaa.com changes a hash when it ships a new version of a query; the old one then raises
:class:`~sportsdataverse.errors.AssetFetchError` saying so.

The hashes were collected by ``henrygd/ncaa-api`` (https://github.com/henrygd/ncaa-api, MIT License). This is not
stats.ncaa.org.
"""

from __future__ import annotations

import json
from typing import Any

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import LeagueFeed, nodes
from sportsdataverse.errors import AssetFetchError

__all__: list = []

HOST = "https://sdataprod.ncaa.com"
FEED = LeagueFeed()

_QUERIES = {
    "schedule_dates": "a25ad021179ce1d97fb951a49954dc98da150089f9766e7e85890e439516ffbf",
    "scoreboard": "7287cda610a9326931931080cb3a604828febe6fe3c9016a7e4a36db99efdb7c",
    "game": "93a02c7193c89d85bcdda8c1784925d9b64657f73ef584382e2297af555acd4b",
    "scoring_summary": "7f86673d4875cd18102b7fa598e2bc5da3f49d05a1c15b1add0e2367ee890198",
    "championship": "e651c2602fb9e82cdad6e947389600c6b69e0e463e437b78bf7ec614d6d15f80",
}
#: Sport -> (box score hash, team statistics hash).
_BOX = {
    "baseball": (
        "5e92118b2f424040aa96067aba6d34e882165aaf02e9e73cb9d69317066c6ae8",
        "9f790b12845d83075435a1d74724cecbf4af69f4ffe6ccad9c06005ceec2d0cd",
    ),
    "basketball": (
        "4a7fa26398db33de3ff51402a90eb5f25acef001cca28d239fe5361315d1419a",
        "5fcf84602d59c003f37ddd1185da542578080e04fe854e935cbcaee590a0e8a2",
    ),
    "fieldhockey": (
        "eff2e8b300974fd628e8718bfeb476e8d1897eb2a0fda7f8fdcae5b29ce2e54e",
        "9391c78a5e3a61e4c2dbebcf3c94e48387f52f8bdf9896f7391915ec106d6539",
    ),
    "football": (
        "babb939def47c602a6e81af7aa3f6b35197fb1f1b1a2f2b081f3a3e4924be82e",
        "b41348ee662d9236483167395b16bb6ab36b12e2908ef6cd767685ea8a2f59bd",
    ),
    "icehockey": (
        "a4be206372277e685a002162f3caeecbfd9e61905835735d0ea9e48e336cddd4",
        "dd68288eece4c3605421226f17dcb04bf162e17aaed6a634f7bd9b183bb4b47f",
    ),
    "lacrosse": (
        "dfd0e926e92e81c2917b8f4ae564fbdcd5c69cd0441a2a8095b6b09e4cee7c36",
        "d2721fc23441f18b75ab813eadae585fc5c285d746a20c9a442c3c48fd6cb033",
    ),
    "soccer": (
        "c9070c4e5a76468a4025896df89f8a7b22be8275c54a22ff79619cbb27d63d7d",
        "d3009ee734557a3af9b80a1fd0326575799094e8046a4188c6aebea7072ea7bf",
    ),
    "softball": (
        "8fcd4071199071483be215ff66a2e3676f98563e26a7ff1ba113d56ce28a398d",
        "9101d650b971f36a88a82c788a0a8a71cf7546e44cb93a0ce8211ffcc155433c",
    ),
    "volleyball": (
        "4320484382257c2a7ac3be318db2dee09a7fb74029448825c285d5dbdda365ae",
        "9b4d5dcdc81e3df6a8388700f2d54c43a4cf9680ee85eab5b89e4c0e17bedbb2",
    ),
}
_SPORT = {
    "MFB": "football",
    "MBB": "basketball",
    "WBB": "basketball",
    "MBA": "baseball",
    "WSB": "softball",
    "MSO": "soccer",
    "WSO": "soccer",
    "MVB": "volleyball",
    "WVB": "volleyball",
    "WFH": "fieldhockey",
    "MIH": "icehockey",
    "WIH": "icehockey",
    "MLA": "lacrosse",
    "WLA": "lacrosse",
}
_PLAYS = {
    "basketball": "6b1232714a3598954c5bacabc0f81570e16d6ee017c9a6b93b601a3d40dafb98",
    "football": "47928f2cabc7a164f0de0ed535a623bdf5a852cce7c30d6a6972a38609ba46a2",
}
_OTHER_PLAYS = "57f922d56d60d88326b62202b3d88e8cd3cfb6687931bc0b5b3dfab089b84faa"
# Wrapper value -> GraphQL variable, and the variables that travel as numbers.
_VARIABLES = {
    "sport_code": "sportCode",
    "season": "seasonYear",
    "contest_date": "contestDate",
    "contest_id": "contestId",
    "sport_url": "sportUrl",
}
_NUMBERS = frozenset({"division", "season", "week", "year"})


def _hash(operation: str, sport_code: str | None) -> str:
    """The stored query's hash for ``operation`` (and, for box scores and plays, the sport)."""
    if operation in _QUERIES:
        return _QUERIES[operation]
    sport = _SPORT.get(sport_code or "")
    if operation == "pbp":
        return _PLAYS.get(sport or "", _OTHER_PLAYS)
    if sport is None:
        raise ValueError(f"no box score query for sport_code={sport_code!r}; one of {sorted(_SPORT)}")
    return _BOX[sport][0 if operation == "boxscore" else 1]


def _variables(operation: str, values: dict[str, str]) -> dict[str, Any]:
    """The query's variables: renamed, numbers as numbers, with the nulls the game queries declare."""
    if operation == "game":
        return {"id": values.get("contest_id"), "week": None, "staticTestEnv": None}
    if "contest_id" in values:
        return {"contestId": values["contest_id"], "staticTestEnv": None}
    return {_VARIABLES.get(k, k): int(v) if k in _NUMBERS else v for k, v in values.items()}


def _build_query(params: dict[str, Any]) -> dict[str, str]:
    """The query string the gateway sees, from ``operation`` and the wrapper's plain values.

    Codegen calls this too, so a reference page's Example URL is the URL really requested.
    """
    values = {k: _rt._wire_text(v) for k, v in params.items() if v is not None}
    operation = values.pop("operation", "")
    query = {"version": 1, "sha256Hash": _hash(operation, values.get("sport_code"))}
    wire = {
        # compact: the gateway reads the "+" of an encoded space as text and refuses the query
        "extensions": json.dumps({"persistedQuery": query}, separators=(",", ":")),
        "variables": json.dumps(_variables(operation, values), separators=(",", ":")),
    }
    if operation == "championship":
        wire["operationName"] = "get_championship_ncaa"
    return wire


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET one stored query. ``params`` holds ``operation`` and the wrapper's plain values.

    Returns:
        The GraphQL answer with ``_request`` (the plain values) added. ``{}`` on a 204 / 205.

    Raises:
        NoDataError: HTTP 404.
        ValueError: a sport without a box score query, or a value the gateway rejects (HTTP 400 / 422).
        AssetFetchError: any other non-2xx after retries, a dead connection, a body that is not JSON, or a GraphQL
            error inside an HTTP 200 (a changed query hash is one).
    """
    values = {k: _rt._wire_text(v) for k, v in (params or {}).items() if v is not None}
    wire = _build_query(values)
    operation = values.pop("operation", "")
    raw = FEED.get(url, wire, stamp=values, **kwargs)
    errors = nodes(raw, "errors")
    if errors:
        message = str(errors[0].get("message"))
        stale = (
            " (ncaa.com changed this query, so its stored hash is out of date)" if "PersistedQuery" in message else ""
        )
        raise AssetFetchError(f"{_rt._where(url)} {operation}: {message}{stale}")
    return raw
