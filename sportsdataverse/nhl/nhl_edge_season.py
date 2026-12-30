"""NHL EDGE season tables: one row per skater, goalie or team.

NHL EDGE (puck and player tracking) is published one player, or one team, and
one topic at a time: a skater's season is six separate ``api-web.nhle.com/v1/edge``
pages. This module reads those pages into one wide row per skater, goalie or
team, so a season can be sorted, joined and modeled.

Three functions, usable apart:

- :func:`nhl_edge_season_ids` lists who played in a season (EDGE has no index).
- :func:`nhl_edge_season_rows` turns pages already fetched into the table, with
  no network access. A producer with its own cache calls this one.
- :func:`nhl_edge_season` does both, fetching the pages itself.

**Coverage starts in 2021-22** (``season=2022``): EDGE answers 404 for every
earlier season. The playoffs are there too (``game_type=3``).

**Units.** Speeds are km/h and distances km, the feed's ``metric`` values. The
burst counts keep the feed's mph bands: ``speed_bursts_20`` is bursts of 20 to
22 mph, ``speed_bursts_22`` over 22 mph.

**Percentiles and ranks are EDGE's own.** ``*_percentile`` (0 to 1) places a
skater among the season's forwards or among its defensemen, never both, so sort
on the value, not the percentile, to compare the two. Teams have ``*_rank``
(1 is best). More is better except for defensive-zone time, defensive-zone
starts and a goalie's goals against, where the lowest value gets the top place.

**The team on a player row is today's.** EDGE puts a player's current (or last)
club on every season's page, so the column is ``current_team_abbrev``: do not
group a past season by it. The season totals cover every club played for.

**Null is "EDGE has none", never "not fetched".** EDGE answers 404 for one page
of a player who has others (a skater with no tracked shot has no shot-speed
page), and leaves out a strength a player never played. Those cells are null. A
page the caller did not supply raises, so a half-fetched season cannot pass for
a whole one.

Example:
    Quick start::

        from sportsdataverse.nhl import nhl_edge_season, nhl_edge_skating_value

        skaters = nhl_edge_season(2024, player_ids=[8478402, 8479318])
        print(skaters.select("player_name", "top_speed", "distance_km"))
        print(nhl_edge_skating_value(season=2024, detail_frames=skaters))

See Also:
    * `nhl-api-py`_ -- Python NHL API client (companion data source).

.. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
"""

from __future__ import annotations

import time
from collections.abc import Iterable, Mapping
from typing import Any, Literal, NamedTuple, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _get, format_nhl_season
from sportsdataverse.errors import NoDataError
from sportsdataverse.nhl.nhl_api_web import nhl_club_schedule_season, nhl_club_stats

__all__ = ["EDGE_SEASON_PAGES", "nhl_edge_season", "nhl_edge_season_ids", "nhl_edge_season_rows"]

EdgeKind = Literal["skater", "goalie", "team"]

#: The ``/v1/edge/{page}/{id}/{season}/{game_type}`` pages each kind of row is read from.
EDGE_SEASON_PAGES: dict[str, tuple[str, ...]] = {
    "skater": (
        "skater-detail",
        "skater-skating-speed-detail",
        "skater-skating-distance-detail",
        "skater-shot-speed-detail",
        "skater-zone-time",
        "skater-shot-location-detail",
    ),
    "goalie": (
        "goalie-detail",
        "goalie-5v5-detail",
        "goalie-save-percentage-detail",
        "goalie-shot-location-detail",
    ),
    "team": (
        "team-detail",
        "team-skating-speed-detail",
        "team-skating-distance-detail",
        "team-shot-speed-detail",
        "team-zone-time-details",
        "team-shot-location-detail",
    ),
}

_FIRST_SEASON = 2022
_EDGE_URL = "https://api-web.nhle.com/v1/edge/{page}/{id}/{season}/{game_type}"


class _Cell(NamedTuple):
    """Where one output column is read from: a page, the row of a list (if any), and the keys to a value."""

    dtype: Any
    page: str
    path: tuple[str, ...]
    row: Mapping[str, str] = {}


# ---------------------------------------------------------------------------
# Column maps
# ---------------------------------------------------------------------------

_STRENGTHS = {"": "all", "_es": "es", "_pp": "pp", "_pk": "pk"}
_ZONES = {"oz": "offensiveZone", "nz": "neutralZone", "dz": "defensiveZone"}
_BURSTS = {"speed_bursts_18": "bursts18To20", "speed_bursts_20": "bursts20To22", "speed_bursts_22": "burstsOver22"}
_SHOT_BANDS = {
    "shots_70_to_80_mph": "shotAttempts70To80",
    "shots_80_to_90_mph": "shotAttempts80To90",
    "shots_90_to_100_mph": "shotAttempts90To100",
    "shots_over_100_mph": "shotAttemptsOver100",
}
#: Shot-location groups. ``""`` is every location. The other three do not add up to it: shots from the
#: remaining areas (sharp angles, outside the zone) are in no group.
_LOCATIONS = {"": "all", "_high": "high", "_mid": "mid", "_long": "long"}


def _measured(
    columns: dict[str, _Cell],
    name: str,
    dtype: Any,
    page: str,
    path: tuple[str, ...],
    unit: str,
    standing: str,
    row: Mapping[str, str] = {},  # noqa: B006 -- never mutated
) -> None:
    """Add ``name`` and its ``name_percentile`` / ``name_rank`` twin, both under ``path``."""
    columns[name] = _Cell(dtype, page, (*path, unit), row)
    columns[f"{name}_{standing}"] = _Cell(
        pl.Float64 if standing == "percentile" else pl.Int64, page, (*path, standing), row
    )


def _movement_columns(prefix: str, standing: str, zone_page: str, team: bool) -> dict[str, _Cell]:
    """Skating speed, distance, shot speed and zone time: the pages skaters and teams share."""
    out: dict[str, _Cell] = {}
    every = {"positionCode": "all"} if team else {}
    page, block = f"{prefix}-skating-speed-detail", "skatingSpeedDetails"
    _measured(out, "top_speed", pl.Float64, page, (block, "maxSkatingSpeed"), "metric", standing, every)
    for name, key in _BURSTS.items():
        _measured(out, name, pl.Int64, page, (block, key), "value", standing, every)

    page, block = f"{prefix}-skating-distance-detail", "skatingDistanceDetails"
    for suffix, code in _STRENGTHS.items():
        row = {"strengthCode": code, **every}
        for name, key in (("distance_km", "distanceTotal"), ("distance_km_per_60", "distancePer60")):
            if suffix:
                out[f"{name}{suffix}"] = _Cell(pl.Float64, page, (block, key, "metric"), row)
            else:
                _measured(out, name, pl.Float64, page, (block, key), "metric", standing, row)
    row = {"strengthCode": "all", **every}
    _measured(out, "distance_km_max_game", pl.Float64, page, (block, "distanceMaxGame"), "metric", standing, row)
    _measured(out, "distance_km_max_period", pl.Float64, page, (block, "distanceMaxPeriod"), "metric", standing, row)

    page, block = f"{prefix}-shot-speed-detail", "shotSpeedDetails"
    every = {"position": "all"} if team else {}  # this page alone says "position"
    _measured(out, "top_shot_speed", pl.Float64, page, (block, "topShotSpeed"), "metric", standing, every)
    _measured(out, "avg_shot_speed", pl.Float64, page, (block, "avgShotSpeed"), "metric", standing, every)
    for name, key in _SHOT_BANDS.items():
        if team and key in ("shotAttempts70To80", "shotAttempts80To90"):  # the feed ranks neither
            out[name] = _Cell(pl.Int64, page, (block, key, "value"), every)
        else:
            _measured(out, name, pl.Int64, page, (block, key), "value", standing, every)

    for suffix, code in _STRENGTHS.items():
        row = {"strengthCode": code}
        for name, key in _ZONES.items():
            out[f"{name}_time_pct{suffix}"] = _Cell(pl.Float64, zone_page, ("zoneTimeDetails", f"{key}Pctg"), row)
            if not suffix:
                out[f"{name}_time_pct_{standing}"] = _Cell(
                    pl.Float64 if standing == "percentile" else pl.Int64,
                    zone_page,
                    ("zoneTimeDetails", f"{key}{standing.title()}"),
                    row,
                )
    return out


def _location_columns(
    page: str, keys: Mapping[str, tuple[str, Any]], standing: str, row: Mapping[str, str]
) -> dict[str, _Cell]:
    """Shot totals by location group, each with its percentile or rank."""
    out: dict[str, _Cell] = {}
    for suffix, code in _LOCATIONS.items():
        where = {"locationCode": code, **row}
        for name, (key, dtype) in keys.items():
            out[f"{name}{suffix}"] = _Cell(dtype, page, ("shotLocationTotals", key), where)
            out[f"{name}{suffix}_{standing}"] = _Cell(
                pl.Float64 if standing == "percentile" else pl.Int64,
                page,
                ("shotLocationTotals", f"{key}{standing.title()}"),
                where,
            )
    return out


_SHOOTING = {"sog": ("sog", pl.Int64), "goals": ("goals", pl.Int64), "shooting_pct": ("shootingPctg", pl.Float64)}
_SAVING = {
    "shots_against": ("shotsAgainst", pl.Int64),
    "saves": ("saves", pl.Int64),
    "goals_against": ("goalsAgainst", pl.Int64),
    "save_pct": ("savePctg", pl.Float64),
}


def _skater_columns() -> dict[str, _Cell]:
    page = "skater-detail"
    out = {
        "current_team_abbrev": _Cell(pl.Utf8, page, ("player", "team", "abbrev")),
        "position": _Cell(pl.Utf8, page, ("player", "position")),
        "shoots": _Cell(pl.Utf8, page, ("player", "shootsCatches")),
        "games_played": _Cell(pl.Int64, page, ("player", "gamesPlayed")),
        "assists": _Cell(pl.Int64, page, ("player", "assists")),
        "points": _Cell(pl.Int64, page, ("player", "points")),
    }
    out.update(_movement_columns("skater", "percentile", "skater-zone-time", team=False))
    for name, key in _ZONES.items():
        start = f"{key}StartsPctg"
        out[f"{name}_start_pct"] = _Cell(pl.Float64, "skater-zone-time", ("zoneStarts", start))
        out[f"{name}_start_pct_percentile"] = _Cell(
            pl.Float64, "skater-zone-time", ("zoneStarts", f"{start}Percentile")
        )
    out.update(_location_columns("skater-shot-location-detail", _SHOOTING, "percentile", {}))
    return out


def _goalie_columns() -> dict[str, _Cell]:
    page = "goalie-detail"
    out = {
        "current_team_abbrev": _Cell(pl.Utf8, page, ("player", "team", "abbrev")),
        "catches": _Cell(pl.Utf8, page, ("player", "shootsCatches")),
        "games_played": _Cell(pl.Int64, page, ("player", "gamesPlayed")),
        "wins": _Cell(pl.Int64, page, ("player", "wins")),
        "losses": _Cell(pl.Int64, page, ("player", "losses")),
        "ot_losses": _Cell(pl.Int64, page, ("player", "overtimeLosses")),
    }
    for name, key in (
        ("goals_against_avg", "goalsAgainstAvg"),
        ("goal_differential_per_60", "goalDifferentialPer60"),
        ("goal_support_avg", "goalSupportAvg"),
        ("point_pct", "pointPctg"),
    ):
        _measured(out, name, pl.Float64, page, ("stats", key), "value", "percentile")
    page, block = "goalie-save-percentage-detail", "savePctgDetails"
    _measured(out, "games_above_900", pl.Int64, page, (block, "gamesAbove900"), "value", "percentile")
    _measured(out, "games_above_900_pct", pl.Float64, page, (block, "pctgGamesAbove900"), "value", "percentile")
    page, block = "goalie-5v5-detail", "savePctg5v5Details"
    _measured(out, "save_pct_5v5", pl.Float64, page, (block, "savePctg"), "value", "percentile")
    _measured(out, "save_pct_5v5_close", pl.Float64, page, (block, "savePctgClose"), "value", "percentile")
    _measured(out, "shots_against_5v5", pl.Int64, page, (block, "shots"), "value", "percentile")
    _measured(out, "shots_against_5v5_per_60", pl.Float64, page, (block, "shotsPer60"), "value", "percentile")
    out.update(_location_columns("goalie-shot-location-detail", _SAVING, "percentile", {}))
    return out


def _team_columns() -> dict[str, _Cell]:
    page = "team-detail"
    out = {
        "team_abbrev": _Cell(pl.Utf8, page, ("team", "abbrev")),
        "team_name": _Cell(pl.Utf8, page, ("team", "commonName", "default")),
        "conference": _Cell(pl.Utf8, page, ("team", "conference")),
        "division": _Cell(pl.Utf8, page, ("team", "division")),
        "games_played": _Cell(pl.Int64, page, ("team", "gamesPlayed")),
        "wins": _Cell(pl.Int64, page, ("team", "wins")),
        "losses": _Cell(pl.Int64, page, ("team", "losses")),
        "ot_losses": _Cell(pl.Int64, page, ("team", "otLosses")),
        "points": _Cell(pl.Int64, page, ("team", "points")),
    }
    out.update(_movement_columns("team", "rank", "team-zone-time-details", team=True))
    for name, key in (
        ("shot_attempt_differential", "shotAttemptDifferential"),
        ("sog_differential", "sogDifferential"),
    ):
        out[name] = _Cell(pl.Float64, "team-zone-time-details", ("shotDifferential", key))
        out[f"{name}_rank"] = _Cell(pl.Int64, "team-zone-time-details", ("shotDifferential", f"{key}Rank"))
    out.update(_location_columns("team-shot-location-detail", _SHOOTING, "rank", {"position": "all"}))
    return out


_COLUMNS: dict[str, dict[str, _Cell]] = {
    "skater": _skater_columns(),
    "goalie": _goalie_columns(),
    "team": _team_columns(),
}


def _schema(kind: str) -> dict[str, Any]:
    head: dict[str, Any] = {"season": pl.Int64, "game_type": pl.Int64}
    head.update({"team_id": pl.Int64} if kind == "team" else {"player_id": pl.Int64, "player_name": pl.Utf8})
    return {**head, **{name: cell.dtype for name, cell in _COLUMNS[kind].items()}}


# ---------------------------------------------------------------------------
# Reading one page
# ---------------------------------------------------------------------------


def _read(cell: _Cell, page: Mapping[str, Any] | None) -> Any:
    """The value ``cell`` names in ``page``, or ``None`` where EDGE has none."""
    node: Any = page
    for depth, key in enumerate(cell.path):
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
        if depth == 0 and isinstance(node, list):
            node = next((r for r in node if all(r.get(k) == v for k, v in cell.row.items())), None)
    if node is None:
        return None
    if cell.dtype == pl.Utf8:
        return str(node)
    if cell.dtype == pl.Int64:
        if node != int(node):
            raise ValueError(f"EDGE {cell.page} {'.'.join(cell.path)} is {node!r}, expected a whole number")
        return int(node)
    return float(node)


def _check(season: int | str, kind: str, game_type: int) -> tuple[int, str]:
    """``(end year, 8-digit season)`` after checking the three arguments every function takes."""
    if kind not in EDGE_SEASON_PAGES:
        raise ValueError(f"kind must be one of {sorted(EDGE_SEASON_PAGES)}, got {kind!r}")
    if game_type not in (2, 3):
        raise ValueError(f"game_type must be 2 (regular season) or 3 (playoffs), got {game_type!r}")
    text = format_nhl_season(season)
    if text is None:
        raise ValueError("season is required")
    year = int(text[4:])
    if year < _FIRST_SEASON:
        raise ValueError(f"NHL EDGE starts in 2021-22 (season={_FIRST_SEASON}), got season={season!r}")
    return year, text


def _is_stand_in(detail: Mapping[str, Any] | None, season: str, game_type: int) -> bool:
    """True when the detail page is not for the season and game type asked for.

    A detail page lists every season and game type EDGE has for its player or
    team. For Utah's 2024-25 playoffs, which it missed, EDGE answers with the
    regular season's page instead of a 404, and that list is what tells them apart.
    """
    listed = (detail or {}).get("seasonsWithEdgeStats")
    if not listed:
        return False
    return not any(str(s.get("id")) == season and game_type in (s.get("gameTypes") or []) for s in listed)


def _row(
    kind: str, entity_id: int, pages: Mapping[str, Mapping[str, Any] | None], season: str, game_type: int
) -> dict[str, Any] | None:
    """One output row, or ``None`` when EDGE has nothing on ``entity_id`` for that season and game type."""
    wanted = EDGE_SEASON_PAGES[kind]
    missing = [p for p in wanted if p not in pages]
    if missing:
        raise ValueError(
            f"{kind} {entity_id}: no entry for {missing}. Fetch every page in EDGE_SEASON_PAGES[{kind!r}], "
            "and pass None for one EDGE answered 404."
        )
    if all(pages[p] is None for p in wanted):
        return None
    detail = pages[wanted[0]]
    who = (detail or {}).get("team" if kind == "team" else "player") or {}
    if who.get("id") is not None and int(who["id"]) != entity_id:
        raise ValueError(f"{kind} {entity_id}: the {wanted[0]} page is for id {who['id']}")
    if _is_stand_in(detail, season, game_type):
        return None
    out: dict[str, Any] = {"team_id" if kind == "team" else "player_id": entity_id}
    if kind != "team":
        names = [(who.get(k) or {}).get("default") for k in ("firstName", "lastName")]
        out["player_name"] = " ".join(n for n in names if n) or None
    out.update({name: _read(cell, pages[cell.page]) for name, cell in _COLUMNS[kind].items()})
    return out


# ---------------------------------------------------------------------------
# Public functions
# ---------------------------------------------------------------------------


@overload
def nhl_edge_season_rows(
    pages: Mapping[int, Mapping[str, Mapping[str, Any] | None]],
    season: int | str,
    kind: EdgeKind = ...,
    *,
    game_type: int = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_edge_season_rows(
    pages: Mapping[int, Mapping[str, Mapping[str, Any] | None]],
    season: int | str,
    kind: EdgeKind = ...,
    *,
    game_type: int = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_edge_season_rows(
    pages: Mapping[int, Mapping[str, Mapping[str, Any] | None]],
    season: int | str,
    kind: EdgeKind = "skater",
    *,
    game_type: int = 2,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Turn NHL EDGE pages already fetched into one wide row per skater, goalie or team.

    No network access. Every id must carry every page in
    ``EDGE_SEASON_PAGES[kind]``; pass ``None`` for a page EDGE answered 404. An
    id whose pages are all ``None`` (EDGE has nothing on the player) gives no row,
    nor does one whose detail page does not list the season and game type asked for:
    EDGE answers some playoffs a team missed with its regular season.

    Args:
        pages: ``{id: {page: raw JSON or None}}``, with the player ids (or team
            ids for ``kind="team"``) as keys and the names in
            ``EDGE_SEASON_PAGES[kind]`` as pages. Only the detail page says whose
            it is, so keep the others filed under the id they were fetched for.
        season: Season end year (``2024`` for 2023-24) or ``"20232024"``: the
            one the pages were fetched for. It labels the rows.
        kind: ``"skater"`` (default), ``"goalie"`` or ``"team"``.
        game_type: ``2`` for the regular season (default), ``3`` for the playoffs.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per id, in the order given; the columns of
        :func:`nhl_edge_season`. No ids gives a zero-row frame with that schema.

    Raises:
        ValueError: An id lacks a page, its detail page is another id's, or
            ``season`` / ``kind`` / ``game_type`` is not one EDGE has.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_edge_season_rows
            from sportsdataverse.nhl.nhl_edge_season import EDGE_SEASON_PAGES

            pages = {8478402: {page: my_cache.get(8478402, page) for page in EDGE_SEASON_PAGES["skater"]}}
            print(nhl_edge_season_rows(pages, 2024))

    See Also:
        * `nhl-api-py`_ -- Python NHL API client (companion data source).

    .. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
    """
    year, text = _check(season, kind, game_type)
    rows = [row for i, p in pages.items() if (row := _row(kind, int(i), p, text, game_type)) is not None]
    out = pl.DataFrame([{"season": year, "game_type": game_type, **row} for row in rows], schema=_schema(kind))
    return out.to_pandas() if return_as_pandas else out


def nhl_edge_season_ids(season: int | str, kind: EdgeKind = "skater", *, game_type: int = 2) -> list[int]:
    """List the skaters, goalies or teams of a season, by NHL id.

    EDGE has no index of its players, so the ids come from the league's own
    pages: the teams from one club's regular-season schedule (every club plays
    every other), and the players from each club's season statistics. That is 1
    request for teams and 33 for players.

    Args:
        season: Season end year (``2024`` for 2023-24) or ``"20232024"``.
        kind: ``"skater"`` (default), ``"goalie"`` or ``"team"``.
        game_type: ``2`` for the regular season (default), ``3`` for the
            playoffs. With ``kind="team"`` it changes nothing: all the season's
            teams are listed, and EDGE has no playoff page for those that missed.

    Returns:
        Sorted ids, each once, a player traded during the season included.

    Raises:
        ValueError: ``season`` / ``kind`` / ``game_type`` is not one EDGE has.
        AssetFetchError: A request failed after retries.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_edge_season_ids

            print(len(nhl_edge_season_ids(2024, "goalie")))

    See Also:
        * `nhl-api-py`_ -- Python NHL API client (companion data source).

    .. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
    """
    _, text = _check(season, kind, game_type)
    schedule: Any = nhl_club_schedule_season(team="TOR", season=text, return_parsed=False)
    teams = {
        int(game[side]["id"]): game[side]["abbrev"]
        for game in schedule["games"]
        if game["gameType"] == 2  # the preseason has European clubs
        for side in ("homeTeam", "awayTeam")
    }
    if kind == "team":
        return sorted(teams)
    ids: set[int] = set()
    for abbrev in teams.values():
        club: Any = nhl_club_stats(team=abbrev, season=text, game_type=game_type, return_parsed=False)
        ids.update(int(p["playerId"]) for p in club["skaters" if kind == "skater" else "goalies"])
    return sorted(ids)


@overload
def nhl_edge_season(
    season: int | str,
    kind: EdgeKind = ...,
    *,
    player_ids: Iterable[int] | None = ...,
    game_type: int = ...,
    sleep_seconds: float = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nhl_edge_season(
    season: int | str,
    kind: EdgeKind = ...,
    *,
    player_ids: Iterable[int] | None = ...,
    game_type: int = ...,
    sleep_seconds: float = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
def nhl_edge_season(
    season: int | str,
    kind: EdgeKind = "skater",
    *,
    player_ids: Iterable[int] | None = None,
    game_type: int = 2,
    sleep_seconds: float = 0.1,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch an NHL EDGE season as one wide row per skater, goalie or team.

    Skating speed and distance, shot speed, zone time and shot location from
    puck and player tracking, 2021-22 onward. One request per page, one at a
    time: 6 for a skater or a team, 4 for a goalie. A full regular season is
    about 5,500 requests for skaters, 400 for goalies and 192 for teams, so pass
    ``player_ids`` when a few players will do. A failed request raises rather
    than leaving a hole; only a 404 becomes a null.

    The skater frame is the ``detail_frames`` input of
    :func:`~sportsdataverse.nhl.nhl_edge_value.nhl_edge_skating_value`.

    The columns, with ``*`` for a ``_percentile`` twin (``_rank`` on the team frame):

    - every frame: ``season``, ``game_type``, then ``player_id`` and
      ``player_name``, or ``team_id``
    - skaters and teams: ``top_speed*``, ``speed_bursts_18*`` / ``_20*`` /
      ``_22*`` (18 to 20, 20 to 22, over 22 mph), ``distance_km*``,
      ``distance_km_per_60*``, both also by strength (``_es``, ``_pp``,
      ``_pk``), ``distance_km_max_game*``, ``distance_km_max_period*``,
      ``top_shot_speed*``, ``avg_shot_speed*``, ``shots_70_to_80_mph*`` up to
      ``shots_over_100_mph*``, ``oz_time_pct*`` / ``nz_`` / ``dz_`` (also by
      strength), and ``sog*`` / ``goals*`` / ``shooting_pct*``, overall and
      from ``_high`` danger, ``_mid`` range and ``_long`` range
    - skaters: ``current_team_abbrev`` (today's club, not the season's),
      position, games, assists, points and ``oz_start_pct*`` / ``nz_`` / ``dz_``
    - teams: name, conference, record, and per game
      ``shot_attempt_differential*`` and ``sog_differential*``
    - goalies: ``current_team_abbrev``, record, ``goals_against_avg*``,
      ``goal_differential_per_60*``, ``goal_support_avg*``, ``point_pct*``,
      ``games_above_900*`` (starts with a save percentage above .900),
      ``save_pct_5v5*``, ``save_pct_5v5_close*``, ``shots_against_5v5*``, and
      ``shots_against*`` / ``saves*`` / ``goals_against*`` / ``save_pct*`` by
      location

    Args:
        season: Season end year (``2024`` for 2023-24) or ``"20232024"``.
        kind: ``"skater"`` (default), ``"goalie"`` or ``"team"``.
        player_ids: NHL player ids to fetch (team ids for ``kind="team"``).
            ``None`` (default) fetches everyone :func:`nhl_edge_season_ids` lists.
        game_type: ``2`` for the regular season (default), ``3`` for the playoffs.
        sleep_seconds: Pause after each request, in seconds.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per skater, goalie or team that EDGE has a page for. Speeds are
        km/h, distances km, shares 0 to 1. A skater's percentile is among
        forwards or among defensemen. The table holds the columns of all three
        kinds; a frame has its own kind's.

    Raises:
        ValueError: ``season`` / ``kind`` / ``game_type`` is not one EDGE has.
        AssetFetchError: A request failed after retries (e.g. 429 or 5xx).

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_edge_season

            print(nhl_edge_season(2024, player_ids=[8478402]).glimpse())

        Every team::

            teams = nhl_edge_season(2024, "team")
            print(teams.sort("speed_bursts_22", descending=True).head())

    See Also:
        * `nhl-api-py`_ -- Python NHL API client (companion data source).

    .. _nhl-api-py: https://github.com/coreyjs/nhl-api-py
    """
    _, text = _check(season, kind, game_type)
    # A traded player can appear on both club lists. Read each page only once.
    ids = (
        nhl_edge_season_ids(season, kind, game_type=game_type)
        if player_ids is None
        else list(dict.fromkeys(int(i) for i in player_ids))
    )
    pages = {i: {p: _page(p, i, text, game_type, sleep_seconds) for p in EDGE_SEASON_PAGES[kind]} for i in ids}
    out = nhl_edge_season_rows(pages, season, kind, game_type=game_type)
    return out.to_pandas() if return_as_pandas else out


def _page(page: str, entity_id: int, season: str, game_type: int, sleep_seconds: float) -> Any:
    """One EDGE page, or ``None`` when EDGE answers 404."""
    try:
        return _get(_EDGE_URL.format(page=page, id=entity_id, season=season, game_type=game_type))
    except NoDataError:
        return None
    finally:
        time.sleep(sleep_seconds)
