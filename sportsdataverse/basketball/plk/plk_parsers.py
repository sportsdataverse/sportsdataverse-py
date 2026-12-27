"""Parsers for the generated ``plk`` wrappers (plk.pl, the Polish Basketball League).

Each public ``parse_plk_*`` takes the dict a wrapper returns with ``return_parsed=False`` (``{"rows": ..., "_request":
{...}}`` from :mod:`plk_runtime`) and follows the package parser contract: a polars frame by default, pandas with
``return_as_pandas=True``, snake_case columns, and a zero-row frame with the documented columns and dtypes, never an
exception, for an empty or unrecognized input.

**Season** is the sdv END year (2026 = 2025-26). Ids are the site's own ``Int64`` ids: ``team_id`` and ``player_id``
are stable across seasons, ``game_id`` is global.

**Play-by-play comes in four formats**, one per era of the site's scoring software. The parser returns one shape:

* 2005-06 to 2009-10: newest play first, no clock and no quarter (``period`` and ``clock`` are null). The frame is
  turned to playing order.
* 2010-11 and 2011-12: quarter and clock, newest first within one second (turned as well). In both of these eras one
  team's rows often carry team id 0; the team is read from the player's roster, else it is the team the other rows do
  not name, else the one whose running score moved by the basket's worth. Players can appear in these plays under
  another id than in the box score, without a name, or without an id: in most games at least one player's points
  fall short of the box score. The site's own
  lists of 2005-06 and 2006-07 miss baskets: in most games they add up to a few points less than the final score.
* 2012-13 to 2016-17: whole sentences naming up to three players (a miss, a block and a rebound). Each becomes its own
  row (``event_part``); players are matched to the game's roster by initial and last name. Overtimes sit in the fourth
  quarter's list, so the period comes from the site's own "start of quarter" rows.
* 2017-18 on: one row per event with ids and hundredths of a second. A shot without a player has only its kind as
  text; it went in when the running score moved by its worth. The first games of October 2017 are still sentences.

**Canceled plays** (``anulowanie ...``, before 2012-13) are kept and flagged: the cancellation and the play it cancels
both have ``is_canceled`` true and null ``points``, so ``points`` always adds up to the plays that stood. A basket
canceled under another player's name is the team's latest one of that kind, which can be a teammate's.

**Shot positions** start in 2012-13. In the 2012-13 to 2016-17 bodies every shot list sits one period late and the last
one is missing; the parser moves them back, so those games have no shots for the fourth quarter, or for any overtime
when there is one.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from typing import Any, TypeAlias
from collections.abc import Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.errors import _data_only

__all__ = [
    "parse_plk_box_players",
    "parse_plk_box_teams",
    "parse_plk_game",
    "parse_plk_games",
    "parse_plk_pbp",
    "parse_plk_players",
    "parse_plk_shots",
    "parse_plk_standings",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
Row = dict[str, Any]
INT, F, S, B, D = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date
UTC, LOCAL = pl.Datetime("us", "UTC"), pl.Datetime("us")


# ------------------------------------------------------------------------------------ coercion
def _i(v: Any) -> int | None:
    """An integer, from an int, a whole float or a digit string; never from a bool."""
    if isinstance(v, bool):
        return None
    if isinstance(v, float):
        return int(v) if v.is_integer() else None
    if isinstance(v, str):
        return int(v) if re.fullmatch(r"-?[0-9]+", v.strip()) else None
    return v if isinstance(v, int) else None


def _f(v: Any) -> float | None:
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _s(v: Any) -> str | None:
    if isinstance(v, (list, tuple)):
        v = "; ".join(str(x) for x in v if x is not None)
    text = " ".join(str(v).split()) if isinstance(v, (str, int, float)) and not isinstance(v, bool) else ""
    return text or None


def _utc(v: Any) -> datetime | None:
    try:
        out = datetime.fromisoformat(v.replace("Z", "+00:00")) if isinstance(v, str) else None
    except ValueError:
        return None
    return out.astimezone(timezone.utc) if out is not None and out.tzinfo else None


def _local(v: Any) -> datetime | None:
    try:
        out = datetime.fromisoformat(v) if isinstance(v, str) else None
    except ValueError:
        return None
    return out if out is None or out.tzinfo is None else None


def _day(v: Any) -> date | None:
    try:
        return date.fromisoformat(v[:10]) if isinstance(v, str) else None
    except ValueError:
        return None


_COERCE: dict[Any, Callable[[Any], Any]] = {
    INT: _i,
    F: _f,
    S: _s,
    B: lambda v: v if isinstance(v, bool) else None,
    D: _day,
    UTC: _utc,
    LOCAL: _local,
}


def _obj(v: Any) -> Row:
    return v if isinstance(v, dict) else {}


def _list(v: Any) -> list[Row]:
    return [x for x in v if isinstance(x, dict)] if isinstance(v, list) else []


def _id(v: Any) -> int | None:
    """A site id; the site writes 0 for "none"."""
    return _i(v) or None


def _name(p: Row) -> str | None:
    return _s(f"{p.get('firstName') or ''} {p.get('lastName') or ''}")


def _season(site_id: Any) -> int | None:
    """END year of a site season id (see ``plk_runtime.site_season``)."""
    n = _i(site_id)
    return None if not n else n + 2003 if n <= 10 else n + 1998


# ------------------------------------------------------------------------------------ schemas
_GAME: dict[str, Any] = {
    "game_id": INT,
    "season": INT,
    "competition_id": INT,
    "competition": S,
    "stage_id": INT,
    "stage": S,
    "round": S,
    "game_number": S,
    "game_date": D,
    "tipoff_local": LOCAL,
    "tipoff_utc": UTC,
    "is_finished": B,
    "home_team_id": INT,
    "home_team": S,
    "away_team_id": INT,
    "away_team": S,
    "home_score": INT,
    "away_score": INT,
    "period_scores": S,
    "slug": S,
}
_KEYS: dict[str, Any] = {"game_id": INT, "season": INT}
_SIDE: dict[str, Any] = {"team_id": INT, "team": S, "is_home": B}
_BOX: dict[str, Any] = {
    "seconds_played": INT,
    "points": INT,
    "two_points_made": INT,
    "two_points_attempted": INT,
    "three_points_made": INT,
    "three_points_attempted": INT,
    "field_goals_made": INT,
    "field_goals_attempted": INT,
    "free_throws_made": INT,
    "free_throws_attempted": INT,
    "offensive_rebounds": INT,
    "defensive_rebounds": INT,
    "rebounds": INT,
    "assists": INT,
    "turnovers": INT,
    "steals": INT,
    "blocks": INT,
    "blocks_received": INT,
    "personal_fouls": INT,
    "fouls_drawn": INT,
    "technical_fouls": INT,
    "unsportsmanlike_fouls": INT,
    "disqualifying_fouls": INT,
    "plus_minus": INT,
    "evaluation": INT,
}
#: Box column -> the site's key (its own misspelling of ``blocksReceived`` included).
_BOX_WIRE = {
    "seconds_played": "playTimeSeconds",
    "points": "points",
    "two_points_made": "madeTwoPts",
    "two_points_attempted": "attemptTwoPts",
    "three_points_made": "madeThreePts",
    "three_points_attempted": "attemptThreePts",
    "field_goals_made": "madeTwoThreePts",
    "field_goals_attempted": "attemptTwoThreePts",
    "free_throws_made": "madeFreeThrowPts",
    "free_throws_attempted": "attemptFreeThrowPts",
    "offensive_rebounds": "reboundsOffensive",
    "defensive_rebounds": "reboundsDefensive",
    "rebounds": "reboundsTotal",
    "assists": "assists",
    "turnovers": "turnovers",
    "steals": "steals",
    "blocks": "blocks",
    "blocks_received": "blocksReveived",
    "personal_fouls": "foulsPersonal",
    "fouls_drawn": "foulsOn",
    "technical_fouls": "foulsTechnical",
    "unsportsmanlike_fouls": "foulsUnsportsmanlike",
    "disqualifying_fouls": "foulsDisqualifying",
    "plus_minus": "plusMinus",
    "evaluation": "eval",
}
_TEAM_EXTRA: dict[str, tuple[str, Any]] = {
    "team_offensive_rebounds": ("team.reboundsOffensive", INT),
    "team_defensive_rebounds": ("team.reboundsDefensive", INT),
    "team_turnovers": ("team.turnovers", INT),
    "points_from_turnovers": ("pointsFromTurnover", INT),
    "points_in_the_paint": ("pointsInThePaint", INT),
    "points_in_the_paint_made": ("pointsInThePaintMade", INT),
    "points_in_the_paint_attempted": ("pointsInThePaintAttempted", INT),
    "second_chance_points": ("pointsSecondChance", INT),
    "fast_break_points": ("pointsFastBreak", INT),
    "bench_points": ("pointsBench", INT),
    "biggest_lead": ("biggestLead", INT),
    "biggest_scoring_run": ("biggestScoringRun", INT),
    "lead_changes": ("leadChanges", INT),
    "times_level": ("timesScoresLevel", INT),
    "seconds_leading": ("timeLeading", INT),
}
_CLOCK: dict[str, Any] = {"period": INT, "clock": S, "seconds_remaining": F}
_PERSON: dict[str, Any] = {"player_id": INT, "player_name": S}
#: ``{short: {column: dtype}}``: the documented schema of each frame.
SCHEMAS: dict[str, dict[str, Any]] = {
    "games": _GAME,
    "game": {
        **_GAME,
        "attendance": INT,
        "venue_id": INT,
        "venue": S,
        "venue_city": S,
        "home_coaches": S,
        "away_coaches": S,
        "referees": S,
    },
    "standings": {
        "season": INT,
        "position": INT,
        "team_id": INT,
        "team": S,
        "games": INT,
        "points": INT,
        "wins": INT,
        "losses": INT,
        "home_wins": INT,
        "home_losses": INT,
        "away_wins": INT,
        "away_losses": INT,
        "points_for": INT,
        "points_against": INT,
        "points_for_average": F,
        "points_against_average": F,
        "points_for_max": INT,
        "points_against_max": INT,
        "points_ratio": F,
    },
    "players": {
        "season": INT,
        "player_id": INT,
        "first_name": S,
        "last_name": S,
        "player_name": S,
        "birth_date": D,
        "height_cm": INT,
        "nationality": S,
        "positions": S,
        "team_id": INT,
        "team": S,
        "has_left_league": B,
        "slug": S,
        "photo_url": S,
    },
    "box_players": {**_KEYS, **_SIDE, **_PERSON, "jersey_number": S, "is_starter": B, **_BOX},
    "box_teams": {**_KEYS, **_SIDE, **_BOX, **{c: d for c, (_k, d) in _TEAM_EXTRA.items()}},
    "pbp": {
        **_KEYS,
        "event_index": INT,
        "event_number": INT,
        "event_part": INT,
        "action_number": INT,
        **_CLOCK,
        **_SIDE,
        **_PERSON,
        "event_type": S,
        "event_text": S,
        "shot_value": INT,
        "shot_made": B,
        "points": INT,
        "home_score": INT,
        "away_score": INT,
        "is_canceled": B,
    },
    "shots": {
        **_KEYS,
        "shot_index": INT,
        "action_number": INT,
        **_CLOCK,
        **_SIDE,
        **_PERSON,
        "event_text": S,
        "shot_value": INT,
        "shot_made": B,
        "x": F,
        "y": F,
        "side": S,
        "coordinate_system": S,
    },
}


def _frame(short: str, rows: list[Row], return_as_pandas: bool) -> Frame:
    schema = SCHEMAS[short]
    data = {col: [_COERCE[dtype](r.get(col)) for r in rows] for col, dtype in schema.items()}
    df = pl.DataFrame(data, schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _body(raw: Any) -> tuple[Any, Row]:
    if isinstance(raw, dict) and "rows" in raw:
        return raw["rows"], _obj(raw.get("_request"))
    return raw, {}


# ------------------------------------------------------------------------------------ season pages
def _game_row(g: Row) -> Row:
    home, away = _obj(g.get("homeTeam")), _obj(g.get("guestTeam"))
    league, stage = _obj(g.get("league")), _obj(g.get("round"))
    return {
        "game_id": g.get("id"),
        "season": _season(g.get("seasonId")),
        "competition_id": league.get("id"),
        "competition": league.get("name"),
        "stage_id": stage.get("id"),
        "stage": stage.get("name"),
        "round": _obj(g.get("queue")).get("name"),
        "game_number": g.get("gameNo"),
        "game_date": g.get("dateLocal"),
        "tipoff_local": g.get("dateLocal"),
        "tipoff_utc": g.get("date"),
        "is_finished": g.get("isFinished"),
        "home_team_id": home.get("id"),
        "home_team": home.get("name"),
        "away_team_id": away.get("id"),
        "away_team": away.get("name"),
        "home_score": g.get("resultHome"),
        "away_score": g.get("resultGuest"),
        "period_scores": g.get("quarters"),
        "slug": g.get("slug"),
    }


@_data_only
def parse_plk_games(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a season's schedule page: every league, cup and supercup game.

    Args:
        raw: the wrapper's raw record (``return_parsed=False``): ``{"rows": [game, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game. ``competition_id`` 2 is the league (PLK), 22 the Polish Cup and 29 the Supercup;
        ``stage`` is the phase in Polish (``Runda Zasadnicza`` = regular season, ``Finał`` = final). A typed zero-row
        frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_games
            plk_games(season=2026).filter(pl.col("competition_id") == 2)  # with ``import polars as pl``
    """
    return _frame("games", [_game_row(g) for g in _list(_body(raw)[0])], return_as_pandas)


@_data_only
def parse_plk_standings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a season's league table.

    Args:
        raw: the wrapper's raw record (its ``_request`` carries the season).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team with its position, record, home and away splits and points. A typed zero-row frame for
        empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_standings
            plk_standings(season=2026).select("position", "team", "wins", "losses")
    """
    body, ctx = _body(raw)
    rows = [
        {
            "season": ctx.get("season"),
            "position": r.get("position"),
            "team_id": r.get("teamId"),
            "team": r.get("teamName"),
            "games": r.get("games"),
            "points": r.get("points"),
            "wins": r.get("wins"),
            "losses": r.get("losses"),
            "home_wins": r.get("winsHome"),
            "home_losses": r.get("lossesHome"),
            "away_wins": r.get("winsAway"),
            "away_losses": r.get("lossesAway"),
            "points_for": r.get("pointsGained"),
            "points_against": r.get("pointsLost"),
            "points_for_average": r.get("pointsGainedAverage"),
            "points_against_average": r.get("pointsLostAverage"),
            "points_for_max": r.get("pointsGainedMax"),
            "points_against_max": r.get("pointsLostMax"),
            "points_ratio": r.get("pointsGainedLostRatio"),
        }
        for r in _list(body)
    ]
    return _frame("standings", rows, return_as_pandas)


@_data_only
def parse_plk_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a season's player list.

    Args:
        raw: the wrapper's raw record (its ``_request`` carries the season).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player with the public bio (birth date, height, nationality and positions in Polish) and the
        club of that season. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_players
            plk_players(season=2026).select("player_name", "team", "height_cm", "birth_date")
    """
    body, ctx = _body(raw)
    rows = [
        {
            "season": ctx.get("season"),
            "player_id": r.get("id"),
            "first_name": r.get("firstName"),
            "last_name": r.get("lastName"),
            "player_name": _name(r),
            "birth_date": r.get("birthDate"),
            "height_cm": _id(r.get("height")),
            "nationality": r.get("passport"),
            "positions": r.get("positions"),
            "team_id": _obj(r.get("team")).get("id"),
            "team": _obj(r.get("team")).get("name"),
            "has_left_league": r.get("hasLeftLeague"),
            "slug": r.get("slug"),
            "photo_url": r.get("photoUrl"),
        }
        for r in _list(body)
    ]
    return _frame("players", rows, return_as_pandas)


# ------------------------------------------------------------------------------------ one game
class _Game:
    """The lookups the game parsers share: the two teams and the players of each."""

    def __init__(self, raw: Any) -> None:
        self.body = _obj(_body(raw)[0])
        self.teams = [_obj(self.body.get("homeTeam")), _obj(self.body.get("guestTeam"))]
        self.ids = [_id(t.get("id")) for t in self.teams]
        self.keys = {"game_id": self.body.get("id"), "season": _season(self.body.get("seasonId"))}
        self.names: dict[int, str | None] = {}
        self.team_of: dict[int, int] = {}
        #: (side, "m. surname") -> player id, None when two of a side's players share it
        self.by_name: dict[tuple[int | None, str], int | None] = {}
        #: (side, shirt number, "surname") -> player id
        self.by_shirt: dict[tuple[int | None, str, str], int] = {}
        for side, team in enumerate(self.teams):
            for p in _list(team.get("players")):
                pid = _id(p.get("id"))
                if pid is None:
                    continue
                self.names[pid] = _name(p)
                self.team_of.setdefault(pid, side)
                self.by_shirt[(side, str(p.get("shirtNumber")), _short_name(str(p.get("lastName") or "")))] = pid
                key = (side, _short_name(f"{str(p.get('firstName') or '')[:1]}. {p.get('lastName') or ''}"))
                self.by_name[key] = None if key in self.by_name and self.by_name[key] != pid else pid
            for p in _list(_obj(team.get("gameStatistics")).get("playersStatistics")):
                if _id(p.get("playerId")):
                    self.team_of.setdefault(int(p["playerId"]), side)

    def side(self, i: int | None) -> Row:
        if i is None:
            return {"team_id": None, "team": None, "is_home": None}
        return {"team_id": self.ids[i], "team": self.teams[i].get("name"), "is_home": i == 0}

    def person(self, pid: int | None, name: str | None = None) -> Row:
        return {"player_id": pid, "player_name": (self.names.get(pid) if pid else None) or name}


def _short_name(text: str) -> str:
    return re.sub(r"\s+", "", text).casefold()


def _last_name(text: str) -> str:
    """The surname of "J. Williams", as :func:`_short_name` spells it."""
    return _short_name(re.sub(r"^(\S{1,4}\.\s*)+", "", text))


@_data_only
def parse_plk_game(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse one game's header.

    Args:
        raw: the wrapper's raw record: ``{"rows": <game object>, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row: the schedule columns plus attendance (null when the site has 0), arena, coaches and referees
        (names joined with ``;``). A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_game
            plk_game(game_id=200474)
    """
    g = _Game(raw)
    if not g.body:
        return _frame("game", [], return_as_pandas)
    venue = _obj(g.body.get("venue"))
    row = {
        **_game_row(g.body),
        "attendance": _id(g.body.get("attendance")),
        "venue_id": _id(venue.get("id")),
        "venue": venue.get("name"),
        "venue_city": venue.get("city"),
        "home_coaches": [_name(c) for c in _list(g.teams[0].get("coaches"))],
        "away_coaches": [_name(c) for c in _list(g.teams[1].get("coaches"))],
        "referees": g.body.get("referees"),
    }
    return _frame("game", [row], return_as_pandas)


def _box(stats: Row) -> Row:
    return {col: stats.get(key) for col, key in _BOX_WIRE.items()}


def _plus_minus(rows: list[Row]) -> list[Row]:
    """The rows, with a null plus-minus where the whole game has none (the site writes 0)."""
    if not any(r["plus_minus"] for r in rows):
        for r in rows:
            r["plus_minus"] = None
    return rows


@_data_only
def parse_plk_box_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse one game's player box score.

    Args:
        raw: the wrapper's raw record: ``{"rows": <game object>, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player of the box score. Not scored, and 0 on the site: ``fouls_drawn`` and ``blocks_received``
        before 2007-08, technical, unsportsmanlike and disqualifying fouls before 2017-18. ``plus_minus`` is null in a
        game without any (before 2010-11), ``is_starter`` in a team without starters. A typed zero-row frame for empty
        or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_box_players
            plk_box_players(game_id=200474).sort("points", descending=True)
    """
    g = _Game(raw)
    rows: list[Row] = []
    for side, team in enumerate(g.teams):
        players = _list(_obj(team.get("gameStatistics")).get("playersStatistics"))
        starters = any(s.get("isStart5") for s in players)
        jersey = {_id(p.get("id")): p.get("shirtNumber") for p in _list(team.get("players"))}
        for s in players:
            pid = _id(s.get("playerId"))
            rows.append(
                {
                    **g.keys,
                    **g.side(side),
                    **g.person(pid),
                    "jersey_number": jersey.get(pid),
                    "is_starter": bool(s.get("isStart5")) if starters else None,
                    **_box(s),
                }
            )
    return _frame("box_players", _plus_minus(rows), return_as_pandas)


@_data_only
def parse_plk_box_teams(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse one game's team box score.

    Args:
        raw: the wrapper's raw record: ``{"rows": <game object>, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        Two rows, home first: the team totals (bench rebounds and turnovers included), the bench's own rebounds and
        turnovers (``team_*``) and, from the end of 2019-20, points by source, leads and runs. A typed zero-row frame for empty
        or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_box_teams
            plk_box_teams(game_id=200474).select("team", "points", "points_in_the_paint")
    """
    g = _Game(raw)
    rows: list[Row] = []
    for side, team in enumerate(g.teams):
        stats = _obj(team.get("gameStatistics"))
        total = _obj(stats.get("sumStatistics"))
        if not total:
            continue
        source = {
            **_obj(team.get("teamStatistics")),
            **{f"team.{k}": v for k, v in _obj(stats.get("teamStatistics")).items()},
        }
        extra = {col: source.get(key) for col, (key, _d) in _TEAM_EXTRA.items()}
        rows.append({**g.keys, **g.side(side), **_box(total), **extra})
    return _frame("box_teams", _plus_minus(rows), return_as_pandas)


# ------------------------------------------------------------------------------------ play-by-play
#: (pattern on the lower-cased Polish text, event_type), first match wins. Shots and free throws come first.
_EVENTS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(p), t)
    for p, t in (
        (r"^(niecelny|celny|zablokowany|wykonywany) (rzut )?woln", "free_throw"),
        (r"^(niecelny|celny|zablokowany|wykonywany|rzut celny)\b", "shot"),
        # 2010-12: the site has the two kinds of team rebound the wrong way round. Its "w obronie" follows the team's
        # own misses, and each count is the box score's other one.
        (r"^zbiórka w ataku|^drużynowa zbiórka w obronie", "offensive_rebound"),
        (r"^zbiórka w obronie|^drużynowa zbiórka w ataku", "defensive_rebound"),
        (r"^zbiórka drużyny", "team_rebound"),
        (r"^asysta", "assist"),
        (r"^przechwyt|^blok otrzymany / przechwyt", "steal"),
        (r"^blok otrzymany", "block_received"),
        (r"^blok\b", "block"),
        (r"^strata", "turnover"),
        (r"^faulowany|^faul wymuszony", "foul_drawn"),
        (r"^faul", "foul"),
        (r"zejście", "substitution_out"),
        (r"wejście", "substitution_in"),
        (r"^(pełna |krótka )?przerwa", "timeout"),
        (r"^pierwsza piątka", "starter"),
        (r"rzut\w* sędziowski", "jump_ball"),
        (r"^(start|początek) meczu", "game_start"),
        (r"^koniec meczu", "game_end"),
        (r"^(start części|początek (kwarty|dogrywki))", "period_start"),
        (r"^koniec (części|kwarty|dogrywki)", "period_end"),
    )
]
#: What a cancellation ("anulowanie ...") takes back -> the text of that play.
_CANCELS: list[tuple[re.Pattern[str], re.Pattern[str]]] = [
    (re.compile(a), re.compile(b))
    for a, b in (
        (r"rzutu celnego za 2", r"^rzut celny za 2"),
        (r"rzutu celnego za 3", r"^rzut celny za 3"),
        (r"wykonywanego rzutu (za )?2", r"^wykonywany rzut za 2"),
        (r"wykonywanego rzutu (za )?3", r"^wykonywany rzut za 3"),
        (r" celnego rzutu wolnego", r"^celny rzut wolny"),
        (r"niecelnego rzutu wolnego|wykonywanego rzutu wolnego", r"^wykonywany rzut wolny"),
        (r"przechwytu", r"^blok otrzymany / przechwyt"),
        (r"bloku otrzymanego", r"^blok otrzymany$"),
        (r"bloku", r"^blok$"),
        (r"asysty", r"^asysta"),
        (r"pierwszej piątki", r"^pierwsza piątka"),
        (r"faul\w* wymuszonego", r"^faul wymuszony"),
        (r"faul", r"^faul$"),
        (r"straty", r"^strata"),
        (r"drużynowej zbiórki w ataku", r"^drużynowa zbiórka w ataku"),
        (r"drużynowej zbiórki w obronie", r"^drużynowa zbiórka w obronie"),
        (r"zbiórki w ataku", r"^zbiórka w ataku"),
        (r"zbiórki w obronie", r"^zbiórka w obronie"),
        (r"zbiórki drużyny", r"^zbiórka drużyny"),
    )
]
#: "K. Adams"; never the end of one name and the next part ("Wall. Zmiana - ...", "Wall. D. Kulig - ...").
_PLAYER = r"(?:[^\s.]{1,4}\.)+(?! ?(?:Zmiana - |[^\s.]{1,3}\. )) ?[^()]{2,40}?"
_NEXT_PART = re.compile(rf"\. +(?=Zespół - |Zmiana - |Faulowany: |Przyznano |\d+ rzut|{_PLAYER} - )")
_PART = re.compile(rf"(Zespół|{_PLAYER}) - (.*)")
_SUB = re.compile(r"Zmiana - (.+?) ZEJŚCIE, (.+?) WEJŚCIE")
_AWARDED = re.compile(r"(Przyznano )?\d+ rzut\w* woln\w*\.?")
_PERIOD_MARK = re.compile(r"^(początek|koniec) (kwarty|dogrywki) (\d+)", re.IGNORECASE)
#: From 2017-18 a shot without a player has only its kind as text, and the running score says whether it went in.
_BARE_SHOT = re.compile(
    r"^(z (wyskoku|odchylenia|odskoku|obrotu)|lay-up|wsad|hakiem|alley-oop|dobitka|floater|pullup|za [23]\b"
    r"|action_[23]pt|rzut wolny \dz\d)"
)
#: Events of a sentence that belong to the opponent of the team the row names.
_OPPONENT = frozenset({"defensive_rebound", "steal", "block", "foul_drawn"})


def _event_type(text: str) -> str:
    low = text.casefold()
    if low.startswith("anulowanie"):
        return "cancellation"
    return next((name for pattern, name in _EVENTS if pattern.search(low)), "other")


def _shot(kind: str, text: str) -> tuple[int | None, bool | None]:
    """``(value, made)`` of a shot or free throw, ``(None, None)`` for anything else."""
    if kind not in ("shot", "free_throw"):
        return None, None
    low = text.casefold()
    value = 1 if kind == "free_throw" else 3 if re.search(r"\bza 3|3pt", low) else 2
    return value, low.startswith(("celny", "rzut celny"))


def _clock(text: Any, era: str) -> tuple[str | None, float | None]:
    """``("MM:SS", seconds remaining)`` from ``MM:SS``, ``HH:MM:SS`` (2010-12) or ``MM:SS:hh`` (from 2017-18)."""
    parts = str(text or "").split(":")
    if not all(p.isdigit() for p in parts) or len(parts) not in (2, 3):
        return None, None
    nums = [int(p) for p in parts]
    if len(nums) == 3 and era == "clock":
        nums = nums[1:]
    minutes, seconds, hundredths = (*nums, 0)[:3]
    if minutes > 10 or seconds > 59:
        return None, None
    return f"{minutes:02d}:{seconds:02d}", minutes * 60 + seconds + hundredths / 100


def _era(plays: list[tuple[int, Row]]) -> str:
    """Which of the site's four formats a game's plays are in."""
    if any(p.get("actionSubType") for _q, p in plays):
        return "events"
    if not any(p.get("time") for _q, p in plays):
        return "no_clock"
    return "sentences" if any(_PERIOD_MARK.match(str(p.get("actionType"))) for _q, p in plays) else "clock"


Part = tuple[int | None, int | None, str | None, str, str]


def _ordered(g: _Game) -> tuple[str, list[tuple[int, Row]]]:
    """``(era, plays)``: the game's plays in playing order, each with the number of its quarter."""
    periods = _list(g.body.get("actionsAndShots"))
    plays = [(_i(a.get("quarterNumber")) or i, p) for i, a in enumerate(periods, 1) for p in _list(a.get("playByPlay"))]
    era = _era(plays)
    if era == "no_clock":
        plays = plays[::-1]
    elif era == "clock":  # newest first within one second
        plays.sort(key=lambda t: (t[0], -(_clock(t[1].get("time"), era)[1] or 0), -(_i(t[1].get("no")) or 0)))
    return era, plays


def _scored(p: Row, text: str, before: tuple[int, int], score: tuple[int, int]) -> list[int]:
    """The teams (0 home, 1 away) whose score moved by what the basket in ``text`` is worth."""
    if not p.get("isPointsChanged"):
        return []
    worth = 1 if "woln" in text else 3 if re.search("za 3|3PT", text) else 2
    return [i for i in (0, 1) if abs(score[i] - before[i]) == worth]


def _one_event(g: _Game, era: str, p: Row, side: int | None, text: str) -> Part:
    """The event of a row that is not a sentence, as ``(side, player id, name, event type, text)``."""
    pid, name = _id(p.get("playerId")), None
    if era == "events" and p.get("actionSubType"):  # "13, M. Tass" + the event, or an event + its detail
        if pid and pid not in g.names:  # another id than the roster's: "33, M. Ihring"
            name = text.split(", ", 1)[-1]
            shirt = (side, text.split(",", 1)[0], _last_name(name))  # "0, J. Williams" is Reigarvius Williams
            pid = g.by_name.get((side, _short_name(name))) or g.by_shirt.get(shirt) or pid
        text = p["actionSubType"] if pid else f"{text} - {p['actionSubType']}"
    return side, pid, name, _event_type(text), text


def _part_row(g: _Game, part: Part, bare: str | None) -> Row:
    """The columns of one event. ``bare`` is the word (made or missed) for a shot whose text does not say it."""
    side, pid, name, kind, text = part
    as_named = f"{bare} {text}" if bare else text
    if bare:
        kind = _event_type(as_named)
    value, made = _shot(kind, as_named)
    return {
        **g.side(side),
        **g.person(pid, name),
        "event_type": kind,
        "event_text": text,
        "shot_value": value,
        "shot_made": made,
        "points": value if made else 0 if value else None,
    }


def _plays(g: _Game) -> tuple[str, list[Row]]:
    """``(era, rows)``: the game's plays in playing order, one row per event."""
    era, plays = _ordered(g)
    named = {_id(p.get("teamId")) for _q, p in plays} & set(g.ids)
    unnamed = next((i for i, t in enumerate(g.ids) if t not in named), None) if len(named) == 1 else None
    guess = era in ("no_clock", "clock")  # a row may name no team

    rows: list[Row] = []
    period, score = 1, (0, 0)
    for quarter, p in plays:
        text = _s(p.get("actionType")) or ""
        mark = _PERIOD_MARK.match(text) if era == "sentences" else None
        if mark:
            period = int(mark[3]) + (4 if mark[2].casefold() == "dogrywki" else 0)
        clock, left = _clock(p.get("time"), era)
        tid, pid = _id(p.get("teamId")), _id(p.get("playerId"))
        side = g.ids.index(tid) if tid in g.ids else None
        if side is None and guess:
            side = g.team_of.get(pid, unnamed) if pid else unnamed
        before = score
        if p.get("isPointsChanged"):
            score = (_i(p.get("pointsHome")) or 0, _i(p.get("pointsGuest")) or 0)
        moved = _scored(p, text, before, score)
        if side is None and guess and len(moved) == 1:  # the running score names the team of a basket
            side = moved[0]
        base = {
            **g.keys,
            "event_number": p.get("no"),
            "action_number": p.get("actionNumber"),
            "period": {"no_clock": None, "sentences": period}.get(era, quarter),
            "clock": clock,
            "seconds_remaining": left,
            "home_score": p.get("pointsHome") if p.get("isPointsChanged") else None,
            "away_score": p.get("pointsGuest") if p.get("isPointsChanged") else None,
            "is_canceled": False,
        }
        bare = None
        if era == "events" and not p.get("actionSubType") and _BARE_SHOT.match(text.casefold()):
            bare = "celny" if side in moved else "niecelny"
        parts = _sentence(g, side, text) if era == "sentences" else [_one_event(g, era, p, side, text)]
        rows += [{**base, "event_part": n, **_part_row(g, part, bare)} for n, part in enumerate(parts, 1)]
    _cancel(rows)
    for n, row in enumerate(rows, 1):
        row["event_index"] = n
    return era, rows


def _sentence(g: _Game, side: int | None, text: str) -> list[Part]:
    """The events of one 2012-13 to 2016-17 sentence as ``(side, player id, name, event type, text)``."""

    def who(name: str, want: int | None) -> tuple[int | None, int | None]:
        for s in () if want is None else (want, 1 - want):
            key = (s, _short_name(name))
            if key in g.by_name:  # an id of None: two teammates share the name
                return s, g.by_name[key]
        return want, None

    out: list[Part] = []
    for part in _NEXT_PART.split(text):
        sub = _SUB.fullmatch(part.rstrip("."))
        if sub:
            for name, word in ((sub[1], "zejście"), (sub[2], "wejście")):
                out.append((*who(name, side), name, _event_type(word), f"zmiana - {word}"))
            continue
        if _AWARDED.fullmatch(part):  # "2 free throws awarded": detail of the foul before it
            if out:
                out[-1] = (*out[-1][:4], f"{out[-1][4]}. {part}")
            continue
        m = _PART.fullmatch(part)
        name, what = (m[1], m[2]) if m else (part[11:], "faulowany") if part.startswith("Faulowany: ") else ("", part)
        kind = _event_type(what)
        want = side if side is None or kind not in _OPPONENT else 1 - side
        if not name or name == "Zespół":
            out.append((want, None, None, kind, what))
        else:
            out.append((*who(name, want), name, kind, what))
    return out


def _cancel(rows: list[Row]) -> None:
    """Flag each cancellation and the latest earlier play it takes back.

    That is a play of the same player. A basket can be canceled under another name than it was entered with; then it
    is the team's latest basket of that kind, so that the points still add up to the site's running score.
    """
    for i, row in enumerate(rows):
        if row["event_type"] != "cancellation":
            continue
        row["is_canceled"] = True
        text = str(row["event_text"]).casefold()
        want = next((play for what, play in _CANCELS if what.search(text)), None)
        if want is None:
            continue
        fits = [
            r
            for r in reversed(rows[:i])
            if not r["is_canceled"] and r["team_id"] == row["team_id"] and want.search(str(r["event_text"]).casefold())
        ]
        same = next((r for r in fits if r["player_id"] == row["player_id"]), None)
        earlier = same or next((r for r in fits if r["shot_made"]), None)
        if earlier:
            earlier["is_canceled"], earlier["points"] = True, None


@_data_only
def parse_plk_pbp(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse one game's play-by-play into one row per event, in playing order.

    Args:
        raw: the wrapper's raw record: ``{"rows": <game object>, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per event: period and clock (null before 2010-11), team, player, an English ``event_type`` with the
        site's Polish ``event_text``, the shot value and result, ``points`` (null on a canceled play) and the score
        after a basket. The module docstring lists the four formats behind it. A zero-row frame before 2005-06, when
        the site has no plays, and for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_pbp
            plk_pbp(game_id=200474).group_by("team").agg(pl.col("points").sum())  # with ``import polars as pl``
    """
    return _frame("pbp", _plays(_Game(raw))[1], return_as_pandas)


@_data_only
def parse_plk_shots(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse one game's field-goal attempts with their court position.

    Args:
        raw: the wrapper's raw record: ``{"rows": <game object>, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per field-goal attempt. ``coordinate_system`` is ``court_percent`` from 2017-18 (``x`` along and
        ``y`` across the whole court, 0-100) and ``half_court_pixels`` from 2012-13 to 2016-17 (one basket at the top,
        near x 750, y 150). Games of 2012-13 to 2016-17 have no shots for the fourth quarter, or for any overtime when
        there is one. A zero-row frame before 2012-13 and for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk import plk_shots
            plk_shots(game_id=200474).select("player_name", "shot_value", "shot_made", "x", "y")
    """
    g = _Game(raw)
    era, plays = _plays(g)
    late = era == "sentences"
    by_action: dict[Any, Row] = {}
    by_clock: dict[Any, list[Row]] = {}
    for p in plays:
        if p["event_type"] in ("shot", "free_throw"):
            by_action.setdefault((p["period"], _i(p["action_number"])), p)
        if p["event_type"] == "shot":
            by_clock.setdefault((p["period"], p["clock"], p["player_id"]), []).append(p)
    rows: list[Row] = []
    for i, a in enumerate(_list(g.body.get("actionsAndShots")), 1):
        period = (_i(a.get("quarterNumber")) or i) - late
        for s in _list(a.get("shots")):
            clock, left = _clock(s.get("time"), era)
            pid, tid = _id(s.get("playerId")), _id(s.get("teamId"))
            if late:
                same = by_clock.get((period, clock, pid))
                play = same.pop(0) if same else {}
            else:
                play = by_action.get((period, _i(s.get("actionNumber"))), {})
            if play.get("event_type") == "free_throw":
                continue
            x, y = _f(s.get("x")), _f(s.get("y"))
            placed = x is not None and y is not None and (x, y) != (0, 0)
            rows.append(
                {
                    **g.keys,
                    "shot_index": len(rows) + 1,
                    "action_number": s.get("actionNumber"),
                    "period": period,
                    "clock": play.get("clock") or clock,
                    "seconds_remaining": play.get("seconds_remaining", left),
                    **g.side(g.ids.index(tid) if tid in g.ids else None),
                    **g.person(play.get("player_id") or pid, play.get("player_name")),
                    "event_text": play.get("event_text"),
                    "shot_value": play.get("shot_value"),
                    "shot_made": play.get("shot_made"),
                    "x": x if placed else None,
                    "y": y if placed else None,
                    "side": None if late or not placed or x is None else "left" if x < 50 else "right",
                    "coordinate_system": "half_court_pixels" if late else "court_percent",
                }
            )
    return _frame("shots", rows, return_as_pandas)
