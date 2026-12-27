"""The games of a day, and the probable starters, batting orders and conditions of one, at any level.

:func:`mlb_game_pks` finds the games of the majors, the minors or both. The other three are views of a game's live
feed (:func:`~sportsdataverse.mlb.mlb_pbp_live`, about 1 MB a game), so each takes a ``feed`` you already hold and
only fetches when you pass a ``game_pk``. The feed has the same shape from Rookie ball to the majors.

Definitions follow baseballr's ``mlb_probables()``, ``mlb_batting_orders()`` and ``mlb_game_info()``;
``tests/mlb/test_mlb_game_details.py`` compares them with that package's own output on real games.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas, _csv
from sportsdataverse.mlb.mlb_api_extra import mlb_pbp_live, mlb_schedule

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = ["mlb_batting_orders", "mlb_game_info", "mlb_game_pks", "mlb_probables"]

#: Column of :func:`mlb_game_pks` -> its place in a game of the schedule, and its dtype.
_GAME_FIELDS: dict[str, tuple[str, Any]] = {
    "game_pk": ("gamePk", pl.Int64),
    "game_date": ("officialDate", pl.Utf8),
    "start_time": ("gameDate", pl.Utf8),
    "sport_id": ("teams.home.team.sport.id", pl.Int64),
    "sport_name": ("teams.home.team.sport.name", pl.Utf8),
    "league_id": ("teams.home.team.league.id", pl.Int64),
    "league_name": ("teams.home.team.league.name", pl.Utf8),
    "season": ("season", pl.Int64),
    "game_type": ("gameType", pl.Utf8),
    "series_description": ("seriesDescription", pl.Utf8),
    "series_game_number": ("seriesGameNumber", pl.Int64),
    "games_in_series": ("gamesInSeries", pl.Int64),
    "double_header": ("doubleHeader", pl.Utf8),
    "game_number": ("gameNumber", pl.Int64),
    "scheduled_innings": ("scheduledInnings", pl.Int64),
    "day_night": ("dayNight", pl.Utf8),
    "status": ("status.detailedState", pl.Utf8),
    "status_code": ("status.statusCode", pl.Utf8),
    "home_team_id": ("teams.home.team.id", pl.Int64),
    "home_team": ("teams.home.team.name", pl.Utf8),
    "home_parent_org_id": ("teams.home.team.parentOrgId", pl.Int64),
    "home_parent_org_name": ("teams.home.team.parentOrgName", pl.Utf8),
    "home_score": ("teams.home.score", pl.Int64),
    "away_team_id": ("teams.away.team.id", pl.Int64),
    "away_team": ("teams.away.team.name", pl.Utf8),
    "away_parent_org_id": ("teams.away.team.parentOrgId", pl.Int64),
    "away_parent_org_name": ("teams.away.team.parentOrgName", pl.Utf8),
    "away_score": ("teams.away.score", pl.Int64),
    "is_tie": ("isTie", pl.Boolean),
    "venue_id": ("venue.id", pl.Int64),
    "venue_name": ("venue.name", pl.Utf8),
    "gameday_type": ("gamedayType", pl.Utf8),
}

_PROBABLES_SCHEMA: dict[str, Any] = {
    "game_pk": pl.Int64,
    "game_date": pl.Utf8,
    "full_name": pl.Utf8,
    "id": pl.Int64,
    "team": pl.Utf8,
    "team_id": pl.Int64,
    "home_plate_full_name": pl.Utf8,
    "home_plate_id": pl.Int64,
}

_BATTING_ORDER_SCHEMA: dict[str, Any] = {
    "game_pk": pl.Int64,
    "id": pl.Int64,
    "full_name": pl.Utf8,
    "abbreviation": pl.Utf8,
    "batting_order": pl.Int64,
    "batting_position_num": pl.Int64,
    "team": pl.Utf8,
    "team_name": pl.Utf8,
    "team_id": pl.Int64,
}

_GAME_INFO_SCHEMA: dict[str, Any] = {
    "game_date": pl.Utf8,
    "game_pk": pl.Int64,
    "venue_name": pl.Utf8,
    "venue_id": pl.Int64,
    "temperature": pl.Int64,
    "other_weather": pl.Utf8,
    "wind": pl.Utf8,
    "attendance": pl.Int64,
    "start_time": pl.Utf8,
    "elapsed_time": pl.Utf8,
    "game_id": pl.Utf8,
    "game_type": pl.Utf8,
    "official_scorer": pl.Utf8,
    "status_ind": pl.Utf8,
    "home_league_id": pl.Int64,
    "gameday_sw": pl.Utf8,
}


def _at(node: Any, *path: str) -> Any:
    """The value at ``path`` in nested mappings, or None as soon as a step is missing."""
    for key in path:
        if not isinstance(node, Mapping):
            return None
        node = node.get(key)
    return node


def _live_feed(game_pk: int | None, feed: Mapping[str, Any] | None) -> Mapping[str, Any]:
    if feed is not None:
        return feed
    if game_pk is None:
        raise ValueError("pass a game_pk, or a feed returned by mlb_pbp_live()")
    return mlb_pbp_live(game_pk=game_pk)


def _whole_number(value: Any) -> int | None:
    """``"41,122."`` -> 41122, ``"70"`` -> 70; None for a missing or non-numeric value."""
    text = str(value if value is not None else "").replace(",", "").rstrip(".").strip()
    return int(text) if text.lstrip("-").isdigit() else None


def _game_date(feed: Mapping[str, Any]) -> str | None:
    event = _at(feed, "gameData", "game", "calendarEventID")
    return str(event)[-10:] if event else _at(feed, "gameData", "datetime", "officialDate")


def _frame(rows: list[dict[str, Any]], schema: dict[str, Any], return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    out = pl.DataFrame(rows, schema=schema)
    return _as_pandas(out) if return_as_pandas else out


def mlb_game_pks(
    date: str,
    sport_ids: int | str | Sequence[int] = 1,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Games of one day in the majors, the minors or any set of levels, with the ``game_pk`` other functions take.

    The levels are 1 MLB, 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie, 17 winter leagues, 22 college
    summer leagues, 23 independent leagues and 51 international. Class A Short Season was 15, up to 2020.
    :func:`mlb_sports` lists them all.

    Args:
        date: Day of the games, as ``YYYY-MM-DD``.
        sport_ids: One level, or several (``[11, 12]``).
        return_as_pandas: If True, return a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per game, postponed ones included. A day without games gives zero rows with the same
        columns.

        | col_name | type | description |
        |:---|:---|:---|
        | game_pk | Int64 | MLB game id |
        | game_date | Utf8 | Date of the game at the ballpark (YYYY-MM-DD) |
        | start_time | Utf8 | Scheduled start in UTC (ISO 8601) |
        | sport_id | Int64 | Level of the home team, one of ``sport_ids`` |
        | sport_name | Utf8 | Name of that level (Triple-A) |
        | league_id | Int64 | MLB id of the home team's league |
        | league_name | Utf8 | Name of the home team's league |
        | season | Int64 | Season of the game |
        | game_type | Utf8 | Game type code (R regular season, F, D, L and W postseason rounds) |
        | series_description | Utf8 | What the game's series is (Regular Season, World Series) |
        | series_game_number | Int64 | Number of the game within its series |
        | games_in_series | Int64 | Games in the series |
        | double_header | Utf8 | N for a single game, Y for a doubleheader, S for a split one |
        | game_number | Int64 | Number of the game in a doubleheader |
        | scheduled_innings | Int64 | Innings scheduled: 7 in many minor-league doubleheaders |
        | day_night | Utf8 | Whether it is a ``day`` or a ``night`` game |
        | status | Utf8 | State of the game in words (Final, Postponed) |
        | status_code | Utf8 | Code of that state (F final, S scheduled) |
        | home_team_id | Int64 | MLB id of the home team |
        | home_team | Utf8 | Name of the home team |
        | home_parent_org_id | Int64 | MLB id of the major-league club the home team belongs to |
        | home_parent_org_name | Utf8 | Name of the major-league club the home team belongs to |
        | home_score | Int64 | Runs of the home team; null before the game |
        | away_team_id | Int64 | MLB id of the visiting team |
        | away_team | Utf8 | Name of the visiting team |
        | away_parent_org_id | Int64 | MLB id of the major-league club the visitors belong to |
        | away_parent_org_name | Utf8 | Name of the major-league club the visitors belong to |
        | away_score | Int64 | Runs of the visiting team; null before the game |
        | is_tie | Boolean | Whether the game ended in a tie; null before the game |
        | venue_id | Int64 | MLB id of the ballpark |
        | venue_name | Utf8 | Ballpark name |
        | gameday_type | Utf8 | Gameday coverage code: games with P or E have pitch tracking, the others none |

    Raises:
        ValueError: MLB can't read the date or a level.
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection), so the answer is unknown.

    Example:
        Triple-A and Double-A games of a day::

            from sportsdataverse.mlb import mlb_game_pks
            games = mlb_game_pks("2026-07-10", sport_ids=[11, 12])

        Pitch by pitch, for one of them::

            from sportsdataverse.mlb import mlb_pbp
            pbp = mlb_pbp(game_pk=games["game_pk"][0])

        See Also:
            * `baseballr`_ -- ``mlb_game_pks()`` finds the same games in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    answer = mlb_schedule(date=date, sport_id=_csv(sport_ids), hydrate="team")
    games = [game for day in answer.get("dates") or [] for game in day.get("games") or []]
    paths = {name: path.split(".") for name, (path, _) in _GAME_FIELDS.items()}
    rows = [{name: _at(game, *path) for name, path in paths.items()} for game in games]
    for row in rows:
        row["season"] = _whole_number(row["season"])
    return _frame(rows, {name: dtype for name, (_, dtype) in _GAME_FIELDS.items()}, return_as_pandas)


def mlb_probables(
    game_pk: int | None = None,
    *,
    feed: Mapping[str, Any] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Probable starting pitchers for a game, with its home-plate umpire.

    Args:
        game_pk: MLB game id. Ignored when ``feed`` is given.
        feed: A live feed already returned by :func:`~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download.
        return_as_pandas: If True, return a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: Two rows, the away team first. A pitcher not announced yet is a row with null
        ``full_name`` and ``id``; the umpire columns are null until the crew is posted. An empty
        feed gives zero rows with the same columns.

        | col_name | type | description |
        |:---|:---|:---|
        | game_pk | Int64 | MLB game id |
        | game_date | Utf8 | Date of the game (YYYY-MM-DD) |
        | full_name | Utf8 | Probable starting pitcher |
        | id | Int64 | MLBAM person id of the pitcher |
        | team | Utf8 | Full name of the pitcher's team |
        | team_id | Int64 | MLBAM id of the pitcher's team |
        | home_plate_full_name | Utf8 | Home-plate umpire |
        | home_plate_id | Int64 | MLBAM person id of the home-plate umpire |

    Raises:
        ValueError: neither ``game_pk`` nor ``feed`` was given.
        NoDataError: MLB has no game with that id.
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection), so the answer is unknown.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_probables
            df = mlb_probables(game_pk=775345)
            print(df.shape)

        One download for all three game tables::

            from sportsdataverse.mlb import mlb_batting_orders, mlb_game_info, mlb_pbp_live
            feed = mlb_pbp_live(game_pk=775345)
            starters, lineups, info = mlb_probables(feed=feed), mlb_batting_orders(feed=feed), mlb_game_info(feed=feed)

        See Also:
            * `baseballr`_ -- ``mlb_probables()`` returns the same table in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _live_feed(game_pk, feed)
    officials = _at(payload, "liveData", "boxscore", "officials") or []
    umpire = next((o.get("official") for o in officials if o.get("officialType") == "Home Plate"), None)
    rows = []
    for side in ("away", "home"):
        team = _at(payload, "gameData", "teams", side)
        if not team:
            continue
        pitcher = _at(payload, "gameData", "probablePitchers", side)
        rows.append(
            {
                "game_pk": payload.get("gamePk"),
                "game_date": _game_date(payload),
                "full_name": _at(pitcher, "fullName"),
                "id": _at(pitcher, "id"),
                "team": team.get("name"),
                "team_id": team.get("id"),
                "home_plate_full_name": _at(umpire, "fullName"),
                "home_plate_id": _at(umpire, "id"),
            }
        )
    return _frame(rows, _PROBABLES_SCHEMA, return_as_pandas)


def mlb_batting_orders(
    game_pk: int | None = None,
    type: str = "starting",
    *,
    feed: Mapping[str, Any] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Batting orders of both teams: the starting nine, or everyone who took a lineup spot.

    Args:
        game_pk: MLB game id. Ignored when ``feed`` is given.
        type: ``"starting"`` (default) for the starters, ``"all"`` to add the substitutes in the
            spot each one took.
        feed: A live feed already returned by :func:`~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download.
        return_as_pandas: If True, return a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row per player with a lineup spot, away team first, in batting order. Zero
        rows before the lineups are posted.

        | col_name | type | description |
        |:---|:---|:---|
        | game_pk | Int64 | MLB game id |
        | id | Int64 | MLBAM person id of the player |
        | full_name | Utf8 | Player name |
        | abbreviation | Utf8 | Fielding position abbreviation (DH, PH and PR included) |
        | batting_order | Int64 | Lineup spot, 1 to 9 |
        | batting_position_num | Int64 | 0 for the starter in that spot, 1 for the first substitute, and so on |
        | team | Utf8 | ``away`` or ``home`` |
        | team_name | Utf8 | Full name of the team |
        | team_id | Int64 | MLBAM id of the team |

    Raises:
        ValueError: ``type`` is not ``"starting"`` or ``"all"``, or neither ``game_pk`` nor ``feed`` was given.
        NoDataError: MLB has no game with that id.
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection), so the answer is unknown.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_batting_orders
            df = mlb_batting_orders(game_pk=775345)
            print(df.shape)

        Substitutes too::

            df = mlb_batting_orders(game_pk=775345, type="all")

        Pipeline next step (one line)::

            df.filter(pl.col("batting_position_num") > 0).select("team", "batting_order", "full_name")

        See Also:
            * `baseballr`_ -- ``mlb_batting_orders()`` returns the same table in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if type not in ("starting", "all"):
        raise ValueError(f'type must be "starting" or "all", got {type!r}')
    payload = _live_feed(game_pk, feed)
    rows = []
    for side in ("away", "home"):
        players = _at(payload, "liveData", "boxscore", "teams", side, "players") or {}
        for player in players.values():
            # Three digits: the lineup spot, then a two-digit count of who holds it (300 starts, 301 replaces them).
            spot = _whole_number(player.get("battingOrder"))
            if spot is None:
                continue
            rows.append(
                {
                    "game_pk": payload.get("gamePk"),
                    "id": _at(player, "person", "id"),
                    "full_name": _at(player, "person", "fullName"),
                    "abbreviation": _at(player, "position", "abbreviation"),
                    "batting_order": spot // 100,
                    "batting_position_num": spot % 100,
                    "team": side,
                    "team_name": _at(payload, "gameData", "teams", side, "name"),
                    "team_id": _at(payload, "gameData", "teams", side, "id"),
                }
            )
    if type == "starting":
        rows = [row for row in rows if row["batting_position_num"] == 0]
    rows.sort(key=lambda row: (row["team"], row["batting_order"], row["batting_position_num"]))
    return _frame(rows, _BATTING_ORDER_SCHEMA, return_as_pandas)


def mlb_game_info(
    game_pk: int | None = None,
    *,
    feed: Mapping[str, Any] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Venue, weather, attendance, first pitch and length of a game, in one row.

    Args:
        game_pk: MLB game id. Ignored when ``feed`` is given.
        feed: A live feed already returned by :func:`~sportsdataverse.mlb.mlb_pbp_live`, to avoid a second download.
        return_as_pandas: If True, return a pandas dataframe, else polars (default).

    Returns:
        pl.DataFrame: One row. Attendance, first pitch and length come from the box score notes, so
        they are null until the game is over, and any note an older game lacks is null. An empty
        feed gives zero rows with the same columns.

        | col_name | type | description |
        |:---|:---|:---|
        | game_date | Utf8 | Date of the game (YYYY-MM-DD) |
        | game_pk | Int64 | MLB game id |
        | venue_name | Utf8 | Ballpark name |
        | venue_id | Int64 | MLBAM id of the ballpark |
        | temperature | Int64 | Temperature at first pitch, degrees Fahrenheit |
        | other_weather | Utf8 | Sky or roof condition (Clear, Overcast, Roof Closed) |
        | wind | Utf8 | Wind speed and direction (``8 mph, Out To CF``) |
        | attendance | Int64 | Announced attendance |
        | start_time | Utf8 | Local time of the first pitch, as the box score prints it |
        | elapsed_time | Utf8 | Length of the game (H:MM), with any delay in parentheses |
        | game_id | Utf8 | MLB Gameday game id (``2024/10/01/detmlb-houmlb-1``) |
        | game_type | Utf8 | Game type code (R regular season, F, D, L and W postseason rounds) |
        | official_scorer | Utf8 | Official scorer |
        | status_ind | Utf8 | Status code of the game (F final, S scheduled) |
        | home_league_id | Int64 | MLBAM id of the home team's league (103 American, 104 National) |
        | gameday_sw | Utf8 | Gameday coverage type code |

    Raises:
        ValueError: neither ``game_pk`` nor ``feed`` was given.
        NoDataError: MLB has no game with that id.
        AssetFetchError: the fetch failed (429, 5xx, a dropped connection), so the answer is unknown.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_game_info
            df = mlb_game_info(game_pk=775345)
            print(df.select("venue_name", "temperature", "wind", "attendance"))

        See Also:
            * `baseballr`_ -- ``mlb_game_info()`` returns the same facts in R

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    payload = _live_feed(game_pk, feed)
    game = _at(payload, "gameData") or {}
    notes = {
        str(note.get("label")): str(note["value"]).rstrip(".")
        for note in _at(payload, "liveData", "boxscore", "info") or []
        if note.get("value")
    }
    rows = [
        {
            "game_date": _game_date(payload),
            "game_pk": payload.get("gamePk"),
            "venue_name": _at(game, "venue", "name"),
            "venue_id": _at(game, "venue", "id"),
            "temperature": _whole_number(_at(game, "weather", "temp")),
            "other_weather": _at(game, "weather", "condition"),
            "wind": _at(game, "weather", "wind"),
            "attendance": _whole_number(notes.get("Att")),
            "start_time": notes.get("First pitch"),
            "elapsed_time": notes.get("T"),
            "game_id": _at(game, "game", "id"),
            "game_type": _at(game, "game", "type"),
            "official_scorer": _at(game, "officialScorer", "fullName"),
            "status_ind": _at(game, "status", "statusCode"),
            "home_league_id": _at(game, "teams", "home", "league", "id"),
            "gameday_sw": _at(game, "game", "gamedayType"),
        }
    ]
    return _frame(rows if game else [], _GAME_INFO_SCHEMA, return_as_pandas)
