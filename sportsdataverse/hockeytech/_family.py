"""Generic HockeyTech league-family factory.

``build_family(league)`` returns a dict of callables named with the league
prefix (e.g. ``ahl_schedule``, ``most_recent_ahl_season``). Import
``hockeytech_api`` at module level so tests can monkeypatch it.

Usage (per-league __init__.py)::

    from sportsdataverse.hockeytech._family import build_family
    _family = build_family("ahl")
    globals().update(_family)
    __all__ = list(_family)
"""

from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast, overload

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids
from sportsdataverse.hockeytech import hockeytech_api, resolve_season_id
from sportsdataverse.hockeytech import _parsers as P
from sportsdataverse.hockeytech._leagues import LeagueConfig, _season_id_from_payload, most_recent_season_yr
from sportsdataverse.hockeytech._analytics import (
    _corsi_with_toi,
    corsi_fenwick_on_ice,
    enrich_pbp,
    player_toi,
)

if TYPE_CHECKING:
    # League modules install their functions with globals().update(). Give type
    # checkers the same public call signatures without a second runtime binding.
    class _SeasonReader(Protocol):
        @overload
        def __call__(self, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...
        @overload
        def __call__(self, return_as_pandas: Literal[True]) -> pd.DataFrame: ...
        @overload
        def __call__(self, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...

    class _SeasonTableReader(Protocol):
        @overload
        def __call__(
            self, season: int | None = None, season_id: int | None = None, return_as_pandas: Literal[False] = False
        ) -> pl.DataFrame: ...
        @overload
        def __call__(
            self, season: int | None = None, season_id: int | None = None, *, return_as_pandas: Literal[True]
        ) -> pd.DataFrame: ...
        @overload
        def __call__(
            self, season: int | None, season_id: int | None, return_as_pandas: Literal[True]
        ) -> pd.DataFrame: ...
        @overload
        def __call__(
            self, season: int | None = None, season_id: int | None = None, return_as_pandas: bool = False
        ) -> pl.DataFrame | pd.DataFrame: ...

    class _RosterReader(Protocol):
        @overload
        def __call__(
            self,
            team_id: int,
            season: int | None = None,
            season_id: int | None = None,
            return_as_pandas: Literal[False] = False,
        ) -> pl.DataFrame: ...
        @overload
        def __call__(
            self,
            team_id: int,
            season: int | None = None,
            season_id: int | None = None,
            *,
            return_as_pandas: Literal[True],
        ) -> pd.DataFrame: ...
        @overload
        def __call__(
            self, team_id: int, season: int | None, season_id: int | None, return_as_pandas: Literal[True]
        ) -> pd.DataFrame: ...
        @overload
        def __call__(
            self, team_id: int, season: int | None = None, season_id: int | None = None, return_as_pandas: bool = False
        ) -> pl.DataFrame | pd.DataFrame: ...

    class _GameReader(Protocol):
        @overload
        def __call__(self, game_id: int, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...
        @overload
        def __call__(self, game_id: int, return_as_pandas: Literal[True]) -> pd.DataFrame: ...
        @overload
        def __call__(self, game_id: int, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...

    class _PlayerReader(Protocol):
        @overload
        def __call__(self, player_id: int, return_as_pandas: Literal[False] = False) -> pl.DataFrame: ...
        @overload
        def __call__(self, player_id: int, return_as_pandas: Literal[True]) -> pd.DataFrame: ...
        @overload
        def __call__(self, player_id: int, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame: ...

    class _ShotReader(Protocol):
        @overload
        def __call__(
            self, pbp: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[False] = False
        ) -> pl.DataFrame: ...
        @overload
        def __call__(self, pbp: pl.DataFrame | pd.DataFrame, *, return_as_pandas: Literal[True]) -> pd.DataFrame: ...
        @overload
        def __call__(
            self, pbp: pl.DataFrame | pd.DataFrame, *, return_as_pandas: bool
        ) -> pl.DataFrame | pd.DataFrame: ...

    class _SummaryReader(Protocol):
        def __call__(self, game_id: int) -> dict[str, Any]: ...


# Shared docstring tails for the minted callables (every one goes through hockeytech_api).
_RAISES = (
    "\n\nRaises:\n"
    "    NoDataError: The feed answered 404.\n"
    "    AssetFetchError: The fetch failed: a non-2xx status, an empty or unparseable body, or an\n"
    "        ``Undefined Tab`` / ``InvalidView`` sentinel."
)
_PANDAS = "A pandas DataFrame when ``return_as_pandas`` is True."
_SEASON_ARGS = (
    "Args:\n"
    "    season: Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular\n"
    "        season when neither ``season`` nor ``season_id`` is given.\n"
    "    season_id: The HockeyTech season id, when it is already known.\n"
    "    return_as_pandas: Return a pandas DataFrame instead of polars.\n\n"
)
_GAME_ARGS = (
    "Args:\n"
    "    game_id: The HockeyTech game id.\n"
    "    return_as_pandas: Return a pandas DataFrame instead of polars.\n\n"
)

_TABLE_ARGS = (
    "Args:\n"
    "    pbp: ``{lg}_pbp`` output of one or more finished games, stacked in game order.\n"
    "        Stack a whole playoff season rather than one game: the feed does not mark playoff\n"
    "        overtime, and a single game's can be read as a three-a-side one.\n"
    "    return_as_pandas: Return a pandas DataFrame instead of polars.\n\n"
)
_TABLE_RAISES = "\n\nRaises:\n    ValueError: ``pbp`` lacks a column the calculation needs."
_SHOTS = "``xg`` comes from a model fitted on the four leagues whose feed locates every shot on goal."
_VALUE = (
    "``shots_on_goal``, ``goals``, ``xg``, ``flurry_adjusted_xg``, the\n"
    "        same split by danger (``low`` / ``medium`` / ``high``) and for rebounds (``shots_on_goal`` counts a\n"
    "        penalty shot that misses, as the feed doesn't tell it from a save)"
)


#: Where a flurry ends, by whether the feed lists faceoffs.
_FLURRY = {True: "the faceoffs show where", False: "without faceoffs in the feed, 30 quiet seconds count as one"}


def _table_docs(league: str, name: str) -> dict[str, str]:
    """The docstrings of the shot tables, by the ending of the function's name."""
    situations = "``all``, ``5v5``, ``5v4`` (on the power play), ``4v5`` or ``other``"
    texts = {
        "shot_value": (
            f"{name} shots on goal with expected goals, danger, rebounds and flurries.\n\n{_SHOTS} The feed names no\n"
            "skaters except at goals, so ``strength_state`` is worked out from the penalties, the goals that end them\n"
            "and the goalie changes. A pulled goalie shows as ``empty_net`` only on goals, where the feed says so.\n\n"
            "Two values are fixed, not the model's: 0.268 for a penalty shot, and 0.989 for a goal into an empty net.\n"
            "The feed marks an empty net on goals alone, so leave those rows out when you judge the model.",
            "One row per shot on goal, and per penalty shot, which the feed lists even when it misses the net;\n"
            "        shootouts left out: who, where in the game, ``strength_state``\n"
            "        (shooting team first), ``is_goal``, ``xg``, ``danger``, ``is_rebound``, ``flurry_id``,\n"
            "        ``flurry_adjusted_xg``, ``rebound_xg_generated``, and ``x`` / ``y`` / ``distance`` in feet, the net\n"
            "        shot at being at x = 89 (a negative x is most often a spot recorded at the wrong end). A flurry is one\n"
            f"        team's run of shots without a whistle; {_FLURRY[league in ('ohl', 'qmjhl')]}.",
            "sort('xg', descending=True).head()",
        ),
        "shooter_games": (
            f"What each {name} shooter did in each game, from the shots of ``{league}_shot_value``.\n\n"
            "A skater without a shot on goal or a penalty shot has no row, and there is no ice time: the feed has no\n"
            "shift charts.",
            f"One row per shooter and game: {_VALUE}.",
            "group_by('player_id').agg(pl.col('goals', 'xg').sum())",
        ),
        "team_games": (
            f"One row per {name} team, game and situation: time, shot value for and against, penalties.\n\n"
            f"``situation`` is {situations},\nseen from the team. The four add up to ``all``.",
            f"``ice_time`` in seconds, then ``for_*`` and ``against_*``:\n        {_VALUE},\n"
            "        penalties, and faceoffs or hits where the feed has them. ``*_share`` is the team's part of\n"
            "        the two; recompute it after summing.",
            "filter(pl.col('situation') == '5v5').group_by('team_abbr').agg(pl.col('for_xg', 'against_xg').sum())",
        ),
        "goalie_games": (
            f"One row per {name} goalie, game and situation: time, shots faced, goals saved above expected.\n\n"
            f"``situation`` is {situations},\nseen from the goalie's team. Shots on an empty net are nobody's.",
            f"``started``, ``ice_time`` in seconds, ``goals_saved_above_expected``, ``saves``, and of the\n"
            f"        shots faced {_VALUE}.\n"
            "        A penalty shot that misses the net counts as one faced; the feed doesn't tell it from a save.",
            "filter(pl.col('situation') == 'all').group_by('player_id').agg(pl.col('goals_saved_above_expected').sum())",
        ),
        "arena_adjusted_shots": (
            f"{name} shot locations with each arena's recording habit taken out.\n\n"
            "Give it whole seasons: an arena is compared with the same teams' road games, and one with under 500 shots\n"
            "stays as recorded. ``xg`` in the other tables is of the locations as recorded.",
            "One row per shot with a location (a few penalty shots have none): ``event_id`` as in the shot values,\n"
            "        ``distance`` as recorded, and the\n"
            "        ``arena_adjusted_*`` distance and coordinates, in feet.",
            "with_columns(moved=pl.col('arena_adjusted_distance') - pl.col('distance')).describe()",
        ),
    }
    docs = {}
    for table, (about, returns, then) in texts.items():
        fn = f"{league}_{table}"
        docs[table] = (
            f"{about}\n\n{_TABLE_ARGS.format(lg=league)}Returns:\n    polars.DataFrame: {returns}\n        {_PANDAS}"
            f"{_TABLE_RAISES}\n\nExample:\n    Quick start::\n\n        import polars as pl\n"
            f"        import sportsdataverse as sdv\n        games = sdv.{league}_schedule(season=2026).head(5)\n"
            f"        pbp = pl.concat([sdv.{league}_pbp(g) for g in games['game_id']], how='diagonal_relaxed')\n"
            f"        rows = sdv.{fn}(pbp)\n\n    Pipeline next step (one line)::\n\n        rows.{then}"
        )
    return docs


def _shot_tables(league: str, name: str) -> dict[str, Any]:
    """The shot tables of a league whose feed locates every shot on goal; none for the others."""
    from sportsdataverse.hockeytech._shot_model import SHOT_LEAGUES  # lazy: the NHL modules are heavy

    def mint(table: str, doc: str) -> Callable[..., object]:
        def fn(pbp: Any, *, return_as_pandas: bool = False) -> Any:
            from sportsdataverse.hockeytech import _game_tables

            return getattr(_game_tables, f"league_{table}")(pbp, league, return_as_pandas)

        fn.__name__ = fn.__qualname__ = f"{league}_{table}"
        fn.__doc__ = doc
        return fn

    if league not in SHOT_LEAGUES:
        return {}
    return {f"{league}_{table}": mint(table, doc) for table, doc in _table_docs(league, name).items()}


def _game_feeds(
    lg: str, cfg: LeagueConfig, resolve_season: Callable[[int | None, int | None], int]
) -> tuple[Callable[..., pl.DataFrame | pd.DataFrame], Callable[..., Any]]:
    """Bind schedule and play-by-play without fetching a season at import time."""

    def _schedule(
        season: int | None = None,
        season_id: int | None = None,
        return_as_pandas: bool = False,
    ) -> pl.DataFrame | pd.DataFrame:
        """Schedule — one row per game."""
        sid = resolve_season(season, season_id)
        payload = hockeytech_api(lg, "modulekit", "schedule", {"season_id": sid})
        return P.parse_schedule(payload, return_as_pandas, season_id=sid)

    _schedule.__name__ = f"{lg}_schedule"
    _schedule.__qualname__ = f"{lg}_schedule"
    _schedule.__doc__ = (
        f"{cfg.name} schedule — one row per game of one season.\n\n" + _SEASON_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per game: ``game_id``, ``game_date``, ``game_status``,\n"
        "        ``home_team`` / ``home_team_id`` / ``home_score``, ``away_team`` / ``away_team_id`` /\n"
        "        ``away_score``, ``venue``, ``season_id`` and ``game_type``; the ``*_id`` columns are Int64,\n"
        "        the rest String. Only the\n"
        "        requested season's games: a regular season, its playoffs and its preseason are\n"
        f"        separate season ids, so pass ``season_id`` (from ``{lg}_season_id()``) for the\n"
        f"        playoffs. {_PANDAS}" + _RAISES + "\n"
        "    NoDataError: With no season given, the seasons feed lists no regular season.\n"
        "    ValueError: No season matches ``season``."
    )

    def _pbp(game_id: int, return_as_pandas: bool = False) -> Any:
        """Play-by-play — one row per event, fully enriched."""
        payload = hockeytech_api(
            lg,
            "statviewfeed",
            "gameCenterPlayByPlay",
            {"game_id": game_id, "league_id": ""},
        )
        df = P.parse_pbp(payload, pbp_style=cfg.pbp_style, game_id=game_id)
        meta_payload = hockeytech_api(lg, "gc", "gamesummary", {"game_id": game_id})
        shifts_payload = hockeytech_api(lg, "modulekit", "gameshifts", {"game_id": game_id})
        return enrich_pbp(
            df,
            lg,
            game_id,
            meta_payload=meta_payload,
            shifts_payload=shifts_payload,
            return_as_pandas=return_as_pandas,
        )

    _pbp.__name__ = f"{lg}_pbp"
    _pbp.__qualname__ = f"{lg}_pbp"
    _pbp.__doc__ = (
        f"{cfg.name} play-by-play — one row per event, fully enriched.\n\n" + _GAME_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per event (shot, goal, penalty, faceoff, hit, goalie change ...):\n"
        "        ``game_id``, ``event``, ``team_id``, ``period_of_game``, ``time_of_period``, rink\n"
        "        ``x_coord`` / ``y_coord`` (Float64, feet, center ice at (0, 0); the raw 600×300 feed\n"
        "        canvas values are ``x_coord_original`` / ``y_coord_original``), the feet frames\n"
        "        ``x_coord_fixed`` / ``y_coord_fixed`` (home team shoots right) and ``x_coord_right`` /\n"
        "        ``y_coord_right`` (every team shoots right), the primary / second / third player and goalie\n"
        "        ids (Int64) and names, the plus / minus skaters on a goal, game metadata from the game\n"
        "        summary, and derived ``shot_distance`` / ``shot_angle`` / ``scoring_chance`` and the\n"
        "        ``on_ice_home`` / ``on_ice_away`` skaters from the shift feed. Some leagues (USHL, MJHL)\n"
        "        publish only goals, penalties and goalie changes, with no\n"
        f"        coordinates. {_PANDAS}" + _RAISES
    )

    return _schedule, _pbp


def _derived_game_readers(lg: str, cfg: LeagueConfig, _pbp: Callable[[int], Any]) -> dict[str, Any]:
    """Use this league's game readers for summaries, shifts, and on-ice totals."""

    def _game_summary(game_id: int) -> dict:
        """Game summary — dict of frames (game/goals/penalties/shots_by_period/three_stars)."""
        return P.parse_game_summary(
            hockeytech_api(lg, "gc", "gamesummary", {"game_id": game_id}),
            game_id=game_id,
        )

    _game_summary.__name__ = f"{lg}_game_summary"
    _game_summary.__qualname__ = f"{lg}_game_summary"
    _game_summary.__doc__ = (
        f"{cfg.name} game summary — dict of frames (game/goals/penalties/shots_by_period/three_stars).\n\n"
        "Args:\n"
        "    game_id: The HockeyTech game id.\n\n"
        "Returns:\n"
        "    dict[str, polars.DataFrame]: ``game`` (one row: ``game_id``, ``date``, ``status``,\n"
        "        ``venue``, ``attendance``, both teams and scores), ``goals`` (one row per goal with the\n"
        "        scorer, both assists and the plus / minus skaters), ``penalties`` (one row per penalty),\n"
        "        ``shots_by_period`` (``side``, ``period``, ``shots``) and ``three_stars``. When the league\n"
        "        denies the summary view, the event frames are empty and ``game`` is a ``game_id`` stub row." + _RAISES
    )

    def _game_shifts(game_id: int, return_as_pandas: bool = False) -> Any:
        """Parsed shift stints for a single game."""
        shifts = P.parse_shifts(
            hockeytech_api(lg, "modulekit", "gameshifts", {"game_id": game_id}),
            game_id=game_id,
        )
        if return_as_pandas:
            return _pandas_ids(shifts)
        return shifts

    _game_shifts.__name__ = f"{lg}_game_shifts"
    _game_shifts.__qualname__ = f"{lg}_game_shifts"
    _game_shifts.__doc__ = (
        f"Parsed shift stints for a single {cfg.name} game.\n\n" + _GAME_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per shift: ``game_id`` and ``player_id`` (Int64),\n"
        "        ``first_name``, ``last_name``, ``jersey_number``, ``home`` (Int64, 1 = home),\n"
        "        ``period``, ``start_time`` / ``end_time`` / ``length`` (clock strings), ``start_s`` /\n"
        "        ``end_s`` (Int64 seconds) and the ``goal_on_shift`` / ``penalty_on_shift`` flags.\n"
        f"        {_PANDAS}" + _RAISES
    )

    def _player_toi(game_id: int, return_as_pandas: bool = False) -> Any:
        """Per-player time-on-ice totals for a single game."""
        shifts = _game_shifts(game_id)
        toi = player_toi(shifts)
        if return_as_pandas:
            return _pandas_ids(toi)
        return toi

    _player_toi.__name__ = f"{lg}_player_toi"
    _player_toi.__qualname__ = f"{lg}_player_toi"
    _player_toi.__doc__ = (
        f"Per-player time-on-ice totals for a single {cfg.name} game.\n\n" + _GAME_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per player: ``player_id`` (Int64), ``first_name``,\n"
        "        ``last_name``, ``toi_seconds`` (Int64), ``num_shifts`` and ``avg_shift_s`` (Float64).\n"
        f"        {_PANDAS}" + _RAISES
    )

    def _game_corsi(game_id: int, return_as_pandas: bool = False) -> Any:
        """Player-level on-ice Corsi and Fenwick for a single game."""
        pbp = _pbp(game_id)
        corsi = corsi_fenwick_on_ice(pbp)

        out = _corsi_with_toi(corsi, _player_toi(game_id))
        if return_as_pandas:
            return _pandas_ids(out)
        return out

    _game_corsi.__name__ = f"{lg}_game_corsi"
    _game_corsi.__qualname__ = f"{lg}_game_corsi"
    _game_corsi.__doc__ = (
        f"Player-level on-ice Corsi and Fenwick for a single {cfg.name} game.\n\n" + _GAME_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per player on ice for a shot attempt: ``player_id`` (Int64),\n"
        "        ``corsi_for`` / ``corsi_against`` / ``corsi_for_pct``, ``fenwick_for`` /\n"
        "        ``fenwick_against`` / ``fenwick_for_pct``, ``corsi_includes_missed`` (Boolean),\n"
        "        ``toi_seconds`` (Int64) and ``corsi_for_per60`` (Float64, null without time on ice).\n"
        f"        {_PANDAS}" + _RAISES
    )

    return {
        f"{lg}_game_summary": _game_summary,
        f"{lg}_game_shifts": _game_shifts,
        f"{lg}_player_toi": _player_toi,
        f"{lg}_game_corsi": _game_corsi,
    }


def _season_readers(
    lg: str, cfg: LeagueConfig
) -> tuple[Callable[[bool], pl.DataFrame | pd.DataFrame], Callable[[], int], Callable[[int | None, int | None], int]]:
    """Bind season lookup once per league without a network call at registration."""

    def _season_id(return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
        """All seasons with end-year + game-type labels."""
        return P.parse_seasons(hockeytech_api(lg, "modulekit", "seasons", {}), return_as_pandas)

    _season_id.__name__ = f"{lg}_season_id"
    _season_id.__qualname__ = f"{lg}_season_id"
    _season_id.__doc__ = (
        f"All {cfg.name} seasons with end-year + game-type labels.\n\n"
        "Args:\n"
        "    return_as_pandas: Return a pandas DataFrame instead of polars.\n\n"
        "Returns:\n"
        "    polars.DataFrame: One row per season: ``season_id`` (Int64), ``season_name``,\n"
        "        ``season_short``, ``career``, ``playoff``, ``start_date``, ``end_date``, ``season_yr``\n"
        f"        (Int64, the END year) and ``game_type_label``. {_PANDAS}" + _RAISES
    )

    def _most_recent_season() -> int:
        """Newest regular season as an end-year integer."""
        return most_recent_season_yr(cast(pl.DataFrame, _season_id()), lg)

    _most_recent_season.__name__ = f"most_recent_{lg}_season"
    _most_recent_season.__qualname__ = f"most_recent_{lg}_season"
    _most_recent_season.__doc__ = (
        f"Newest {cfg.name} regular season as an end-year integer: the highest ``season_yr`` of a "
        "regular season that is not a one-off event, so a preseason listed first is not a default.\n\n"
        "Returns:\n"
        "    int: The newest regular season's END year (2026 = the 2025-26 season).\n\n"
        "Raises:\n"
        "    NoDataError: The seasons feed lists no regular season.\n"
        "    AssetFetchError: The seasons feed failed."
    )

    def _sid(season: int | None, season_id: int | None) -> int:
        """The caller's season id; the newest regular season's when neither is given, read from one
        ``modulekit/seasons`` fetch (not one to pick the year and a second to resolve it)."""
        if season is not None or season_id is not None:
            return resolve_season_id(lg, season=season, season_id=season_id)
        payload = hockeytech_api(lg, "modulekit", "seasons", {})
        return _season_id_from_payload(lg, payload, most_recent_season_yr(P.parse_seasons(payload), lg))

    return _season_id, _most_recent_season, _sid


def _team_feeds(
    lg: str, cfg: LeagueConfig, resolve_season: Callable[[int | None, int | None], int]
) -> dict[str, Callable[..., Any]]:
    """Bind season-scoped standings, teams and rosters."""
    # ------------------------------------------------------------------
    # Standings
    # ------------------------------------------------------------------

    def _standings(
        season: int | None = None,
        season_id: int | None = None,
        return_as_pandas: bool = False,
    ) -> pl.DataFrame | pd.DataFrame:
        """Standings — one row per team."""
        sid = resolve_season(season, season_id)
        payload = hockeytech_api(
            lg,
            "statviewfeed",
            "teams",
            {
                "groupTeamsBy": "division",
                "context": "overall",
                "special": "false",
                "league_id": cfg.league_id,
                "sort": "points",
                "season": sid,
            },
        )
        return P.parse_standings(payload, return_as_pandas)

    _standings.__name__ = f"{lg}_standings"
    _standings.__qualname__ = f"{lg}_standings"
    _standings.__doc__ = (
        f"{cfg.name} standings — one row per team.\n\n" + _SEASON_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per team: ``team``, ``team_code``, ``team_rank`` and ``wins``\n"
        "        (Int64), and ``games_played``, ``losses``, ``regulation_wins``, ``non_reg_wins``,\n"
        "        ``non_reg_losses``, ``points``, ``goals_for``, ``goals_against``, ``games_remaining``,\n"
        f"        ``percentage`` and ``overall_rank`` (String, as the feed ships them). {_PANDAS}" + _RAISES
    )

    # ------------------------------------------------------------------
    # Teams
    # ------------------------------------------------------------------

    def _teams(
        season: int | None = None,
        season_id: int | None = None,
        return_as_pandas: bool = False,
    ) -> Any:
        """Teams for a given season."""
        sid = resolve_season(season, season_id)
        return P.parse_teams(
            hockeytech_api(lg, "modulekit", "teamsbyseason", {"season": sid}),
            return_as_pandas,
        )

    _teams.__name__ = f"{lg}_teams"
    _teams.__qualname__ = f"{lg}_teams"
    _teams.__doc__ = (
        f"{cfg.name} teams for a given season.\n\n" + _SEASON_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per team: ``team_id``, ``team_name``, ``team_code``,\n"
        f"        ``team_nickname``, ``team_label``, ``division`` and ``team_logo``; ``team_id`` is Int64, the rest\n"
        f"        String. {_PANDAS}" + _RAISES
    )

    # ------------------------------------------------------------------
    # Team roster
    # ------------------------------------------------------------------

    def _team_roster(
        team_id: int,
        season: int | None = None,
        season_id: int | None = None,
        return_as_pandas: bool = False,
    ) -> Any:
        """Team roster for a given team + season."""
        sid = resolve_season(season, season_id)
        return P.parse_roster(
            hockeytech_api(lg, "modulekit", "roster", {"team_id": team_id, "season_id": sid}),
            return_as_pandas,
        )

    _team_roster.__name__ = f"{lg}_team_roster"
    _team_roster.__qualname__ = f"{lg}_team_roster"
    _team_roster.__doc__ = (
        f"{cfg.name} team roster for a given team + season.\n\n"
        "Args:\n"
        "    team_id: The HockeyTech team id.\n" + _SEASON_ARGS.split("Args:\n", 1)[1] + "Returns:\n"
        "    polars.DataFrame: One row per rostered player: ``player_id``, ``person_id``, names\n"
        "        (``first_name``, ``last_name``, ``display_name``), ``position``, ``tp_jersey_number``,\n"
        "        ``shoots`` / ``catches``, ``height`` / ``weight``, ``birthdate``, home and birth places,\n"
        "        ``rookie``, ``veteran_status``, ``draft_status`` and ``player_image``. The ``id`` / ``*_id``\n"
        "        columns are Int64; the rest are String, as the feed ships them.\n"
        f"        {_PANDAS}" + _RAISES
    )
    return {
        f"{lg}_standings": _standings,
        f"{lg}_teams": _teams,
        f"{lg}_team_roster": _team_roster,
    }


def _player_feeds(
    lg: str, cfg: LeagueConfig, resolve_season: Callable[[int | None, int | None], int]
) -> dict[str, Callable[..., Any]]:
    """Bind player profiles and the league leaderboard."""
    # ------------------------------------------------------------------
    # Player stats
    # ------------------------------------------------------------------

    def _player_stats(player_id: int, return_as_pandas: bool = False) -> Any:
        """Player season stats across all seasons."""
        return P.parse_player_stats(
            hockeytech_api(
                lg,
                "modulekit",
                "player",
                {"player_id": player_id, "category": "seasonstats"},
            ),
            return_as_pandas,
        )

    _player_stats.__name__ = f"{lg}_player_stats"
    _player_stats.__qualname__ = f"{lg}_player_stats"
    _player_stats.__doc__ = (
        f"{cfg.name} player season stats across all seasons.\n\n"
        "Args:\n"
        "    player_id: The HockeyTech player id.\n"
        "    return_as_pandas: Return a pandas DataFrame instead of polars.\n\n"
        "Returns:\n"
        "    polars.DataFrame: One row per season (and team) the player played: ``season_id``,\n"
        "        ``season_name``, ``playoff``, ``team_id`` / ``team_name`` / ``team_code``,\n"
        "        ``games_played``, ``goals``, ``assists``, ``points``, ``plus_minus``,\n"
        "        ``penalty_minutes``, power-play / short-handed / shootout splits, ``shots``,\n"
        "        ``faceoff_wins`` / ``faceoff_attempts``, ``ice_time`` and ``stat_type``. ``season_id`` and\n"
        "        ``team_id`` are Int64; the rest are String, as the feed ships them.\n"
        f"        {_PANDAS}" + _RAISES
    )

    # ------------------------------------------------------------------
    # Leaders
    # ------------------------------------------------------------------

    def _leaders(
        season: int | None = None,
        season_id: int | None = None,
        return_as_pandas: bool = False,
    ) -> Any:
        """Statistical leaders for a given season."""
        sid = resolve_season(season, season_id)
        payload = hockeytech_api(
            lg,
            "statviewfeed",
            "leadersExtended",
            {
                "season_id": sid,
                "team_id": 0,
                "playerTypes": "skaters",
                "skaterStatTypes": "points,goals",
                "activeOnly": 0,
            },
        )
        return P.parse_leaders(payload, return_as_pandas)

    _leaders.__name__ = f"{lg}_leaders"
    _leaders.__qualname__ = f"{lg}_leaders"
    _leaders.__doc__ = (
        f"{cfg.name} statistical leaders for a given season.\n\n" + _SEASON_ARGS + "Returns:\n"
        "    polars.DataFrame: One row per ranked skater (points and goals leaders): ``rank`` (Int64),\n"
        "        ``player_id``, ``name``, ``jersey_number``, ``position``, ``team_id`` / ``team_name`` /\n"
        "        ``team_code``, ``stat_formatted`` and ``type_formatted`` (``player_id`` / ``team_id`` Int64,\n"
        "        the rest String), plus photo and logo\n"
        f"        URLs. {_PANDAS}" + _RAISES
    )
    return {
        f"{lg}_player_stats": _player_stats,
        f"{lg}_leaders": _leaders,
    }


def build_family(league: str) -> dict[str, Any]:
    """Return a dict of public callables for *league*.

    All callables are fully independent closures over the single ``league``
    string; none share mutable state.  The dict is ready to be spread into
    a module namespace via ``globals().update(...)``.

    Parameters
    ----------
    league:
        HockeyTech league code, for example ``"ahl"``, ``"ohl"``, ``"whl"``, or
        ``"qmjhl"``.

    Returns
    -------
    dict[str, callable]
        Keys are the public function names (e.g. ``"ahl_schedule"``). The AHL, OHL, QMJHL and ECHL get five shot tables
        on top of the thirteen every league has.
    """
    from sportsdataverse.hockeytech._leagues import LEAGUES  # lazy to avoid circulars

    cfg = LEAGUES[league]
    lg = league  # captured in closures

    _season_id, _most_recent_season, _sid = _season_readers(lg, cfg)
    _schedule, _pbp = _game_feeds(lg, cfg, _sid)

    return {
        f"{lg}_season_id": _season_id,
        f"most_recent_{lg}_season": _most_recent_season,
        f"{lg}_schedule": _schedule,
        f"{lg}_pbp": _pbp,
        **_team_feeds(lg, cfg, _sid),
        **_player_feeds(lg, cfg, _sid),
        **_derived_game_readers(lg, cfg, _pbp),
        **_shot_tables(lg, cfg.name),
    }
