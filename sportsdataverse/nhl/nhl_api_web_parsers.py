"""sportsdataverse.nhl.nhl_api_web_parsers — polars parsers for the modern
NHL game-feed API at ``api-web.nhle.com/v1/``.

**Documentation**:

* NHL api-web parser deep-dive: https://py.sportsdataverse.org/docs/nhl/api-web
* Parsers overview: https://py.sportsdataverse.org/docs/parsers/
* Reusable patterns: https://py.sportsdataverse.org/docs/architecture/building-blocks

Each ``nhl_*`` wrapper in :mod:`sportsdataverse.nhl.nhl_api_web` ships
a different payload shape — game-center deep dives carry per-team player
arrays, schedules nest day → games, leaderboards key by stat-category, and
the right-rail endpoint exposes 8+ independent sub-frames. This module
mirrors the design of :mod:`sportsdataverse._common_espn_parsers`:

* Every parser returns ``polars.DataFrame`` by default; pass
  ``return_as_pandas=True`` for pandas.
* Empty / malformed payloads return a zero-row frame instead of raising.
  A row list whose rows are not objects (an upstream schema change) also
  gives zero rows, and warns :class:`~sportsdataverse.errors.SchemaDriftWarning`
  naming the payload path, so drift never reads as "no data".
* Output columns are snake-cased via
  :func:`sportsdataverse.dl_utils.underscore`.
* List-valued cells are stringified so polars accepts the frame.

Parsers fall into three groups:

1. **Game-center**:  :func:`parse_nhl_web_pbp`,
   :func:`parse_nhl_web_boxscore`, :func:`parse_nhl_web_landing`,
   :func:`parse_nhl_web_right_rail` (dispatcher returning 6 sub-frames).
2. **Schedule / score**: :func:`parse_nhl_web_schedule`,
   :func:`parse_nhl_web_score`, :func:`parse_nhl_web_scoreboard`,
   :func:`parse_nhl_web_club_schedule`.
3. **Team / player / standings / leaders / draft**:
   :func:`parse_nhl_web_standings`, :func:`parse_nhl_web_standings_season`,
   :func:`parse_nhl_web_club_stats` (dispatcher returning skaters +
   goalies), :func:`parse_nhl_web_roster` (merges 3 position groups),
   :func:`parse_nhl_web_player_landing`,
   :func:`parse_nhl_web_player_game_log`, :func:`parse_nhl_web_leaders`,
   :func:`parse_nhl_web_draft_picks`.
4. **Playoffs / odds / replay / broadcast lookups**:
   :func:`parse_nhl_web_playoff_bracket`, :func:`parse_nhl_web_playoff_carousel`,
   :func:`parse_nhl_web_partner_game_odds`, :func:`parse_nhl_web_ppt_replay`,
   :func:`parse_nhl_web_team_prospects`, :func:`parse_nhl_web_tv_schedule`,
   :func:`parse_nhl_web_flat` (postal lookup, location, smart links, where to watch).
"""

from __future__ import annotations

import re
from collections.abc import Callable as _Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _cast_id_columns, _pandas_ids, _str_or_null
from sportsdataverse._parser_common import _FROM_PANDAS_ERRORS, _as_dict, _empty_frame, _json_normalize, _snake_columns
from sportsdataverse.errors import _SHAPE_ERRORS, _object_rows, _warn_schema_drift

# ---------------------------------------------------------------------------
# Helpers (mirror _common_espn_parsers / mlb_api_parsers conventions)
# ---------------------------------------------------------------------------


def _to_output(df: pd.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    try:
        out = _cast_id_columns(pl.from_pandas(df), "NHL api-web parser")
    except _FROM_PANDAS_ERRORS:
        # A mixed-type object column (e.g. ints and strings) fails the Arrow conversion:
        # stringify the object columns rather than lose the frame.
        df2 = df.copy()
        for col in [c for c in df2.columns if df2[c].dtype == "object"]:
            df2[col] = df2[col].map(_str_or_null)  # a missing cell stays null, never "nan"
        out = _cast_id_columns(pl.from_pandas(df2), "NHL api-web parser")
    # R986-1: the pandas frame carries the same ids, as pandas' nullable Int64 (never float64 / object)
    return _pandas_ids(out, df) if return_as_pandas else out


def _flatten_rows(items: object, return_as_pandas: bool, where: str) -> pl.DataFrame | pd.DataFrame:
    """``pd.json_normalize`` a list of dicts → tidy frame. Zero-row frame
    on empty input. Stringifies list-valued cells for polars ingestion.

    ``where`` names the parser and payload path in the :class:`SchemaDriftWarning`
    raised when the list holds something other than objects (A-L60).
    """
    if not isinstance(items, list):
        return _empty_frame(return_as_pandas)
    items = [item for item in items if item not in (None, {})]  # an empty object carries no row
    if not items:
        return _empty_frame(return_as_pandas)
    try:
        df = _json_normalize(_object_rows(items), sep="_")
    except _SHAPE_ERRORS as exc:
        _warn_schema_drift(where, exc)
        return _empty_frame(return_as_pandas)
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


def _single_row(payload_dict: object, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """Flatten a dict to a single-row frame; zero-row on empty/non-dict or an error envelope."""
    payload_dict = _as_dict(payload_dict)
    if not payload_dict:
        return _empty_frame(return_as_pandas)
    df = _json_normalize(payload_dict, sep="_")
    for col in df.columns:
        if df[col].apply(lambda v: isinstance(v, list)).any():
            df[col] = df[col].apply(lambda v: str(v) if isinstance(v, list) else v)
    df = _snake_columns(df)
    return _to_output(df, return_as_pandas)


# ---------------------------------------------------------------------------
# 1. Game-center
# ---------------------------------------------------------------------------


def parse_nhl_web_pbp(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_web_pbp()`` into one row per play.

    Walks ``payload["plays"]`` (~330 plays per game) and flattens each
    play's nested ``periodDescriptor`` / ``details`` sub-dicts. The PBP
    feed identifies plays by ``eventId`` + ``sortOrder`` and keys event
    types via ``typeCode`` / ``typeDescKey``. Keep provider order even
    when shootout attempts share a clock. A goal in the shootout has
    its own event ID and a period type of ``SO``.

    Args:
        payload: What ``nhl_web_pbp()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_web_pbp
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_pbp

            df = parse_nhl_web_pbp(nhl_web_pbp(game_id=2024020001, return_parsed=False))
            print(df.shape)
    """
    plays = _as_dict(payload).get("plays")
    return _flatten_rows(plays, return_as_pandas, where="parse_nhl_web_pbp: plays")


_UNSPACED_INITIAL = re.compile(r"^(\S+\.)(\S+)$")


def _space_initial(name: object) -> object:
    """``"J.Kulich"`` -> ``"J. Kulich"``; a name holding any space (``"J.T. Compher"``) is left as is."""
    return _UNSPACED_INITIAL.sub(r"\1 \2", name) if isinstance(name, str) else name


def parse_nhl_web_boxscore(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_boxscore()`` into one row per (team x player).

    Boxscore ships ``playerByGameStats: {awayTeam: {forwards, defense,
    goalies}, homeTeam: {forwards, defense, goalies}}``. This parser
    walks all six (team x position-group) buckets and tags each row
    with ``home_away`` ("home" / "away") and ``position_group``
    ("forwards" / "defense" / "goalies") so the output is one tidy
    long-form frame.

    The feed writes some players' names with no space after the initial
    (``"J.Kulich"``); a ``name_*`` value with no space anywhere and a period
    before its last part is rewritten to the ``"J. Kulich"`` form the rest of
    the feed uses. A name that already holds a space (``"J.T. Compher"``) is
    never touched.

    Args:
        payload: What ``nhl_boxscore()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_boxscore
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_boxscore

            df = parse_nhl_web_boxscore(nhl_boxscore(game_id=2024020001, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    by_team = payload.get("playerByGameStats") or {}
    rows: list[dict] = []
    for side in ("awayTeam", "homeTeam"):
        team_block = by_team.get(side) or {}
        ha = "away" if side == "awayTeam" else "home"
        for pos_group in ("forwards", "defense", "goalies"):
            for player in team_block.get(pos_group) or []:
                row: dict[str, object] = {"home_away": ha, "position_group": pos_group}
                row.update((player or {}).items())
                if "name" in row and isinstance(row["name"], dict):
                    row["name"] = {lang: _space_initial(n) for lang, n in row["name"].items()}
                rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_boxscore: rows")


def parse_nhl_web_landing(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_landing()`` into a single-row game profile.

    The landing endpoint ships the game header (id, date, venue, teams,
    periodDescriptor, gameState, clock, plus a ``summary`` sub-dict with
    scoring / threeStars / penalties — those are stringified to keep the
    output one row per call).

    Args:
        payload: What ``nhl_landing()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_landing
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_landing

            df = parse_nhl_web_landing(nhl_landing(game_id=2024020001, return_parsed=False))
            print(df.shape)
    """
    return _single_row(payload, return_as_pandas)


def parse_nhl_web_right_rail(
    payload: dict,
    section: str | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame | dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse ``nhl_right_rail()`` — dispatcher with 6 sub-frames.

    The right-rail endpoint ships game-context sub-frames typically
    rendered alongside the box-score on NHL.com:

    * ``season_series``    — list of head-to-head games (~7 rows)
    * ``shots_by_period``  — per-period shot totals (3 rows)
    * ``team_game_stats``  — per-category team-vs-team stat comparison
                             (~10 rows; one row per category)
    * ``game_info``        — single-row game-info dict (referees,
                             linesmen, awayTeam, homeTeam fields)
    * ``linescore_by_period`` — per-period score breakdown
    * ``season_series_wins`` — single-row aggregate of series wins

    With ``section=None`` (default), returns a dict of all 6 sub-frames
    keyed by section name. With ``section="<name>"``, returns just that
    one frame.
    """
    sub_parsers = {
        "season_series": lambda p: _flatten_rows(
            p.get("seasonSeries"), return_as_pandas, where="parse_nhl_web_right_rail: seasonSeries"
        ),
        "shots_by_period": lambda p: _flatten_rows(
            p.get("shotsByPeriod"), return_as_pandas, where="parse_nhl_web_right_rail: shotsByPeriod"
        ),
        "team_game_stats": lambda p: _flatten_rows(
            p.get("teamGameStats"), return_as_pandas, where="parse_nhl_web_right_rail: teamGameStats"
        ),
        "game_info": lambda p: _single_row(p.get("gameInfo"), return_as_pandas),
        "linescore_by_period": lambda p: _flatten_rows(
            ((p.get("linescore") or {}).get("byPeriod")),
            return_as_pandas,
            where="parse_nhl_web_right_rail: linescore.byPeriod",
        ),
        "season_series_wins": lambda p: _single_row(p.get("seasonSeriesWins"), return_as_pandas),
    }
    payload = payload if isinstance(payload, dict) else {}
    if section is not None:
        if section not in sub_parsers:
            raise ValueError(
                f"Unknown right_rail section {section!r}. "
                f"Choose one of {sorted(sub_parsers)} or pass "
                f"section=None for the full dict.",
            )
        return sub_parsers[section](payload)
    return {name: fn(payload) for name, fn in sub_parsers.items()}


# ---------------------------------------------------------------------------
# 2. Schedule / score / scoreboard
# ---------------------------------------------------------------------------


def parse_nhl_web_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_web_schedule()`` into one row per scheduled game.

    Input: ``{gameWeek: [{date, dayAbbrev, numberOfGames, games: [...]},
    ...], ...}``. Walks every ``gameWeek[].games[]`` and prefixes the
    day's ``date`` onto each game row.

    Args:
        payload: What ``nhl_web_schedule()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_web_schedule
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_schedule

            df = parse_nhl_web_schedule(nhl_web_schedule(return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    week = payload.get("gameWeek") or []
    rows: list[dict[str, object]] = []
    for day in week:
        date_str = (day or {}).get("date")
        for game in day.get("games") or []:
            row = {"schedule_date": date_str}
            row.update((game or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_schedule: rows")


def parse_nhl_web_score(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_score()`` into one row per game for the date.

    Shape: ``{currentDate, games: [...], gameWeek: [...]}``.
    Returns the ``games`` array flattened.

    Args:
        payload: What ``nhl_score()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_score
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_score

            df = parse_nhl_web_score(nhl_score(return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(_as_dict(payload).get("games"), return_as_pandas, where="parse_nhl_web_score: games")


def parse_nhl_web_scoreboard(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_scoreboard()`` into one row per game across days.

    Shape: ``{focusedDate, gamesByDate: [{date, games: [...]}, ...]}``.
    Walks every ``gamesByDate[].games[]`` and prefixes the day's
    ``date`` as ``scoreboard_date``.

    Args:
        payload: What ``nhl_scoreboard()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_scoreboard
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_scoreboard

            df = parse_nhl_web_scoreboard(nhl_scoreboard(date="2024-03-01", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    by_date = payload.get("gamesByDate") or []
    rows: list[dict[str, object]] = []
    for day in by_date:
        date_str = (day or {}).get("date")
        for game in day.get("games") or []:
            row = {"scoreboard_date": date_str}
            row.update((game or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_scoreboard: rows")


def parse_nhl_web_club_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_club_schedule_season()`` / ``_month`` / ``_week``
    into one row per game.

    All three club-schedule endpoints share the ``{games: [...]}``
    payload shape plus a few context fields (``currentSeason``,
    ``previousSeason``, ``clubTimezone``). The context fields are
    prefixed onto each row as ``club_*`` columns.

    Args:
        payload: What ``nhl_club_schedule_week()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_club_schedule_week
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_club_schedule

            df = parse_nhl_web_club_schedule(nhl_club_schedule_week(team="TOR", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    games = payload.get("games") or []
    ctx = {
        "club_previous_season": payload.get("previousSeason"),
        "club_current_season": payload.get("currentSeason"),
        "club_next_season": payload.get("nextSeason"),
        "club_timezone": payload.get("clubTimezone"),
    }
    rows: list[dict[str, object]] = []
    for game in games:
        row = dict(ctx)
        row.update((game or {}).items())
        rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_club_schedule: rows")


# ---------------------------------------------------------------------------
# 3. Standings
# ---------------------------------------------------------------------------


def parse_nhl_web_standings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_standings()`` into one row per team.

    Args:
        payload: What ``nhl_standings()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_standings
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_standings

            df = parse_nhl_web_standings(nhl_standings(return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(
        _as_dict(payload).get("standings"), return_as_pandas, where="parse_nhl_web_standings: standings"
    )


def parse_nhl_web_standings_season(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_standings_season()`` into one row per season.

    Args:
        payload: What ``nhl_standings_season()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_standings_season
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_standings_season

            df = parse_nhl_web_standings_season(nhl_standings_season(return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(
        _as_dict(payload).get("seasons"), return_as_pandas, where="parse_nhl_web_standings_season: seasons"
    )


# ---------------------------------------------------------------------------
# 4. Team / player surfaces
# ---------------------------------------------------------------------------


def parse_nhl_web_club_stats(
    payload: dict,
    section: str | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame | dict[str, pl.DataFrame | pd.DataFrame]:
    """Parse ``nhl_club_stats()`` — dispatcher with skaters + goalies.

    Returns a dict ``{skaters: <frame>, goalies: <frame>}`` by default,
    or a single frame when ``section="skaters"`` / ``"goalies"``.
    """
    if not isinstance(payload, dict):
        if section is not None:
            return _empty_frame(return_as_pandas)
        return {"skaters": _empty_frame(return_as_pandas), "goalies": _empty_frame(return_as_pandas)}
    sub_parsers = {
        "skaters": lambda: _flatten_rows(
            payload.get("skaters"), return_as_pandas, where="parse_nhl_web_club_stats: skaters"
        ),
        "goalies": lambda: _flatten_rows(
            payload.get("goalies"), return_as_pandas, where="parse_nhl_web_club_stats: goalies"
        ),
    }
    if section is not None:
        if section not in sub_parsers:
            raise ValueError(
                f"Unknown club_stats section {section!r}. Choose 'skaters' or 'goalies' or pass section=None.",
            )
        return sub_parsers[section]()
    return {name: fn() for name, fn in sub_parsers.items()}


def parse_nhl_web_roster(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_roster()`` into one row per player.

    Shape: ``{forwards: [...], defensemen: [...], goalies: [...]}``.
    Merges all three position groups with a ``position_group`` column
    so the output is one long-form frame instead of three.

    Args:
        payload: What ``nhl_roster()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_roster
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_roster

            df = parse_nhl_web_roster(nhl_roster(team="TOR", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    rows: list[dict[str, object]] = []
    for pos_group in ("forwards", "defensemen", "goalies"):
        for player in payload.get(pos_group) or []:
            row: dict[str, object] = {"position_group": pos_group}
            row.update((player or {}).items())
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_roster: rows")


def parse_nhl_web_player_landing(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_player_landing()`` into a single-row player
    profile. Nested ``featuredStats`` / ``careerTotals`` / ``last5Games``
    sub-frames are stringified — call them out separately if needed.

    Args:
        payload: What ``nhl_player_landing()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_player_landing
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_player_landing

            df = parse_nhl_web_player_landing(nhl_player_landing(player_id=8480801, return_parsed=False))
            print(df.shape)
    """
    return _single_row(payload, return_as_pandas)


def parse_nhl_web_player_game_log(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_player_game_log()`` into one row per game.

    Walks ``payload["gameLog"]`` (~76 games per season for a regular
    skater) and flattens.

    Args:
        payload: What ``nhl_player_game_log()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_player_game_log
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_player_game_log

            df = parse_nhl_web_player_game_log(nhl_player_game_log(player_id=8480801, return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(
        _as_dict(payload).get("gameLog"), return_as_pandas, where="parse_nhl_web_player_game_log: gameLog"
    )


# ---------------------------------------------------------------------------
# 5. Leaders + draft
# ---------------------------------------------------------------------------


def parse_nhl_web_leaders(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_skater_leaders()`` / ``nhl_goalie_leaders()``
    into one row per (category x player).

    The leaders payloads are keyed by stat category at the top level —
    e.g. ``{points: [<10 player rows>], goals: [<10 player rows>], ...}``
    for skaters; ``{wins: [...], savePctg: [...]}`` for goalies. This
    parser walks every top-level list-valued key, tags each row with
    the ``category`` it came from, and concatenates.

    Args:
        payload: What ``nhl_skater_leaders()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_skater_leaders
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_leaders

            df = parse_nhl_web_leaders(nhl_skater_leaders(return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    rows: list[dict[str, object]] = []
    for category, players in payload.items():
        if not isinstance(players, list):
            continue
        for player in players:
            if not isinstance(player, dict):
                continue
            row = {"category": category}
            row.update(player)
            rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_leaders: rows")


def parse_nhl_web_draft_picks(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_draft_picks()`` into one row per pick.

    Args:
        payload: What ``nhl_draft_picks()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_draft_picks
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_draft_picks

            df = parse_nhl_web_draft_picks(nhl_draft_picks(year=2024, return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(_as_dict(payload).get("picks"), return_as_pandas, where="parse_nhl_web_draft_picks: picks")


def parse_nhl_web_player_spotlight(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_player_spotlight()`` into one row per featured player.

    The ``/v1/player-spotlight`` endpoint returns a *bare top-level JSON
    array* of currently-spotlighted players, so this parser flattens it directly.

    Args:
        payload: What ``nhl_player_spotlight()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_player_spotlight
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_player_spotlight

            df = parse_nhl_web_player_spotlight(nhl_player_spotlight(return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, list):
        return _empty_frame(return_as_pandas)
    return _flatten_rows(payload, return_as_pandas, where="parse_nhl_web_player_spotlight: payload")


def parse_nhl_web_draft_rankings(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_draft_rankings()`` / ``_now()`` into one row per prospect.

    Input: ``{draftYear, categoryId, categoryKey, rankings: [...]}``. Each
    ``rankings[]`` row is flattened and prefixed with the draft-year / category
    context so a row carries both the prospect and which board it came from.

    Args:
        payload: What ``nhl_draft_rankings()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_draft_rankings
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_draft_rankings

            df = parse_nhl_web_draft_rankings(nhl_draft_rankings(year=2024, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    base = {
        "draft_year": payload.get("draftYear"),
        "category_id": payload.get("categoryId"),
        "category_key": payload.get("categoryKey"),
    }
    rows: list[dict[str, object]] = []
    for prospect in payload.get("rankings") or []:
        row = dict(base)
        row.update((prospect or {}).items())
        rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_draft_rankings: rows")


def parse_nhl_web_playoff_series(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_playoff_series()`` into one row per series game.

    Input: ``{round, seriesLetter, topSeedTeam, bottomSeedTeam, games: [...]}``.
    Emits one row per game prefixed with series context (round, series letter,
    top/bottom seed team ids + abbrevs).

    Args:
        payload: What ``nhl_playoff_series()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_playoff_series
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_playoff_series

            df = parse_nhl_web_playoff_series(nhl_playoff_series(season=2025, series_letter="a", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    top = payload.get("topSeedTeam") or {}
    bottom = payload.get("bottomSeedTeam") or {}
    base = {
        "round": payload.get("round"),
        "series_letter": payload.get("seriesLetter"),
        "top_seed_team_id": top.get("id"),
        "top_seed_team_abbrev": top.get("abbrev"),
        "bottom_seed_team_id": bottom.get("id"),
        "bottom_seed_team_abbrev": bottom.get("abbrev"),
    }
    rows: list[dict[str, object]] = []
    for game in payload.get("games") or []:
        row = dict(base)
        row.update((game or {}).items())
        rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_playoff_series: rows")


def parse_nhl_web_playoff_bracket(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_playoff_bracket()`` into one row per playoff series.

    Input: ``{bracketLogo, bracketLogoFr, series: [...]}`` (15 series for a
    complete bracket). Each series row is flattened, so the nested
    ``topSeedTeam`` / ``bottomSeedTeam`` dicts become ``top_seed_team_*`` /
    ``bottom_seed_team_*`` columns, as fastRhockey's ``series`` frame does.

    Args:
        payload: What ``nhl_playoff_bracket()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_playoff_bracket
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_playoff_bracket

            df = parse_nhl_web_playoff_bracket(nhl_playoff_bracket(year=2025, return_parsed=False))
            print(df.shape)
    """
    return _flatten_rows(
        _as_dict(payload).get("series"), return_as_pandas, where="parse_nhl_web_playoff_bracket: series"
    )


def parse_nhl_web_playoff_carousel(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_playoff_carousel()`` into one row per playoff series.

    Input: ``{seasonId, currentRound, rounds: [{roundNumber, roundLabel,
    roundAbbrev, series: [...]}, ...]}``. Walks every ``rounds[].series[]``
    and prefixes the season and the round's label / abbreviation onto each
    series row, so the frame is one tidy row per series instead of fastRhockey's
    one row per round with a nested ``series`` list.

    Args:
        payload: What ``nhl_playoff_carousel()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_playoff_carousel
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_playoff_carousel

            df = parse_nhl_web_playoff_carousel(nhl_playoff_carousel(season=2025, return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    base = {"seasonId": payload.get("seasonId"), "currentRound": payload.get("currentRound")}
    rows: list[dict[str, object]] = []
    rounds = payload.get("rounds")
    for rnd in rounds if isinstance(rounds, list) else []:
        if not isinstance(rnd, dict):
            continue
        ctx = {**base, "roundLabel": rnd.get("roundLabel"), "roundAbbrev": rnd.get("roundAbbrev")}
        series_list = rnd.get("series")
        if not isinstance(series_list, list):
            continue
        rows.extend(
            {**ctx, "roundNumber": rnd.get("roundNumber"), **series}
            for series in series_list
            if isinstance(series, dict)
        )
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_playoff_carousel: rows")


def parse_nhl_web_partner_game_odds(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_partner_game_odds()`` into one row per (game, team, odds line).

    Input: ``{currentOddsDate, lastUpdatedUTC, bettingPartner: {...}, games:
    [{gameId, gameType, startTimeUTC, homeTeam: {id, name, abbrev, logo,
    odds: [{description, value, qualifier}, ...]}, awayTeam: {...}}]}``.
    Each team's ``odds[]`` line becomes one row tagged ``home_away`` and
    prefixed with the game and betting-partner context. A team carrying no
    odds lines still gives one row (with null ``odds_*``), so no game drops out.

    Args:
        payload: What ``nhl_partner_game_odds()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_partner_game_odds
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_partner_game_odds

            df = parse_nhl_web_partner_game_odds(nhl_partner_game_odds(country_code="US", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    base = {
        "currentOddsDate": payload.get("currentOddsDate"),
        "lastUpdatedUTC": payload.get("lastUpdatedUTC"),
        "bettingPartner": payload.get("bettingPartner") or {},
    }
    rows: list[dict[str, object]] = []
    games = payload.get("games")
    for game in games if isinstance(games, list) else []:
        if not isinstance(game, dict):
            continue
        game_ctx = {
            **base,
            "gameId": game.get("gameId"),
            "gameType": game.get("gameType"),
            "startTimeUTC": game.get("startTimeUTC"),
        }
        for side, ha in (("homeTeam", "home"), ("awayTeam", "away")):
            team = game.get(side)
            if not isinstance(team, dict):
                continue
            team_info = {k: v for k, v in team.items() if k != "odds"}
            odds = team.get("odds")
            lines = [o for o in (odds if isinstance(odds, list) else []) if isinstance(o, dict)] or [{}]
            rows.extend(
                {
                    **game_ctx,
                    "home_away": ha,
                    "team": team_info,
                    "odds_description": line.get("description"),
                    "odds_value": line.get("value"),
                    "odds_qualifier": line.get("qualifier"),
                }
                for line in lines
            )
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_partner_game_odds: rows")


def parse_nhl_web_ppt_replay(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_ppt_replay()`` / ``nhl_ppt_replay_goal()`` into a single row.

    Input: the game header (``id``, ``gameDate``, ``awayTeam``, ``homeTeam``,
    ``gameState``, ``gameType``) plus, for a goal event, a ``goal`` dict
    (scorer, assists, score, highlight clips, ``pptReplayUrl`` sprite link,
    ``eventId``). The header ``id`` is emitted as ``game_id``; nested dicts
    flatten to ``away_team_*`` / ``home_team_*`` / ``goal_*`` columns and the
    ``goal_assists`` list is stringified. A non-goal event carries the header only.

    Args:
        payload: What ``nhl_ppt_replay()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_ppt_replay
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_ppt_replay

            df = parse_nhl_web_ppt_replay(nhl_ppt_replay(game_id=2025020500, event_number=261, return_parsed=False))
            print(df.shape)
    """
    data = _as_dict(payload)
    if not data:
        return _empty_frame(return_as_pandas)
    row = {"gameId": data.get("id")}
    row.update({k: v for k, v in data.items() if k != "id"})
    return _single_row(row, return_as_pandas)


def parse_nhl_web_team_prospects(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_team_prospects()`` into one row per prospect.

    Shape: ``{forwards: [...], defensemen: [...], goalies: [...]}``. Merges
    the three groups with a ``prospect_group`` column (the fastRhockey name),
    so the output is one long-form frame.

    Args:
        payload: What ``nhl_team_prospects()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_team_prospects
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_team_prospects

            df = parse_nhl_web_team_prospects(nhl_team_prospects(team="EDM", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    rows: list[dict[str, object]] = []
    for group in ("forwards", "defensemen", "goalies"):
        players = payload.get(group)
        if not isinstance(players, list):
            continue
        rows.extend({**player, "prospect_group": group} for player in players if isinstance(player, dict))
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_team_prospects: rows")


def parse_nhl_web_tv_schedule(payload: dict, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse ``nhl_tv_schedule()`` into one row per NHL Network broadcast.

    Input: ``{date, startDate, endDate, broadcasts: [...]}``. Each
    ``broadcasts[]`` row is flattened and prefixed with the requested day
    as ``schedule_date``.

    Args:
        payload: What ``nhl_tv_schedule()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_tv_schedule
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_tv_schedule

            df = parse_nhl_web_tv_schedule(nhl_tv_schedule(date="2025-04-01", return_parsed=False))
            print(df.shape)
    """
    if not isinstance(payload, dict):
        return _empty_frame(return_as_pandas)
    day = payload.get("date")
    rows: list[dict[str, object]] = []
    broadcasts = payload.get("broadcasts")
    for b in broadcasts if isinstance(broadcasts, list) else []:
        if not isinstance(b, dict):
            continue
        row = {"schedule_date": day}
        row.update(b)
        rows.append(row)
    return _flatten_rows(rows, return_as_pandas, where="parse_nhl_web_tv_schedule: rows")


def parse_nhl_web_flat(payload: object, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse a small api-web lookup payload as it stands.

    Used by ``nhl_postal_lookup()``, ``nhl_location()``, ``nhl_smartlinks()``
    and ``nhl_where_to_watch()``. A JSON object gives one row (nested dicts
    flatten to ``parent_child`` columns); a top-level JSON array gives one row
    per element (the postal lookup answers one entry per team holding local
    broadcast rights to the code). Anything else gives a zero-row frame.

    Args:
        payload: What ``nhl_location()`` answers with ``return_parsed=False``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.nhl import nhl_location
            from sportsdataverse.nhl.nhl_api_web_parsers import parse_nhl_web_flat

            df = parse_nhl_web_flat(nhl_location(return_parsed=False))
            print(df.shape)
    """
    if isinstance(payload, list):
        return _flatten_rows(payload, return_as_pandas, where="parse_nhl_web_flat: payload")
    return _single_row(payload, return_as_pandas)


# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------


# Maps an nhl_* wrapper name to its parser. Dispatchers
# (``parse_nhl_web_right_rail``, ``parse_nhl_web_club_stats``) return a
# dict by default — callers wanting a single frame pass section=.
_WebParser = _Callable[..., pl.DataFrame | pd.DataFrame | dict[str, pl.DataFrame | pd.DataFrame]]
NHL_API_WEB_ENDPOINT_PARSERS: dict[str, _WebParser] = {
    # Game-center
    "nhl_web_pbp": parse_nhl_web_pbp,
    "nhl_boxscore": parse_nhl_web_boxscore,
    "nhl_landing": parse_nhl_web_landing,
    "nhl_right_rail": parse_nhl_web_right_rail,
    # Schedule / score / scoreboard
    "nhl_web_schedule": parse_nhl_web_schedule,
    "nhl_score": parse_nhl_web_score,
    "nhl_scoreboard": parse_nhl_web_scoreboard,
    "nhl_schedule_calendar": parse_nhl_web_schedule,
    "nhl_club_schedule_season": parse_nhl_web_club_schedule,
    "nhl_club_schedule_month": parse_nhl_web_club_schedule,
    "nhl_club_schedule_week": parse_nhl_web_club_schedule,
    # Standings
    "nhl_standings": parse_nhl_web_standings,
    "nhl_standings_season": parse_nhl_web_standings_season,
    # Team / player
    "nhl_club_stats": parse_nhl_web_club_stats,
    "nhl_club_stats_season": parse_nhl_web_club_stats,
    "nhl_roster": parse_nhl_web_roster,
    "nhl_roster_season": parse_nhl_web_roster,
    "nhl_player_landing": parse_nhl_web_player_landing,
    "nhl_player_game_log": parse_nhl_web_player_game_log,
    # Leaders
    "nhl_skater_leaders": parse_nhl_web_leaders,
    "nhl_goalie_leaders": parse_nhl_web_leaders,
    # Draft
    "nhl_draft_picks": parse_nhl_web_draft_picks,
    "nhl_draft_picks_now": parse_nhl_web_draft_picks,
    "nhl_draft_tracker_picks_now": parse_nhl_web_draft_picks,
    "nhl_draft_rankings": parse_nhl_web_draft_rankings,
    "nhl_draft_rankings_now": parse_nhl_web_draft_rankings,
    "nhl_player_spotlight": parse_nhl_web_player_spotlight,
    "nhl_playoff_series": parse_nhl_web_playoff_series,
    "nhl_playoff_bracket": parse_nhl_web_playoff_bracket,
    "nhl_playoff_carousel": parse_nhl_web_playoff_carousel,
    # Odds / replay / prospects / broadcast lookups
    "nhl_partner_game_odds": parse_nhl_web_partner_game_odds,
    "nhl_ppt_replay": parse_nhl_web_ppt_replay,
    "nhl_ppt_replay_goal": parse_nhl_web_ppt_replay,
    "nhl_team_prospects": parse_nhl_web_team_prospects,
    "nhl_tv_schedule": parse_nhl_web_tv_schedule,
    "nhl_where_to_watch": parse_nhl_web_flat,
    "nhl_postal_lookup": parse_nhl_web_flat,
    "nhl_location": parse_nhl_web_flat,
    "nhl_smartlinks": parse_nhl_web_flat,
}


def parser_for_nhl_api_web(fn_name: str) -> _WebParser | None:
    """Return the registered parser for an ``nhl_*`` wrapper.

    Returns ``None`` for endpoints without a registered parser, since
    their payloads are too idiosyncratic for a useful generic fallback.
    Callers should null-check the result.

    Args:
        fn_name: The ``__name__`` of any ``nhl_*`` wrapper.

    Returns:
        Parser callable, or ``None`` if unregistered.
    """
    return NHL_API_WEB_ENDPOINT_PARSERS.get(fn_name)
