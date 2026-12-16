"""Loader for the Baseball Savant leaderboard archive (the 36 ``mlb_savant_<board>`` release tags).

Hand-written: 36 tags share one layout, so one loader takes the board's name. The releases are built by
baseballr-data's stage 07 from the ``mlb_statcast_leaderboard_<board>`` wrappers.
"""

from __future__ import annotations

from typing import Any

import polars as pl

from sportsdataverse._codegen_runtime import SeasonNotFoundError, _as_season_list, _read_release_parquet, cli_warn
from sportsdataverse.config import SDVRELEASES

__all__ = ["MLB_SAVANT_BOARDS", "load_mlb_savant_leaderboard"]

#: Board name -> first published season. The name is also the ``mlb_statcast_leaderboard_<board>`` wrapper's.
MLB_SAVANT_BOARDS: dict[str, int] = {
    "active_spin": 2017,
    "arm_angles": 2020,
    "arm_strength": 2020,
    "baserunning": 2016,
    "baserunning_run_value": 2016,
    "basestealing_run_value": 2016,
    "bat_tracking": 2023,
    "batted_ball": 2015,
    "catch_probability": 2016,
    "catcher_blocking": 2018,
    "catcher_framing": 2018,
    "catcher_stance": 2020,
    "catcher_throwing": 2016,
    "exit_velocity_barrels": 2015,
    "expected_stats": 2015,
    "fielding_run_value": 2016,
    "home_runs": 2019,
    "outfield_directional_oaa": 2016,
    "outfield_jump": 2016,
    "outs_above_average": 2016,
    "park_factors": 2015,
    "percentile_rankings": 2015,
    "pitch_arsenal_stats": 2019,
    "pitch_arsenals": 2008,
    "pitch_movement": 2017,
    "pitch_tempo": 2010,
    "pitcher_running_game": 2016,
    "poptime": 2015,
    "running_splits": 2015,
    "spin_direction": 2020,
    "sprint_speed": 2015,
    "swing_path": 2023,
    "swing_take": 2008,
    "swing_timing": 2023,
    "timer_infractions": 2023,
    "year_to_year": 2017,
}


def load_mlb_savant_leaderboard(board: str, seasons: int | list[int] | range, return_as_pandas: bool = False) -> Any:
    """Load one Baseball Savant leaderboard from its ``mlb_savant_<board>`` release, one file per season.

    The archived counterpart of the live ``mlb_statcast_leaderboard_<board>`` wrappers: every season a
    board offers, as Savant served it on the capture date the release notes give. Savant's own columns
    follow ``season`` and ``variant`` (the player type, position or metric view; most boards with
    one view call it ``all``). Filter to one ``variant`` before counting players.

    Five boards need care: ``outs_above_average`` has one variant per position beside ``all``, and some
    players appear only under a position; ``swing_take`` holds only the 300 players with the most pitches per variant and
    season; ``home_runs`` counts the postseason; ``year_to_year`` repeats each player's values for every
    season in every file, so read one season at a time; ``park_factors`` is a rolling 3-year window ending
    in the file's season.

    Args:
        board (str): A :data:`MLB_SAVANT_BOARDS` name, such as ``"expected_stats"`` or ``"catcher_framing"``.
        seasons (int | list[int] | range): Season or seasons to load. A season with no file (``year_to_year``
            has none for the newest season) is skipped with a warning.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: ``season``, ``variant`` and the board's columns; seasons are unioned, and a column
            Savant added later is null before it. Player and team ids are Int64. Without any published
            season asked for, an empty frame with no columns.

    Raises:
        ValueError: If ``board`` is not one of :data:`MLB_SAVANT_BOARDS` (before any request).
        SeasonNotFoundError: If a season is before the board's first.

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_savant_leaderboard
            df = load_mlb_savant_leaderboard("expected_stats", seasons=[2025, 2026])
            batters = df.filter(df["variant"] == "batter")

    See Also:
        * ``mlb_statcast_leaderboard_expected_stats`` and its siblings -- the live boards
        * `baseballr <https://billpetti.github.io/baseballr/>`_ -- the R baseball package
    """
    if board not in MLB_SAVANT_BOARDS:
        raise ValueError(
            f"load_mlb_savant_leaderboard: unknown board {board!r} -- known boards: {', '.join(MLB_SAVANT_BOARDS)}"
        )
    wanted, first = [int(s) for s in _as_season_list(seasons)], MLB_SAVANT_BOARDS[board]
    if wanted and min(wanted) < first:
        raise SeasonNotFoundError(f"{board} starts in {first}")
    tag = f"mlb_savant_{board}"
    read = {s: _read_release_parquet(f"{SDVRELEASES}{tag}/{tag}_{s}.parquet") for s in wanted}
    missing = [s for s, frame in read.items() if frame is None]
    if missing:
        cli_warn(f"load_mlb_savant_leaderboard({board}): no data for season(s) {missing} (skipped)")
    frames = [frame for frame in read.values() if frame is not None]
    out = pl.concat(frames, how="diagonal") if frames else pl.DataFrame()
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
