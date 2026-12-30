"""Loader for the Baseball Savant leaderboard archive (the 36 ``mlb_savant_<board>`` release tags),
and two tables made from releases: the team id map and the spin direction comparison.

Hand-written: 36 tags share one layout, so one loader takes the board's name. The releases are built by
baseballr-data's stage 07 from the ``mlb_statcast_leaderboard_<board>`` wrappers.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import (
    SeasonNotFoundError,
    _as_pandas,
    _as_season_list,
    _read_release_parquet,
    cli_warn,
)
from sportsdataverse.config import SDVRELEASES
from sportsdataverse.mlb.mlb_loaders import load_mlb_lahman_teams

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "MLB_SAVANT_BOARDS",
    "load_mlb_savant_leaderboard",
    "load_mlb_team_ids",
    "mlb_spin_direction_comparison",
]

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
    for year, frame in read.items():
        if (
            frame is not None
            and frame.height
            and "season" in frame.columns
            and (frame["season"].cast(pl.Float64) != year).fill_null(True).any()
        ):
            raise ValueError(f"MLB Savant {board} contains rows outside the requested {year} partition")
    missing = [s for s, frame in read.items() if frame is None]
    if missing:
        cli_warn(f"load_mlb_savant_leaderboard({board}): no data for season(s) {missing} (skipped)")
    frames = [frame for frame in read.values() if frame is not None]
    out = pl.concat(frames, how="diagonal") if frames else pl.DataFrame()
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


# Lahman franchise -> (MLB Stats API id, ESPN id) of the club it is today. Franchises that folded have neither.
_FRANCHISE_IDS: dict[str, tuple[int, int]] = {
    "ANA": (108, 3),
    "ARI": (109, 29),
    "ATL": (144, 15),
    "BAL": (110, 1),
    "BOS": (111, 2),
    "CHC": (112, 16),
    "CHW": (145, 4),
    "CIN": (113, 17),
    "CLE": (114, 5),
    "COL": (115, 27),
    "DET": (116, 6),
    "FLA": (146, 28),
    "HOU": (117, 18),
    "KCR": (118, 7),
    "LAD": (119, 19),
    "MIL": (158, 8),
    "MIN": (142, 9),
    "NYM": (121, 21),
    "NYY": (147, 10),
    "OAK": (133, 11),
    "PHI": (143, 22),
    "PIT": (134, 23),
    "SDP": (135, 25),
    "SEA": (136, 12),
    "SFG": (137, 26),
    "STL": (138, 24),
    "TBD": (139, 30),
    "TEX": (140, 13),
    "TOR": (141, 14),
    "WSN": (120, 20),
}


def load_mlb_team_ids(
    seasons: int | list[int] | range | None = None, league: str | None = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Load every major league team's id in each source, one row per team and season since 1871.

    Built from the Lahman Baseball Database's teams table (``load_mlb_lahman_teams``), so ``year_id`` and
    ``team_id`` join onto any ``load_mlb_lahman_*`` table and ``team_id_retro`` onto Retrosheet's.
    ``mlb_team_id`` and ``espn_team_id`` belong to the club the franchise is today: the 1957 Brooklyn
    Dodgers carry the Los Angeles Dodgers' ids. They are null for a franchise that folded.

    Data by SABR and Sean Lahman, CC BY-SA 3.0: credit SABR, and anything adapted from it keeps that license.

    Args:
        seasons (int | list[int] | range): Season or seasons to keep. All of them when left out.
        league (str): League to keep, as Lahman writes it: ``"AL"``, ``"NL"``, or an older or Negro League such
            as ``"FL"`` or ``"NNL"``. All of them when left out.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per team and season; no rows when nothing matches.

        | col_name | type | description |
        |:---|:---|:---|
        | year_id | Int64 | Season |
        | lg_id | Utf8 | League |
        | team_id | Utf8 | Lahman team id that season |
        | franch_id | Utf8 | Lahman franchise id, the same through moves and renames |
        | name | Utf8 | Team name that season |
        | team_id_br | Utf8 | Team id Baseball-Reference uses |
        | team_id_retro | Utf8 | Team id Retrosheet uses |
        | mlb_team_id | Int64 | MLB Stats API and Statcast id of the club the franchise is today |
        | espn_team_id | Int64 | ESPN id of the club the franchise is today |

    Example:
        Quick start::

            from sportsdataverse.mlb import load_mlb_team_ids
            load_mlb_team_ids(2025)

        One franchise through its moves::

            ids = load_mlb_team_ids()
            ids.filter(ids["franch_id"] == "OAK")

    See Also:
        * ``load_mlb_lahman_teams`` -- the full table, with each team's record and totals
        * ``load_mlb_team_aliases`` -- CBS, Fox, MLB and Yahoo ids and names by ESPN id, Negro League clubs included
        * `Lahman Baseball Database <https://sabr.org/lahman-database/>`_ -- the source
    """
    teams = load_mlb_lahman_teams()
    out = teams.select(
        "year_id",
        "lg_id",
        "team_id",
        "franch_id",
        "name",
        "team_id_br",
        "team_id_retro",
        *(
            pl.col("franch_id")
            .replace_strict({k: v[i] for k, v in _FRANCHISE_IDS.items()}, default=None, return_dtype=pl.Int64)
            .alias(name)
            for i, name in enumerate(("mlb_team_id", "espn_team_id"))
        ),
    )
    if seasons is not None:
        out = out.filter(pl.col("year_id").is_in([int(s) for s in _as_season_list(seasons)]))
    if league is not None:
        out = out.filter(pl.col("lg_id") == league.upper())
    return _as_pandas(out) if return_as_pandas else out


_SPIN_PITCHES = {
    "FF": "4-Seam Fastball",
    "SI": "Sinker",
    "FC": "Cutter",
    "SL": "Slider",
    "ST": "Sweeper",
    "SV": "Slurve",
    "CU": "Curveball",
    "CH": "Changeup",
    "FS": "Split-Finger",
}


_SPIN_BOARD_SCHEMA: dict[str, type[pl.DataType]] = {
    "player_id": pl.Int64,
    "last_name, first_name": pl.Utf8,
    "pitch_hand": pl.Utf8,
    "api_pitch_type": pl.Utf8,
    "n_pitches": pl.Int64,
    "release_speed": pl.Float64,
    "spin_rate": pl.Int64,
    "movement_inches": pl.Float64,
    "active_spin": pl.Float64,
    "hawkeye_measured": pl.Float64,
    "movement_inferred": pl.Float64,
}


def _spin_pitch(pitch: str) -> str:
    """The Savant code for a pitch given as its code or its name."""
    by_name = {name.lower(): code for code, name in _SPIN_PITCHES.items()}
    code = by_name.get(pitch.strip().lower(), pitch.strip().upper())
    if code not in _SPIN_PITCHES:
        known = ", ".join(f"{c} ({n})" for c, n in _SPIN_PITCHES.items())
        raise ValueError(f"mlb_spin_direction_comparison: unknown pitch {pitch!r} -- known pitches: {known}")
    return code


def _wrapped_degrees(diff: pl.Expr) -> pl.Expr:
    """An angle between two directions as the short way round, -180 up to 180."""
    return (diff + 180) % 360 - 180


def _spin_season(board: pl.DataFrame, season: int) -> pl.DataFrame:
    """Keep one season of a spin direction board, by its ``season`` column or else the live board's ``year``."""
    for column in ("season", "year"):
        if column in board.columns:
            return board.filter(pl.col(column).cast(pl.Int64, strict=False) == season)
    return board


def _spin_pairs(board: pl.DataFrame, code_a: str, code_b: str, min_pitches: int, pitcher_view: bool) -> pl.DataFrame:
    """The spin direction leaderboard's two pitches side by side, one row per pitcher who throws both."""
    # Savant counts degrees counterclockwise from 6 o'clock: 180 minus them is the clock it prints beside them.
    sign = 1 if pitcher_view else -1
    pitches = board.filter(pl.col("n_pitches") >= min_pitches).select(
        "player_id",
        pl.col("last_name, first_name").alias("player_name"),
        "pitch_hand",
        "api_pitch_type",
        "n_pitches",
        "release_speed",
        "spin_rate",
        "movement_inches",
        "active_spin",
        ((180 - pl.col("hawkeye_measured")) * sign % 360).alias("measured_direction"),
        ((180 - pl.col("movement_inferred")) * sign % 360).alias("inferred_direction"),
    )
    values = pitches.columns[4:]
    first, second = (
        pitches.filter(pl.col("api_pitch_type") == code).rename({c: f"{c}_{end}" for c in values})
        for code, end in ((code_a, "a"), (code_b, "b"))
    )
    return (
        first.join(second.select("player_id", *(f"{c}_b" for c in values)), on="player_id", how="inner")
        .select(
            "player_id",
            "player_name",
            "pitch_hand",
            pl.lit(code_a).alias("pitch_a"),
            pl.lit(code_b).alias("pitch_b"),
            *(f"{c}_{end}" for c in values for end in "ab"),
            *(
                _wrapped_degrees(pl.col(f"{kind}_direction_b") - pl.col(f"{kind}_direction_a")).alias(f"{kind}_diff")
                for kind in ("measured", "inferred")
            ),
        )
        .sort(pl.col("measured_diff").abs(), "player_id")
    )


def mlb_spin_direction_comparison(
    season: int,
    pitch_a: str = "FF",
    pitch_b: str = "CH",
    *,
    min_pitches: int = 100,
    pitcher_view: bool = True,
    board: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Compare the spin direction of two pitches for every pitcher who throws both.

    A pair whose spin leaves the hand in the same or the opposite direction, then moves apart, is hard to tell
    apart. Each direction is given twice: as measured by Hawk-Eye at release, and as inferred from the
    pitch's movement. Directions are degrees clockwise from 12 o'clock on a clock face (30 degrees is 1:00), and each
    difference is ``pitch_b`` minus ``pitch_a`` the short way round, so 180 is a mirrored pair.

    Built from Savant's spin direction leaderboard (``load_mlb_savant_leaderboard("spin_direction")``, 2020 on),
    which lists a pitch only when the pitcher threw it often enough to qualify (324 times at least in 2026).

    Args:
        season (int): Season, 2020 or later.
        pitch_a (str): First pitch, as a Savant code (``"FF"``) or name (``"4-Seam Fastball"``).
        pitch_b (str): Second pitch. It must differ from ``pitch_a``.
        min_pitches (int): Fewest times a pitcher must have thrown each of the two. Below the leaderboard's own
            minimum it changes nothing.
        pitcher_view (bool): True (default) gives directions as the pitcher sees them, False as the batter
            does, which mirrors them left to right.
        board (pl.DataFrame): A spin direction leaderboard to use in place of the archived one, such as
            ``mlb_statcast_leaderboard_spin_direction()`` returns. Only the rows of ``season`` are used.
        return_as_pandas (bool): If True, returns a pandas dataframe. If False, returns a polars dataframe.

    Returns:
        pl.DataFrame: One row per pitcher, the closest measured directions first.

        | col_name | type | description |
        |:---|:---|:---|
        | season | Int64 | Season |
        | player_id | Int64 | Pitcher's MLB id |
        | player_name | Utf8 | Pitcher, last name first |
        | pitch_hand | Utf8 | Throwing hand, R or L |
        | pitch_a | Utf8 | First pitch's Savant code |
        | pitch_b | Utf8 | Second pitch's Savant code |
        | n_pitches_a | Int64 | Times the first pitch was thrown |
        | n_pitches_b | Int64 | Times the second pitch was thrown |
        | release_speed_a | Float64 | First pitch's average speed, mph |
        | release_speed_b | Float64 | Second pitch's average speed, mph |
        | spin_rate_a | Int64 | First pitch's average spin, rpm |
        | spin_rate_b | Int64 | Second pitch's average spin, rpm |
        | movement_inches_a | Float64 | First pitch's average movement, inches |
        | movement_inches_b | Float64 | Second pitch's average movement, inches |
        | active_spin_a | Float64 | Share of the first pitch's spin that makes it move, 0 to 1 |
        | active_spin_b | Float64 | Share of the second pitch's spin that makes it move, 0 to 1 |
        | measured_direction_a | Float64 | First pitch's spin direction measured at release, degrees |
        | measured_direction_b | Float64 | Second pitch's spin direction measured at release, degrees |
        | inferred_direction_a | Float64 | First pitch's spin direction inferred from its movement, degrees |
        | inferred_direction_b | Float64 | Second pitch's spin direction inferred from its movement, degrees |
        | measured_diff | Float64 | Second pitch's measured direction minus the first's, degrees, the short way round: from -180 up to, not including, 180 |
        | inferred_diff | Float64 | Second pitch's inferred direction minus the first's, degrees, the short way round: from -180 up to, not including, 180 |

    Raises:
        ValueError: An unknown pitch, or the same pitch twice (before any request).
        SeasonNotFoundError: The season is before 2020.

    Example:
        Quick start::

            from sportsdataverse.mlb import mlb_spin_direction_comparison
            mlb_spin_direction_comparison(2026)

        Mirrored fastballs and curveballs::

            pairs = mlb_spin_direction_comparison(2026, "FF", "CU")
            pairs.filter(pairs["measured_diff"].abs() > 165)

    See Also:
        * ``load_mlb_savant_leaderboard`` -- the leaderboard this is built from
        * `Savant's comparison page <https://baseballsavant.mlb.com/leaderboard/spin-direction-comparison>`_
    """
    code_a, code_b = _spin_pitch(pitch_a), _spin_pitch(pitch_b)
    if code_a == code_b:
        raise ValueError(f"mlb_spin_direction_comparison: pitch_a and pitch_b are both {code_a}")
    first = MLB_SAVANT_BOARDS["spin_direction"]
    if season < first:
        raise SeasonNotFoundError(f"spin_direction starts in {first}")
    if board is None:
        board = load_mlb_savant_leaderboard("spin_direction", season)
    if board.is_empty():
        board = pl.DataFrame(schema=_SPIN_BOARD_SCHEMA)
    board = _spin_season(board, season)

    out = _spin_pairs(board, code_a, code_b, min_pitches, pitcher_view)
    out = out.select(pl.lit(season, dtype=pl.Int64).alias("season"), pl.all())
    return _as_pandas(out) if return_as_pandas else out
