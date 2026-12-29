"""Shared grid config, value maps, spray/split helpers, and validation metrics for
the MLB hitting model spine (season-agnostic algorithm; per-season empirical
constants -- see ``CLAUDE.md`` / the T6.2 design doc).

Every model in ``sportsdataverse.mlb.mlb_expected_stats`` /
``mlb_swing_decision`` / ``mlb_expected_home_runs`` / ``mlb_batter_projection``
imports from this module rather than re-implementing the grid config, spray
angle, leakage-boundary split, or validation metrics.

Methodology references (cited, not copied):
  * Baseball Savant ``estimated_woba_using_speedangle`` -- EV+LA outcome estimate,
    reproduced here as a from-scratch binned empirical grid.
  * Bill Petti's spray-angle formula from Statcast ``hc_x``/``hc_y``.
  * Tango/Lichtman delta-method aging curve; Marcel the Monkey projection system.
"""

from __future__ import annotations

import warnings
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import polars as pl

from sportsdataverse._common.metrics import (
    brier_score as brier_score,
)
from sportsdataverse._common.metrics import (
    calibration_table as calibration_table,
)
from sportsdataverse._common.metrics import (
    mae as mae,
)
from sportsdataverse._common.metrics import (
    spearman_corr as spearman_corr,
)
from sportsdataverse.mlb.mlb_statcast_extra import mlb_statcast_search


@dataclass(frozen=True)
class GridConfig:
    """EV x LA x spray binning configuration for the hitting-spine grids.

    ``ev_width=6.0``, ``la_width=5.0``, ``min_n=10`` are FITTED, not seeded --
    ``tools/models/mlb_hitting/fit_grid.py`` swept EV width in {2,3,4,5,6,7,8},
    LA width in {2,3,4,5,6,7}, and ``min_n`` in {5,8,10,12,15,20,25} against
    the per-batted-ball Savant concurrent-validity oracle
    (``estimated_woba_using_speedangle`` / ``estimated_ba_using_speedangle``)
    on the committed ``statcast_sample_2024.parquet``. The seeded 2mph/2deg/
    min_n=25 combination only reached Spearman 0.805 (woba) / 0.838 (ba) --
    too many batted balls fell into cells with < 25 samples over a 3-week
    window, diluting the prediction to the launch-angle-marginal fallback.
    ``(6.0, 5.0, 10)`` was the coarsest/lowest-min_n combination that cleared
    the ``>= 0.95`` gate on both stats simultaneously: Spearman 0.9522 (woba,
    MAE 0.0757) / 0.9546 (ba, MAE 0.0599). See the sweep script for the full
    grid search output.
    """

    ev_width: float = 6.0
    ev_min: float = 20.0
    ev_max: float = 120.0
    la_width: float = 5.0
    la_min: float = -90.0
    la_max: float = 90.0
    spray_width: float = 5.0
    min_n: int = 10


GRID = GridConfig()

#: Per-cell value maps: {stat name -> the batted-ball column whose cell-mean
#: is that stat's prediction}. ``ba``/``slg`` use derived indicator columns
#: (``_hit``/``_total_bases``) added by ``mlb_expected_stats._add_value_columns``.
VALUE_MAPS: dict[str, str] = {"woba": "woba_value", "ba": "_hit", "slg": "_total_bases"}

HIT_EVENTS: set[str] = {"single", "double", "triple", "home_run"}
TOTAL_BASES: dict[str, int] = {"single": 1, "double": 2, "triple": 3, "home_run": 4}

#: ``description`` values that count as a swing decision (Task 2.1).
SWING_DESCRIPTIONS: set[str] = {
    "swinging_strike",
    "swinging_strike_blocked",
    "foul",
    "foul_tip",
    "hit_into_play",
    "foul_bunt",
    "missed_bunt",
}
#: ``description`` values that count as a take decision (Task 2.1).
TAKE_DESCRIPTIONS: set[str] = {"ball", "called_strike", "blocked_ball", "hit_by_pitch", "pitchout"}

#: Static Statcast team-abbreviation -> MLBAM ``team_id`` crosswalk (identity
#: reference data, not a fitted constant -- confirmed against the captured
#: ``park_factors_2024.parquet`` fixture's ``main_team_id`` column). Needed
#: because Savant's park-factors leaderboard keys on the numeric MLBAM team
#: id, not the ``home_team`` abbreviation ``mlb_statcast_search`` ships.
MLB_TEAM_ID_BY_ABBREV: dict[str, int] = {
    "LAA": 108,
    "AZ": 109,
    "BAL": 110,
    "BOS": 111,
    "CHC": 112,
    "CIN": 113,
    "CLE": 114,
    "COL": 115,
    "DET": 116,
    "HOU": 117,
    "KC": 118,
    "LAD": 119,
    "WSH": 120,
    "NYM": 121,
    "ATH": 133,
    "PIT": 134,
    "SD": 135,
    "SEA": 136,
    "SF": 137,
    "STL": 138,
    "TB": 139,
    "TEX": 140,
    "TOR": 141,
    "MIN": 142,
    "PHI": 143,
    "ATL": 144,
    "CWS": 145,
    "MIA": 146,
    "NYY": 147,
    "MIL": 158,
}


def spray_angle(hc_x: pl.Expr, hc_y: pl.Expr, stand: pl.Expr) -> pl.Expr:
    """Signed spray angle in degrees (+ = pull) from Statcast hit coordinates.

    ``atan2(hc_x - 125.42, 198.27 - hc_y) * 180/pi``; mirrored for left-handed
    batters so positive is always the pull side (Bill Petti's public formula).

    Args:
        hc_x: Statcast hit-coordinate x expression.
        hc_y: Statcast hit-coordinate y expression.
        stand: Batter handedness expression (``"L"``/``"R"``).

    Returns:
        A polars expression for the signed spray angle in degrees.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb.mlb_hitting_constants import spray_angle

            df = pl.DataFrame({"hc_x": [125.42], "hc_y": [98.27], "stand": ["R"]})
            df.with_columns(spray_angle(pl.col("hc_x"), pl.col("hc_y"), pl.col("stand")).alias("sa"))
    """
    raw = pl.arctan2(hc_x - 125.42, 198.27 - hc_y) * (180.0 / np.pi)
    return pl.when(stand == "L").then(-raw).otherwise(raw)


def as_of_seasons_split(player_seasons: pl.DataFrame, target_season: int) -> pl.DataFrame:
    """Leakage boundary: keep only seasons strictly before ``target_season``.

    Every backward-looking feature build (e.g. the Marcel projection in
    ``mlb_batter_projection``) must route its history through this helper so a
    projection for season *Y* never sees season *Y* (or later) data.

    Args:
        player_seasons: Frame with an integer ``season`` column.
        target_season: The season being projected/evaluated.

    Returns:
        The input frame filtered to ``season < target_season``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb.mlb_hitting_constants import as_of_seasons_split

            ps = pl.DataFrame({"batter": [1, 1, 1], "season": [2021, 2022, 2023]})
            as_of_seasons_split(ps, target_season=2023)
    """
    return player_seasons.filter(pl.col("season") < target_season)


def pull_statcast_season(
    season: int,
    *,
    puller: Callable[..., pl.DataFrame] | None = None,
    player_type: str = "batter",
) -> pl.DataFrame:
    """Whole-season Statcast pull via the shipped date-chunked search (shared with T6.1).

    The window is the whole calendar year, so the pull carries every Savant
    ``game_type``: spring training (``S``), exhibition (``E``), the All-Star
    Game (``A``), the regular season (``R``) and the postseason (``F``, ``D``,
    ``L``, ``W``). The pull keeps the ``game_type`` column, and every model
    builder selects its season type from it with :func:`filter_season_type`.
    Do not narrow the date window to get the regular season instead: March
    holds spring training and regular-season games side by side, and late
    September can hold the first wild-card games.

    Args:
        season: Four-digit season year.
        puller: Injectable date-range puller -- defaults to
            :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search`;
            pass ``mlb_statcast_search_minors`` to reuse this pipeline for the
            minors search route. The WBC route is not supported: see
            :func:`filter_season_type`.
        player_type: ``"batter"`` or ``"pitcher"`` (Savant's search parameter).

    Returns:
        A polars DataFrame of every pitch from Jan 1 to Dec 1 of ``season``,
        every game type included, with Savant's ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_hitting_constants import pull_statcast_season

            season_pitches = pull_statcast_season(2024)
    """
    puller = puller or mlb_statcast_search
    return puller(f"{season}-01-01", f"{season}-12-01", player_type=player_type)


#: Savant ``game_type`` codes in each season type the MLB model tables are built
#: for. ``regular`` is the regular season. ``postseason`` is the wild-card round
#: (``F``), the division series (``D``), the league championship series (``L``)
#: and the World Series (``W``). Spring training (``S``), exhibitions (``E``)
#: and the All-Star Game (``A``) belong to neither.
MLB_SEASON_TYPE_GAME_TYPES: dict[str, tuple[str, ...]] = {
    "regular": ("R",),
    "postseason": ("F", "D", "L", "W"),
}


def _with_batter_season(pitches: pl.DataFrame) -> pl.DataFrame:
    """Normalize batter IDs and prefer Savant's game year over a date-derived year."""
    from sportsdataverse._temporal import as_date

    pitches = pitches.with_columns(pl.col("batter").cast(pl.Int64))
    if "game_year" in pitches.columns:
        season_expr = pl.col("game_year").cast(pl.Int64)
    elif pitches.schema["game_date"] == pl.Utf8:
        season_expr = pl.col("game_date").str.to_date().dt.year().cast(pl.Int64)
    else:
        season_expr = as_date(pl.col("game_date")).dt.year().cast(pl.Int64)
    return pitches.with_columns(season_expr.alias("season"))


def season_type_game_types(season_type: str) -> tuple[str, ...]:
    """Savant ``game_type`` codes for a season type, after validating the name.

    Args:
        season_type: A key of :data:`MLB_SEASON_TYPE_GAME_TYPES`
            (``"regular"`` or ``"postseason"``).

    Returns:
        The tuple of ``game_type`` codes for ``season_type``.

    Raises:
        ValueError: ``season_type`` is not a key of
            :data:`MLB_SEASON_TYPE_GAME_TYPES`.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_hitting_constants import season_type_game_types

            season_type_game_types("postseason")  # ('F', 'D', 'L', 'W')
    """
    try:
        return MLB_SEASON_TYPE_GAME_TYPES[season_type]
    except (KeyError, TypeError):
        raise ValueError(
            f"unknown season_type {season_type!r}; expected one of {sorted(MLB_SEASON_TYPE_GAME_TYPES)}"
        ) from None


def filter_season_type(pitches: pl.DataFrame, season_type: str = "regular") -> pl.DataFrame:
    """Keep the rows of a Savant pitch frame that belong to one season type.

    The codes are MLB's. A minor-league pull goes through when it codes its
    regular season ``R``. A World Baseball Classic pull codes its rounds
    F/D/L/W, so its regular-season table comes back empty (with a warning) and
    its pool play would land in the postseason table: do not run the MLB
    builders on one.

    Rows with a null ``game_type`` belong to no season type and are dropped
    with a warning naming how many, and a non-empty frame that holds no
    regular-season row warns too.

    Every MLB model builder that reads a Savant pull applies this first, so a
    whole-year pull (see :func:`pull_statcast_season`) never mixes spring
    training, exhibition or All-Star pitches into a regular-season table, or
    regular-season pitches into a postseason one. The selection reads Savant's
    ``game_type`` column, never the game date.

    Args:
        pitches: Savant pitch (or batted-ball) frame carrying ``game_type``.
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``). See
            :data:`MLB_SEASON_TYPE_GAME_TYPES`.

    Returns:
        ``pitches`` filtered to the season type's ``game_type`` codes, with
        every column kept.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type, pull_statcast_season

            pitches = pull_statcast_season(2024)
            regular = filter_season_type(pitches)
            postseason = filter_season_type(pitches, "postseason")
    """
    out = _select_season_type(pitches, season_type)
    n_null = pitches["game_type"].null_count()
    if n_null:
        warnings.warn(
            f"{n_null} rows have a null game_type and belong to no season type; they are dropped",
            UserWarning,
            stacklevel=2,
        )
    if season_type == "regular" and out.height == 0 and pitches.height > n_null:
        warnings.warn(
            f"no regular-season (game_type 'R') rows among {pitches.height} rows; the game_type "
            f"values are {sorted(pitches['game_type'].drop_nulls().cast(pl.String).unique().to_list())}",
            UserWarning,
            stacklevel=2,
        )
    return out


def _select_season_type(pitches: pl.DataFrame, season_type: str) -> pl.DataFrame:
    """:func:`filter_season_type` without its warnings (validation kept)."""
    codes = season_type_game_types(season_type)
    if "game_type" not in pitches.columns:
        raise ValueError(
            "filter_season_type needs the Savant 'game_type' column to select the "
            f"{season_type!r} season type, but the frame has no 'game_type' column "
            "(a Savant pull cached before game_type was kept: delete it and pull again)"
        )
    return pitches.filter(pl.col("game_type").cast(pl.String).is_in(list(codes)))


def season_type_fit_frame(pitches: pl.DataFrame, season_type: str = "regular") -> pl.DataFrame:
    """Rows a builder fits its per-pull model on, for a given season type.

    The MLB builders that fit something on the pull itself (the expected-stats
    and xHR grids, the OAA catch logistic, the framing zone logistic and its
    count run values) always fit on the REGULAR season. A postseason table
    scores its postseason rows against that regular-season fit: one October
    has about 2,000 balls in play and 30 to 40 games, too few to fill an EV x
    LA grid or a per-position logistic, and the physics of a batted ball or a
    called strike does not change in October.

    Args:
        pitches: Savant pitch (or batted-ball) frame carrying ``game_type``.
        season_type: ``"regular"`` or ``"postseason"``.

    Returns:
        The regular-season rows of ``pitches``. For ``"postseason"``, when the
        frame holds no regular-season rows at all (a pull of October dates
        only), the postseason rows themselves, with a ``UserWarning``. A
        postseason fit on fewer regular-season rows than postseason rows (a
        pull that starts in the last days of the regular season) warns too.
        The null and absent ``game_type`` warnings are left to
        :func:`filter_season_type`, which the builders call on the rows they
        score, so a builder call warns once.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_hitting_constants import pull_statcast_season, season_type_fit_frame

            pitches = pull_statcast_season(2024)
            fit_rows = season_type_fit_frame(pitches, "postseason")
    """
    regular = _select_season_type(pitches, "regular")
    if season_type == "regular":
        return regular
    n_post = _select_season_type(pitches, season_type).height
    if regular.height > 0:
        if regular.height < n_post:
            warnings.warn(
                f"season_type='postseason': the regular-season fit has {regular.height} rows against "
                f"{n_post} postseason rows; pull the whole season for a stable fit",
                UserWarning,
                stacklevel=2,
            )
        return regular
    warnings.warn(
        "season_type='postseason': the frame holds no regular-season (game_type 'R') rows to fit on, "
        "so the model is fit on the postseason rows themselves; pull the whole season to score the "
        "postseason against the regular-season fit",
        UserWarning,
        stacklevel=2,
    )
    return _select_season_type(pitches, season_type)
