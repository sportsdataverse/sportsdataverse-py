"""Opponent-adjusted college basketball team rates (shooting, rebounding, shot mix), shrunk for display.

The men's / women's twin of :func:`sportsdataverse.cfb.cfb_adjusted_breakdowns`, in two stages per rate:

1. **Opponent removal.** Each game gives a team its own rate and the rate it allowed. The season's games go
   through the ratings engine (:func:`sportsdataverse._common.ratings.iterative_opponent_adjust`) with the rate in
   place of points per 100 possessions: a game's value less the opponent's adjusted level on the other side and
   half the season's own home edge in that rate, averaged over the team's games.
2. **Display shrinkage.** ``shrunk = m + n / (n + k) * (adj - m)``: ``m`` is the mean adjusted value of the
   season's rated teams, ``n`` the team's games in the rate, ``k`` a frozen noise-to-signal penalty in games.

Which rates are published was decided by a keep rule fixed in advance: the adjusted value's split-half reliability
has to beat the raw value's by a set margin, on 2019-2025 and again on 2014-2018 and 2026, seasons read only after
the rule was fixed. Of eleven rates on both sides, four men's and five women's passed. The others (turnovers, free
throws, three-point percentage, rim and mid-range shares, halves, and the sides not listed) are not published.
``k`` was fitted on 2019-2023 whole-game split halves and is not refitted here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal, overload

import polars as pl

from sportsdataverse._common.ratings import iterative_opponent_adjust
from sportsdataverse.mbb.mbb_adjustment_ledger import _season_team_names
from sportsdataverse.mbb.mbb_prediction_constants import get_constants
from sportsdataverse.mbb.mbb_team_ratings import _league_loaders, _normalize_schedule, raw_game_efficiency

if TYPE_CHECKING:
    from collections.abc import Sequence

    import pandas as pd

__all__ = ["adjusted_breakdowns", "mbb_adjusted_breakdowns"]

Side = Literal["off", "def"]
_SIDES: tuple[Side, ...] = ("off", "def")

#: The study's floor: sides with fewer rated games (most are non-Division I) and their games are left out.
_MIN_GAMES = 10

_BOX = {
    "fgm": "field_goals_made",
    "fga": "field_goals_attempted",
    "tpm": "three_point_field_goals_made",
    "tpa": "three_point_field_goals_attempted",
    "oreb": "offensive_rebounds",
    "dreb": "defensive_rebounds",
}

# Percent scale. orb needs the opponent's defensive rebounds, joined on as opp_dreb.
_RATES = {
    "efg": 100 * (pl.col("fgm") + 0.5 * pl.col("tpm")) / pl.col("fga"),
    "orb": 100 * pl.col("oreb") / (pl.col("oreb") + pl.col("opp_dreb")),
    "three_share": 100 * pl.col("tpa") / pl.col("fga"),
}

# league -> (rate, side) -> k in games, frozen (see the module docstring).
_PUBLISHED: dict[str, dict[tuple[str, Side], float]] = {
    "mens": {
        ("efg", "off"): 8.0,
        ("efg", "def"): 8.8,
        ("orb", "def"): 9.6,
        ("three_share", "def"): 4.1,
    },
    "womens": {
        ("efg", "off"): 3.1,
        ("efg", "def"): 5.7,
        ("orb", "off"): 3.3,
        ("orb", "def"): 5.0,
        ("three_share", "def"): 4.6,
    },
}


def _rated_games(game_eff: pl.DataFrame, min_games: int) -> pl.DataFrame:
    """One season's games among sides with ``min_games`` or more, repeated until stable.

    Dropping an opponent takes its games from the other side too, which can fall under the floor in turn.
    """
    while True:
        big = game_eff.group_by("team_id").len().filter(pl.col("len") >= min_games)["team_id"].implode()
        kept = game_eff.filter(pl.col("team_id").is_in(big) & pl.col("opp_team_id").is_in(big))
        if kept.height == game_eff.height:
            return kept
        game_eff = kept


def _box_counts(team_box: pl.DataFrame) -> pl.DataFrame:
    """The box columns the rates need, one row per (game_id, team_id), ids as text."""
    return team_box.select(
        pl.col("game_id").cast(pl.Utf8),
        pl.col("team_id").cast(pl.Utf8),
        *(pl.col(c).cast(pl.Float64).alias(a) for a, c in _BOX.items()),
    ).unique(["game_id", "team_id"], keep="first", maintain_order=True)


def _rate_rows(games: pl.DataFrame, rate: str) -> pl.DataFrame:
    """Game rows with the team's own rate (``off``) and the one it allowed (``def``), both present."""
    keys = ("game_id", "date", "team_id", "opp_team_id", "is_home", "neutral_site")
    own = games.select(*keys, _RATES[rate].alias("off"))
    allowed = own.select("game_id", pl.col("team_id").alias("opp_team_id"), pl.col("off").alias("def"))
    return (
        own.join(allowed, on=["game_id", "opp_team_id"], how="inner", validate="1:1")
        .filter(pl.col("off").is_finite() & pl.col("def").is_finite())
        .sort("date", "game_id", "team_id")
    )


def _home_edge(rows: pl.DataFrame) -> float:
    """Mean home value less mean away value over the non-neutral games (0 when there are none)."""
    sited = rows.filter(~pl.col("neutral_site"))
    home, away = (sited.filter(pl.col("is_home") == at)["off"].mean() for at in (True, False))
    return float(home - away) if home is not None and away is not None else 0.0


def _season_values(games: pl.DataFrame, rate: str, label: str) -> pl.DataFrame:
    """The engine's raw and adjusted values for one season and rate: ``raw_off/adj_off/raw_def/adj_def/games``."""
    rows = _rate_rows(games, rate)
    return iterative_opponent_adjust(
        rows,
        team_col="team_id",
        opp_col="opp_team_id",
        off_col="off",
        def_col="def",
        home_col="is_home",
        neutral_col="neutral_site",
        hfa=_home_edge(rows) if rows.height else 0.0,
        max_iter=500,
        label=label,
    )


def _columns(values: pl.DataFrame, rate: str, side: Side, k: float) -> pl.DataFrame:
    """``team_id`` and the five published columns of one (rate, side)."""
    p, adj, n = f"{rate}_{side}", pl.col(f"adj_{side}"), pl.col("games").cast(pl.Float64)
    mean = adj.mean()
    return values.select(
        "team_id",
        pl.col(f"raw_{side}").alias(f"{p}_raw"),
        adj.alias(f"{p}_adj"),
        (mean + n / (n + k) * (adj - mean)).alias(f"{p}_shrunk"),
        pl.col("games").cast(pl.Int64).alias(f"{p}_n"),
    ).with_columns(pl.col(f"{p}_shrunk").rank("min", descending=side == "off").cast(pl.Int64).alias(f"{p}_rank"))


def _empty(keys: Sequence[tuple[str, Side]]) -> pl.DataFrame:
    """The output's schema with no rows."""
    schema: dict[str, pl.DataType] = {"season": pl.Int64(), "team_id": pl.Utf8()}
    for rate, side in keys:
        p = f"{rate}_{side}"
        schema |= {f"{p}_{c}": pl.Float64() for c in ("raw", "adj", "shrunk")}
        schema |= {f"{p}_{c}": pl.Int64() for c in ("n", "rank")}
    return pl.DataFrame(schema=schema)


def adjusted_breakdowns(
    schedule: pl.DataFrame,
    team_box: pl.DataFrame,
    *,
    league: str = "mens",
    metrics: Sequence[str] | None = None,
    min_games: int = _MIN_GAMES,
) -> pl.DataFrame:
    """Season opponent-adjusted team rates from a schedule and a team box, shrunk toward the league mean.

    Each rate is on the percent scale and is adjusted by the same fixed point as the team ratings, with the
    season's own home edge in that rate; see the module docstring for the two stages and for how the published
    rates and their shrinkage were chosen. In-sample and descriptive: the fit uses every game given.

    Args:
        schedule: The ESPN schedule release (:func:`~sportsdataverse.mbb.load_mbb_schedule`), one or more seasons.
        team_box: The ESPN team box release (:func:`~sportsdataverse.mbb.load_mbb_team_boxscore`), same seasons.
        league: ``"mens"`` / ``"womens"``. Selects the published rates and their shrinkage.
        metrics: Rates to return, in that order: ``"efg"`` (effective field-goal percentage), ``"orb"``
            (offensive rebound percentage), ``"three_share"`` (three-point share of field-goal attempts).
            Default: every one. Each name covers the sides published for that league.
        min_games: Leave out teams with fewer rated games than this, and the games against them. The shrinkage
            was fitted at the default of 10.

    Returns:
        One row per (season, team) rated, sorted by both: ``season``, ``team_id``, then for each published rate
        and side (``off`` = the team's own, ``def`` = what it allowed) ``<rate>_<side>_raw``, ``_adj``,
        ``_shrunk`` (the display value), ``_n`` (games) and ``_rank`` (on ``_shrunk`` within the season; ``off``
        highest first, ``def`` lowest first). Men: ``efg`` both sides, ``orb`` and ``three_share`` allowed.
        Women: ``efg`` and ``orb`` both sides, ``three_share`` allowed. No rows when no team reaches ``min_games``.

    Raises:
        ValueError: If ``league`` is unknown or a name in ``metrics`` is not published for it.
        InsufficientInputError: When the box carries no turnovers for a season (ESPN's women's box before 2009),
            as in :func:`~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`.

    Warns:
        RatingsConvergenceWarning: A season's fit stopped with some team's rating still moving, which a
            sparse early-season slate can do.

    Example:
        Quick start::

            from sportsdataverse.mbb import adjusted_breakdowns, load_mbb_schedule, load_mbb_team_boxscore
            bd = adjusted_breakdowns(load_mbb_schedule([2025]), load_mbb_team_boxscore([2025]))
            bd.sort("efg_off_rank").select("team_id", "efg_off_raw", "efg_off_adj", "efg_off_shrunk").head()
    """
    get_constants(league)  # raises on an unknown league
    published = _PUBLISHED[league]
    known = list(dict.fromkeys(rate for rate, _ in published))
    names = known if metrics is None else list(dict.fromkeys(metrics))  # a repeated name would duplicate columns
    unknown = [name for name in names if name not in known]
    if unknown:
        raise ValueError(f"adjusted_breakdowns: not published for {league!r}: {unknown}; published: {known}")
    keys = [(rate, side) for rate in names for side in _SIDES if (rate, side) in published]

    eff = raw_game_efficiency(_normalize_schedule(schedule), team_box)
    if eff.height == 0:
        return _empty(keys)
    box = _box_counts(team_box)
    opp = box.select("game_id", pl.col("team_id").alias("opp_team_id"), pl.col("dreb").alias("opp_dreb"))
    out = [_empty(keys)]
    for (season,), sub in eff.group_by("season", maintain_order=True):
        games = (
            _rated_games(sub, min_games)
            .select("game_id", "date", "team_id", "opp_team_id", "is_home", "neutral_site")
            .join(box, on=["game_id", "team_id"], how="inner", validate="1:1")
            .join(opp, on=["game_id", "opp_team_id"], how="inner", validate="1:1")
        )
        values = {rate: _season_values(games, rate, f"season {season}, {rate}") for rate in names}
        teams = pl.concat([v.select("team_id") for v in values.values()]).unique().sort("team_id")
        for rate, side in keys:
            teams = teams.join(
                _columns(values[rate], rate, side, published[(rate, side)]), on="team_id", how="left", validate="1:1"
            )
        out.append(teams.select(pl.lit(season, dtype=pl.Int64).alias("season"), pl.all()))
    return pl.concat(out).sort("season", "team_id")


@overload
def mbb_adjusted_breakdowns(
    seasons: int | list[int],
    *,
    league: str = ...,
    metrics: Sequence[str] | None = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...


@overload
def mbb_adjusted_breakdowns(
    seasons: int | list[int],
    *,
    league: str = ...,
    metrics: Sequence[str] | None = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_adjusted_breakdowns(
    seasons: int | list[int],
    *,
    league: str = "mens",
    metrics: Sequence[str] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Load a season's schedule and team box and build its :func:`adjusted_breakdowns`.

    Args:
        seasons: A season (e.g. ``2025`` = 2024-25) or list of seasons.
        league: ``"mens"`` / ``"womens"``.
        metrics: Rates to return, in that order (default: every published one): ``"efg"``, ``"orb"``,
            ``"three_share"``.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        :func:`adjusted_breakdowns`'s table with the display name ``team`` after ``team_id`` (null where the
        schedule has none).

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_adjusted_breakdowns
            bd = mbb_adjusted_breakdowns(2025)
            bd.sort("efg_def_rank").select("team", "efg_def_raw", "efg_def_adj", "efg_def_shrunk").head()

        Only the shooting rates::

            mbb_adjusted_breakdowns(2025, metrics=["efg"])
    """
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    load_schedule, load_team_box = _league_loaders(league)
    schedule = _normalize_schedule(load_schedule(seasons_list))
    out = adjusted_breakdowns(schedule, load_team_box(seasons_list), league=league, metrics=metrics)
    out = out.join(_season_team_names(schedule), on=["season", "team_id"], how="left", validate="1:1").select(
        "season", "team_id", "team", pl.exclude("season", "team_id", "team")
    )
    return out.to_pandas() if return_as_pandas else out
