"""Transfer-portal projection from bundled ridge coefficients.

Model ④ of the MBB/WBB player-value spine. The transfer cohort is detected
from roster discontinuity (same player, different team in consecutive
seasons). ``box_bpm`` is a team's level (its adjusted efficiency over five)
plus the player's own part (how he compares with his teammates), so a move to
a better team raises it by itself. The projection keeps the two apart: the
player's own part and his new team's level, each from his own part, his old
team's level and the new team's rating the season before the move. Nothing
from the destination season enters the features (the as-of boundary).
"""

from __future__ import annotations

from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.mbb.mbb_box_bpm import mbb_box_bpm
from sportsdataverse.mbb.mbb_player_value_constants import (
    get_player_value_constants,
    load_artifact,
)
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings

__all__ = ["mbb_transfer_projection", "transfer_cohort"]

#: A rated team, as in the WAR table: the ratings also list every non-Division I opponent.
_MIN_TEAM_GAMES = 10

_SCHEMA = {
    "player_id": pl.Utf8,
    "player": pl.Utf8,
    "from_team_id": pl.Utf8,
    "to_team_id": pl.Utf8,
    "to_season": pl.Int64,
    "pre_box_bpm": pl.Float64,
    "proj_box_bpm": pl.Float64,
    "proj_delta": pl.Float64,
    "pre_own_bpm": pl.Float64,
    "pre_team_bpm": pl.Float64,
    "proj_own_bpm": pl.Float64,
    "proj_team_bpm": pl.Float64,
}


def transfer_cohort(rosters: pl.DataFrame, *, max_gap: int = 0) -> pl.DataFrame:
    """One row per transfer: same ``player_id``, different ``team_id`` in
    consecutive seasons.

    Args:
        rosters: Frame with ``player_id``, ``team_id``, ``season`` (extra
            columns ignored; one row per player-season-team).
        max_gap: Seasons a player may be missing between the two teams. ``0``
            (default) needs consecutive seasons; ``1`` also finds a transfer who
            sat out a year. The earlier team is always his latest season in the
            window, never one before it.

    Returns:
        ``player_id:Utf8, from_team_id:Utf8, to_team_id:Utf8,
        from_season:Int64, to_season:Int64`` -- a player transferring twice
        appears twice.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_box_bpm, transfer_cohort
            bpm = mbb_box_bpm([2025, 2026]).filter(pl.col("min") >= 150)
            moves = transfer_cohort(bpm.select("player_id", "team_id", "season"))
    """
    r = (
        rosters.select("player_id", "team_id", "season")
        .with_columns(
            pl.col("player_id").cast(pl.Utf8),
            pl.col("team_id").cast(pl.Utf8),
            pl.col("season").cast(pl.Int64),
        )
        .unique()
    )
    cur = r.rename({"team_id": "from_team_id", "season": "from_season"})
    nxt = r.rename({"team_id": "to_team_id", "season": "to_season"})
    return (
        cur.join(nxt, on="player_id", how="inner")
        .filter((pl.col("to_season") - pl.col("from_season")).is_between(1, max_gap + 1))
        .filter(pl.col("from_season") == pl.col("from_season").max().over("player_id", "to_season"))
        .filter(pl.col("from_team_id") != pl.col("to_team_id"))
        .select("player_id", "from_team_id", "to_team_id", "from_season", "to_season")
        .sort("player_id", "from_season")
    )


def _split_team_level(bpm: pl.DataFrame) -> pl.DataFrame:
    """Add ``team_bpm`` (the team's minute-weighted mean ``box_bpm``) and ``own_bpm`` (the rest).

    ``bpm`` holds the qualified players only, whose mean is the team's adjusted efficiency over five.
    """
    by = ["season", "team_id"]
    level = (pl.col("box_bpm") * pl.col("min")).sum().over(by) / pl.col("min").sum().over(by)
    return bpm.with_columns(level.alias("team_bpm")).with_columns(
        (pl.col("box_bpm") - pl.col("team_bpm")).alias("own_bpm")
    )


def _team_net(ratings: pl.DataFrame) -> pl.DataFrame:
    """``season, team_id, team_net``: net efficiency against the mean of the season's rated teams."""
    rated = ratings.filter(pl.col("games") >= _MIN_TEAM_GAMES).with_columns(
        pl.col("season").cast(pl.Int64),
        pl.col("team_id").cast(pl.Utf8),
        (pl.col("adj_o") - pl.col("adj_d")).alias("team_net"),
    )
    return rated.select(
        "season", "team_id", (pl.col("team_net") - pl.col("team_net").mean().over("season")).alias("team_net")
    )


@overload
def mbb_transfer_projection(
    seasons: int | list[int],
    *,
    league: str = "mens",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...


@overload
def mbb_transfer_projection(
    seasons: int | list[int],
    *,
    league: str = "mens",
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...


def mbb_transfer_projection(
    seasons: int | list[int],
    *,
    league: str = "mens",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Projected post-transfer box-BPM for each transfer arriving in ``seasons``.

    Detects the transfer cohort from BOXSCORE discontinuity -- a player who
    logged qualifying minutes for different teams in consecutive seasons
    (the roster release under-reports moves ~70x, so production is the
    cohort source of record; bench-riders pre-move are excluded, which is
    fine because they carry no pre production to project from). Joins each
    player's pre-transfer (from-season) ``box_bpm``, split into his own part and
    his team's level, and the new team's rating in that same season, and scores
    the bundled ridge for both parts.

    Read ``proj_own_bpm`` for the player and ``proj_team_bpm`` for the team he
    joins. Their sum, ``proj_box_bpm``, rises when a player moves to a better
    team even if he plays the same, so ``proj_delta`` is not his improvement:
    ``proj_own_bpm - pre_own_bpm`` is, and it usually shrinks toward his
    teammates.

    Args:
        seasons: Destination season(s), e.g. ``2026`` = arrived for 2025-26.
        league: ``"mens"`` or ``"womens"`` (selects the bundled artifact).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per transfer: ``player_id:Utf8, player, from_team_id:Utf8,
        to_team_id:Utf8, to_season:Int64, pre_box_bpm, proj_box_bpm,
        proj_delta`` (the last two for player and team together), then
        ``pre_own_bpm, pre_team_bpm`` (they add up to ``pre_box_bpm``) and
        ``proj_own_bpm, proj_team_bpm`` (they add up to ``proj_box_bpm``).
        Transfers without a qualifying pre-season sample are dropped. A new
        team without a rating the season before (new to Division I) gets the
        artifact's low value. Empty input returns the schema with zero rows.

    Example:
        Quick start::

            from sportsdataverse.mbb import mbb_transfer_projection
            proj = mbb_transfer_projection(2026)

        Pipeline next step (one line)::

            proj.sort("proj_own_bpm", descending=True).head(15)

    See Also:
        * `hoopR <https://hoopR.sportsdataverse.org>`_ -- men's basketball (R)
        * `wehoop <https://wehoop.sportsdataverse.org>`_ -- women's basketball (R)
    """
    seasons_list = [seasons] if isinstance(seasons, int) else list(seasons)
    all_seasons = sorted({s for t in seasons_list for s in (t - 1, t)})
    if not all_seasons:
        out = pl.DataFrame(schema=_SCHEMA)
        return out.to_pandas() if return_as_pandas else out
    art = load_artifact(f"{get_player_value_constants(league).bundle_prefix}_transfer")
    bpm = mbb_box_bpm(all_seasons, league=league)
    if bpm.is_empty():
        out = pl.DataFrame(schema=_SCHEMA)
        return out.to_pandas() if return_as_pandas else out
    qualified = (pl.col("min") >= float(art["min_minutes"])) & pl.col("box_bpm").is_not_null()
    bpm = _split_team_level(bpm.filter(qualified))
    cohort = transfer_cohort(bpm.select("player_id", "team_id", "season")).filter(
        pl.col("to_season").is_in(seasons_list)
    )
    if cohort.is_empty():
        out = pl.DataFrame(schema=_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    net = _team_net(mbb_team_ratings(sorted({t - 1 for t in seasons_list}), league=league))
    assert cohort.schema["player_id"] == bpm.schema["player_id"] == pl.Utf8
    assert cohort.schema["to_team_id"] == net.schema["team_id"] == pl.Utf8
    j = cohort.join(
        bpm.select(
            "player_id",
            "player",
            pl.col("season").alias("from_season"),
            pl.col("team_id").alias("from_team_id"),
            pl.col("box_bpm").alias("pre_box_bpm"),
            pl.col("own_bpm").alias("pre_own_bpm"),
            pl.col("team_bpm").alias("pre_team_bpm"),
        ),
        on=["player_id", "from_season", "from_team_id"],
        how="inner",
    ).join(
        net.select(
            pl.col("season").alias("from_season"),
            pl.col("team_id").alias("to_team_id"),
            pl.col("team_net").alias("to_team_net"),
        ),
        on=["from_season", "to_team_id"],
        how="left",
    )
    if j.is_empty():
        out = pl.DataFrame(schema=_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    X = j.with_columns(pl.col("to_team_net").fill_null(float(art["to_team_net_fill"]))).select(art["feature_cols"])
    design = np.hstack([np.ones((j.height, 1)), X.to_numpy()])
    own, team = (design @ np.asarray(art[c], dtype=float) for c in ("coef_own", "coef_team"))
    out = (
        j.with_columns(
            pl.Series("proj_own_bpm", own, dtype=pl.Float64), pl.Series("proj_team_bpm", team, dtype=pl.Float64)
        )
        .with_columns((pl.col("proj_own_bpm") + pl.col("proj_team_bpm")).alias("proj_box_bpm"))
        .with_columns((pl.col("proj_box_bpm") - pl.col("pre_box_bpm")).alias("proj_delta"))
        .select(list(_SCHEMA))
        .sort("to_season", "proj_box_bpm", descending=[False, True])
    )
    return out.to_pandas() if return_as_pandas else out
