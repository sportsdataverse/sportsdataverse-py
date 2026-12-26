"""The pass rule of the blended college rating, point by point, as written before any fit. Nothing here is fitted."""

from __future__ import annotations

from typing import Any

import numpy as np
import polars as pl

from tools.models.cbb_blended_rating.data import Season
from tools.models.cbb_blended_rating.model import Rating

DRAWS, SEED, SEASONS_NEEDED = 2000, 20261225, 3


def game_errors(later: Season, rating: Rating) -> pl.DataFrame:
    """Per game: ``sse`` (possession-weighted squared error of each stint's margin per 100) and ``poss``.

    A stint is ten players on the floor, both teams' possessions together. Its margin is predicted from the ten
    ratings and home court. A player without a rating counts as average, which is what the rating says about him.
    """
    coef = rating.players.select("person_id", "orapm", "drapm")
    st = later.stints.with_row_index("_r")

    def total(ids: str, col: str) -> pl.DataFrame:
        long = st.select("_r", pl.col(ids).alias("person_id")).explode("person_id", empty_as_null=False)
        joined = long.join(coef.select("person_id", col), on="person_id", how="left")
        return joined.group_by("_r").agg(pl.col(col).fill_null(0.0).sum())

    sign = pl.when(pl.col("is_home_offense")).then(1.0).otherwise(-1.0)
    rate = rating.intercept + pl.col("orapm") - pl.col("drapm") + rating.hca * sign
    return (
        st.join(total("off_ids", "orapm"), on="_r")
        .join(total("def_ids", "drapm"), on="_r")
        .group_by("contest_id", "floor")
        .agg(
            (sign * pl.col("pts")).sum().alias("margin"),
            (sign * rate * pl.col("n_poss") / 100.0).sum().alias("predicted"),
            pl.col("n_poss").sum().alias("n"),
        )
        .group_by("contest_id")
        .agg(
            (pl.col("n") * (100.0 * (pl.col("margin") - pl.col("predicted")) / pl.col("n")) ** 2).sum().alias("sse"),
            pl.col("n").sum().alias("poss"),
            (pl.col("margin").sum() - pl.col("predicted").sum()).alias("game_error"),
        )
        .sort("contest_id")
    )


def difference(a: pl.DataFrame, b: pl.DataFrame) -> "dict[str, float]":
    """Error of ``a`` minus error of ``b`` per possession, with a 95% range from resampling whole games."""
    j = a.join(b, on=["season", "contest_id"], how="inner", suffix="_b", validate="1:1")
    assert j.height == a.height == b.height, "the ratings were scored on different games"
    d, n = (j["sse"] - j["sse_b"]).to_numpy(), j["poss"].to_numpy().astype(float)
    pick = np.random.default_rng(SEED).integers(0, len(d), size=(DRAWS, len(d)))
    draws = d[pick].sum(1) / n[pick].sum(1)
    lo, hi = np.quantile(draws, [0.025, 0.975])
    return {"difference": float(d.sum() / n.sum()), "low": float(lo), "high": float(hi), "games": len(d)}


def beats(blend: pl.DataFrame, rival: pl.DataFrame) -> "dict[str, Any]":
    """Point 3 against one rival: the 95% range below zero pooled, and in at least three seasons one by one."""
    pooled = difference(blend, rival)
    by_season = {
        int(s): difference(blend.filter(pl.col("season") == s), rival.filter(pl.col("season") == s))
        for s in sorted(blend["season"].unique().to_list())
    }
    won = sum(r["high"] < 0 for r in by_season.values())
    return {
        "pooled": pooled,
        "by_season": by_season,
        "seasons_won": won,
        "pass": pooled["high"] < 0 and won >= SEASONS_NEEDED,
    }


def weighted_corr(x: np.ndarray, y: np.ndarray, w: np.ndarray) -> float:
    x, y = x - np.average(x, weights=w), y - np.average(y, weights=w)
    return float((w * x * y).sum() / np.sqrt((w * x * x).sum() * (w * y * y).sum()))


def carried(rating: Rating, carry_over: float) -> pl.DataFrame:
    """``person_id, x``: net rating with each player's gap to his team's average player shrunk to ``carry_over``."""
    average = pl.col("team_net").fill_null(0.0) / 5
    return rating.players.select(
        "person_id", (average + carry_over * (pl.col("orapm") + pl.col("drapm") - average)).alias("x")
    )


def next_season(rating: Rating, target: Rating, moved: pl.DataFrame, carry_over: float) -> "dict[str, float | None]":
    """Point 4: how a season-end rating lines up with the next season's on-court rating, transfers apart.

    ``target`` must be fitted on the next season alone. The published recipe pools three seasons, so it would
    contain the season it is being predicted from. Correlation, weighted by next-season possessions, after
    :func:`carried`: a one-season on-court rating shares credit among teammates, so it shows only part of their real
    differences, and a rating at full spread would be marked down for being right. Every rating gets its own factor.
    """
    t = target.players.select(
        "person_id",
        (pl.col("orapm") + pl.col("drapm")).alias("y"),
        (pl.col("off_poss") + pl.col("def_poss")).alias("w"),
    )
    j = (
        carried(rating, carry_over)
        .join(t, on="person_id", how="inner")
        .join(moved.select("person_id", "group"), on="person_id", how="left")
    )
    out: "dict[str, float | None]" = {}
    for label, part in (("all", j), ("transfers", j.filter(pl.col("group") == "transfer"))):
        x, y, w = (part[c].to_numpy().astype(float) for c in ("x", "y", "w"))
        out[label] = weighted_corr(x, y, w) if part.height > 2 else None
        out[f"n_{label}"] = part.height
    return out


def team_sums(rating: Rating, stints: pl.DataFrame) -> "dict[str, float]":
    """Point 6: share of teams whose possession-weighted player ratings add up to within 1 point of the team rating."""
    sides = []
    for ids, team, col in (("off_ids", "off_team", "orapm"), ("def_ids", "def_team", "drapm")):
        long = stints.select(pl.col(ids).alias("person_id"), pl.col(team).alias("team"), "n_poss").explode(
            "person_id", empty_as_null=False
        )
        sides.append(
            long.join(rating.players.select("person_id", col), on="person_id", how="left")
            .group_by("team")
            .agg((5 * (pl.col(col).fill_null(0.0) * pl.col("n_poss")).sum() / pl.col("n_poss").sum()).alias(col))
        )
    net = rating.players.group_by("team").agg(pl.col("team_net").first())
    gap = sides[0].join(sides[1], on="team").join(net, on="team").select(
        (pl.col("orapm") + pl.col("drapm") - pl.col("team_net")).abs().alias("gap")
    )["gap"]  # fmt: skip
    return {"teams": gap.len(), "within_1": float((gap <= 1.0).mean()), "median_gap": float(gap.median())}


def by_group(later: Season, rating: Rating, features: pl.DataFrame) -> "dict[str, dict[str, float]]":
    """Point 7: the stint error shared out by who was on the floor.

    Each stint's possessions and squared error are split evenly over its ten players and summed by group.
    """
    coef = rating.players.select("person_id", "orapm", "drapm")
    st = later.stints.with_row_index("_r")
    long = pl.concat(
        [
            st.select("_r", pl.col(ids).alias("person_id"), pl.lit(side).alias("side")).explode(
                "person_id", empty_as_null=False
            )
            for ids, side in (("off_ids", "o"), ("def_ids", "d"))
        ]
    ).join(coef, on="person_id", how="left")
    value = pl.when(pl.col("side") == "o").then(pl.col("orapm")).otherwise(-pl.col("drapm")).fill_null(0.0)
    sign = pl.when(pl.col("is_home_offense")).then(1.0).otherwise(-1.0)
    rate = rating.intercept + pl.col("value") + rating.hca * sign
    floors = (
        st.join(long.group_by("_r").agg(value.sum().alias("value")), on="_r")
        .group_by("contest_id", "floor")
        .agg(
            (sign * pl.col("pts")).sum().alias("m"),
            (sign * rate * pl.col("n_poss") / 100.0).sum().alias("p"),
            pl.col("n_poss").sum().alias("n"),
            pl.col("off_ids").first(),
            pl.col("def_ids").first(),
        )
        .with_columns((1e4 * (pl.col("m") - pl.col("p")) ** 2 / pl.col("n")).alias("sse"))
    )
    each = floors.select("sse", "n", pl.concat_list("off_ids", "def_ids").alias("person_id")).explode(
        "person_id", empty_as_null=False
    )
    out = each.join(features.select("person_id", "group"), on="person_id", how="left").group_by("group").agg(
        (pl.col("sse").sum() / pl.col("n").sum()).alias("error"), (pl.col("n").sum() / 10).alias("poss")
    )  # fmt: skip
    return {g: {"error": e, "possessions": n} for g, e, n in out.sort("group").rows()}
