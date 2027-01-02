# tools/fit_nba_shot_shrinkage_k.py
"""Fit the shooter-talent shrinkage ``k`` (``TALENT_SHRINKAGE_K``) for the NBA, G League and WNBA.

``shooter_talent`` multiplies a shooter's make rate above expected by ``n / (n + k)``. A season's shooters are
split into halves by alternate games, each half's shrunk rate predicts the other half's raw rate, and ``k`` is the
value on a fixed grid (41 log steps from 10 to 1000, rounded to a whole number) with the least error, weighted by
attempts. The rule was fixed before any season was scored: choose on the seasons in ``CHOOSE``, then adopt only
if the squared error in ``SCORE`` is below the constant in use with the 95% interval (players resampled) below 0.

Every shooter with 25 or more attempts in each half counts (about 400 a season in the NBA). The fit this replaces
(58.1, 70.1) used 40 hand-picked, mostly elite shooters of 2022-23, whose real differences are larger than a
league's, and split a player's shots by row, so both halves held the same games.

Three groups, one per way the expectation is made:

* ``nba``: the shot-make booster, moved once a season so its mean is the league's make rate. This is how the NBA
  shot values are published.
* ``nba_zone``: the season's make rate of the shot's zone. The G League is scored this way; its ``k`` is copied from
  these NBA shots, since no G League shots have been used.
* ``wnba``: the same zone rates on WNBA shots, as the WNBA shot values are published.

The halves are committed (``tests/fixtures/nba_shot_value/talent_halves.parquet``), so the fit reruns offline::

    uv run python tools/fit_nba_shot_shrinkage_k.py fit
    uv run python tools/fit_nba_shot_shrinkage_k.py capture SHOTS_DIR   # rebuilds the halves

``SHOTS_DIR`` holds the ``nba_stats_shots`` and ``wnba_stats_shots`` releases, each in a folder of that name.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_shot_value import add_shot_make_prob
from sportsdataverse.nba.nba_shot_value_constants import TALENT_SHRINKAGE_K, get_court

HALVES = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "nba_shot_value" / "talent_halves.parquet"
GRID = np.geomspace(10, 1000, 41)
MIN_HALF = 25
#: group -> the constant's league id.
GROUPS = {"nba": "00", "nba_zone": "20", "wnba": "10"}
CHOOSE = {"nba": range(2016, 2023), "nba_zone": range(2016, 2023), "wnba": range(2016, 2022)}
SCORE = {"nba": (2026,), "nba_zone": (2026,), "wnba": (2024, 2025)}
#: The constants in use until 2027-01-02, which the scoring seasons compare against.
PREVIOUS = {"nba": 58.1, "nba_zone": 70.1, "wnba": 60.0}


def _zone_rate(shots: pl.DataFrame, league_id: str) -> pl.Series:
    """The season's make rate of each shot's cell: basic zone, side of the floor and, for twos, distance band."""
    x, y = pl.col("x_legacy").cast(pl.Float64), pl.col("y_legacy").cast(pl.Float64)
    feet, angle = (x**2 + y**2).sqrt() / 10, pl.arctan2(y, x).degrees()
    three = pl.col("shot_value") == 3
    side = pl.when(angle < 36).then(0).when(angle < 72).then(1).when(angle <= 108).then(2).when(angle <= 144).then(3)
    basic = (
        pl.when(feet >= 40)
        .then(pl.lit("backcourt"))
        .when(three & (y <= 92.5))
        .then(pl.lit("corner_3"))
        .when(three)
        .then(pl.lit("above_break_3"))
        .when(feet <= get_court(league_id).rim_radius_ft)
        .then(pl.lit("rim"))
        .when((x.abs() <= 80) & (y <= 142.5))
        .then(pl.lit("paint_non_ra"))
        .otherwise(pl.lit("mid_range"))
    )
    band = pl.when(three).then(-1).when(feet < 8).then(0).when(feet < 16).then(1).when(feet < 24).then(2).otherwise(3)
    cells = shots.with_columns(basic.alias("_basic"), side.otherwise(4).alias("_side"), band.alias("_band"))
    cells = cells.with_columns(
        pl.when(pl.col("_basic").is_in(["rim", "backcourt"])).then(2).otherwise(pl.col("_side")).alias("_side")
    )
    return cells.select(pl.col("made").mean().over("season", "_basic", "_side", "_band"))["made"]


def _recentred(xfg: np.ndarray, made: np.ndarray) -> np.ndarray:
    """``xfg`` with one shift on the logit scale that gives it the season's make rate."""
    p = np.clip(xfg, 1e-6, 1 - 1e-6)
    logit, lo, hi = np.log(p / (1 - p)), -5.0, 5.0
    for _ in range(60):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if (1 / (1 + np.exp(-(logit + mid)))).mean() < made.mean() else (lo, mid)
    return 1 / (1 + np.exp(-(logit + lo)))


def season_halves(shots: pl.DataFrame, group: str) -> pl.DataFrame:
    """One season's shooters with :data:`MIN_HALF` attempts in each half of their alternate games.

    Args:
        shots: A ``shots_{season}`` file of the ``nba_stats_shots`` or ``wnba_stats_shots`` release.
        group: A key of :data:`GROUPS`.

    Returns:
        ``group, season, player_id, n_a, above_a, n_b, above_b``: attempts and make rate above expected, less the
        season's mean, in each half. Sorted by ``player_id``.

    Example:
        Quick start::

            season_halves(pl.read_parquet("nba_stats_shots/shots_2026.parquet"), "nba")
    """
    regular = "102" if group == "wnba" else "002"
    d = shots.filter((pl.col("game_id").str.slice(0, 3) == regular) & (pl.col("person_id") > 0)).with_columns(
        (pl.col("shot_result") == "Made").cast(pl.Float64).alias("made"), pl.col("shot_value").cast(pl.Int64)
    )
    if group == "nba":
        d = add_shot_make_prob(d).filter(pl.col("xfg").is_not_null())
        d = d.with_columns(pl.Series("expected", _recentred(d["xfg"].to_numpy(), d["made"].to_numpy())))
    else:
        d = d.with_columns(_zone_rate(d, GROUPS[group]).alias("expected"))
    d = d.with_columns((pl.col("made") - pl.col("expected")).alias("above"))
    d = d.with_columns(
        (pl.col("above") - pl.col("above").mean()).alias("above"),
        (pl.col("game_id").rank("dense").over("person_id") % 2).alias("half"),
    )
    half = d.group_by("person_id", "half").agg(pl.len().cast(pl.Int32).alias("n"), pl.col("above").mean())
    a, b = (half.filter(pl.col("half") == h).drop("half") for h in (0, 1))
    return (
        a.join(b, on="person_id", suffix="_b", validate="1:1")
        .filter((pl.col("n") >= MIN_HALF) & (pl.col("n_b") >= MIN_HALF))
        .select(
            pl.lit(group).alias("group"),
            pl.lit(int(d["season"].cast(pl.Int64)[0]), pl.Int32).alias("season"),
            pl.col("person_id").cast(pl.Int64).alias("player_id"),
            pl.col("n").alias("n_a"),
            pl.col("above").alias("above_a"),
            "n_b",
            pl.col("above_b"),
        )
        .sort("player_id")
    )


def squared_error(halves: pl.DataFrame, k: float) -> np.ndarray:
    """Per row, the attempts-weighted squared error of each half's shrunk rate against the other half's raw rate."""
    na, a, nb, b = (halves[c].to_numpy() for c in ("n_a", "above_a", "n_b", "above_b"))
    return nb * (a * na / (na + k) - b) ** 2 + na * (b * nb / (nb + k) - a) ** 2


def fit_k(halves: pl.DataFrame, group: str) -> float:
    """The grid ``k`` with the least error over the group's :data:`CHOOSE` seasons, as a whole number."""
    d = halves.filter((pl.col("group") == group) & pl.col("season").is_in(list(CHOOSE[group])))
    return float(round(GRID[int(np.argmin([squared_error(d, k).sum() for k in GRID]))]))


def score_k(halves: pl.DataFrame, group: str, k: float, draws: int = 2000) -> tuple[float, float, float]:
    """``k`` against :data:`PREVIOUS` on the :data:`SCORE` seasons: difference and 95% interval, in 1e-4 of error.

    Negative means ``k`` predicts the other half better. Players are resampled, a player's seasons together.
    """
    d = halves.filter((pl.col("group") == group) & pl.col("season").is_in(list(SCORE[group])))
    diff = pl.Series(squared_error(d, k) - squared_error(d, PREVIOUS[group]))
    by = d.select("player_id", diff.alias("d"), (pl.col("n_a") + pl.col("n_b")).alias("w"))
    by = by.group_by("player_id").agg(pl.col("d").sum(), pl.col("w").sum()).sort("player_id")
    e, w = by["d"].to_numpy(), by["w"].to_numpy()
    i = np.random.default_rng(0).integers(0, len(e), (draws, len(e)))
    lo, hi = np.percentile(e[i].sum(1) / w[i].sum(1), [2.5, 97.5])
    return tuple(1e4 * float(v) for v in (e.sum() / w.sum(), lo, hi))  # type: ignore[return-value]


def capture(shots_dir: Path) -> pl.DataFrame:
    """The halves of every season the fit reads, from the shots releases in ``shots_dir``."""
    frames = []
    for group in GROUPS:
        folder = shots_dir / ("wnba_stats_shots" if group == "wnba" else "nba_stats_shots")
        frames += [
            season_halves(pl.read_parquet(folder / f"shots_{s}.parquet"), group)
            for s in (*CHOOSE[group], *SCORE[group])
        ]
    return pl.concat(frames)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("stage", choices=["capture", "fit"])
    ap.add_argument("shots_dir", type=Path, nargs="?")
    args = ap.parse_args(argv)
    if args.stage == "capture":
        if args.shots_dir is None:
            ap.error("capture needs SHOTS_DIR")
        capture(args.shots_dir).write_parquet(HALVES, compression="zstd")
    halves = pl.read_parquet(HALVES)
    for group, league_id in GROUPS.items():
        k = fit_k(halves, group)
        diff, lo, hi = score_k(halves, group, k)
        verdict = "adopt" if hi < 0 else f"keep {PREVIOUS[group]}"
        print(
            f"{group}: k = {k:.0f} (package: {TALENT_SHRINKAGE_K[league_id]}); against {PREVIOUS[group]} on "
            f"{list(SCORE[group])}: {diff:+.3f} ({lo:+.3f} to {hi:+.3f}) x 1e-4: {verdict}"
        )


if __name__ == "__main__":
    main()
