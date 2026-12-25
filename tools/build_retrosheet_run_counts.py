"""Rebuild the counts behind ``mlb_retrosheet_run_expectancy`` and ``mlb_retrosheet_win_expectancy``.

Reads every season of ``load_mlb_retrosheet_plays`` (about 420 MB from the ``mlb_retrosheet`` release), turns the regular
season's plays into plate appearances, and counts them by season, base-out state and runs to the end of the half.
The build stops when a season's plays don't add up to the final score of every game.

``--fit`` prints the held-out log loss behind ``_PRIOR_WEIGHT``: each era's odd seasons are scored with its even ones,
and the other way round, for several weights of all the seasons that are not being scored.

Run once a year, after the release has the new season::

    uv run python tools/build_retrosheet_run_counts.py --last 2026
    uv run python tools/build_retrosheet_run_counts.py --fit
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mlb import _win_expectancy_model as we
from sportsdataverse.mlb import mlb_retrosheet_expectancy as rx
from sportsdataverse.mlb.mlb_retrosheet import load_mlb_retrosheet_games, load_mlb_retrosheet_plays

OUT = Path(__file__).resolve().parents[1] / "sportsdataverse/mlb/data/mlb_retrosheet_run_counts.parquet"
FIRST_SEASON = 1907
#: A tiebreaker for the pennant ("playoff") counts in the regular season's records.
REGULAR = ("regular", "playoff")
WEIGHTS = (1.0, 100.0, 300.0, 1_000.0, 3_000.0, 10_000.0, 30_000.0)


def check_finals(plays: pl.DataFrame, games: pl.DataFrame) -> None:
    """Stop when the runs of a game's plays differ from its final score."""
    home = pl.col("vis_home") == 1
    runs = plays.group_by("gid").agg(
        away=pl.col("runs").filter(~home).sum(),
        home=pl.col("runs").filter(home).sum(),
    )
    joined = runs.join(games.select("gid", "vruns", "hruns"), on="gid", how="left")
    wrong = joined.filter(
        pl.col("vruns").is_null() | (pl.col("away") != pl.col("vruns")) | (pl.col("home") != pl.col("hruns"))
    )
    if wrong.height:
        raise SystemExit(f"plays don't add up to the final score: {wrong['gid'].to_list()[:5]}")


def build(last: int) -> pl.DataFrame:
    games = load_mlb_retrosheet_games()
    frames = []
    for season in range(FIRST_SEASON, last + 1):
        plays = load_mlb_retrosheet_plays(season).filter(pl.col("gametype").is_in(REGULAR))
        check_finals(plays, games)
        counts = rx._season_counts(rx.mlb_retrosheet_base_out_states(plays, games))
        print(f"{season}: {plays['gid'].n_unique()} games, {counts['n'].sum()} plate appearances", flush=True)
        frames.append(counts)
    return pl.concat(frames)


def held_out_loss(counts: pl.DataFrame) -> dict[float, float]:
    """Log loss per plate appearance of the seasons left out, by prior weight."""
    loss, total = dict.fromkeys(WEIGHTS, 0.0), 0.0
    for first, last in rx.MLB_RUN_ERAS.values():
        in_era = pl.col("season").is_between(first, last)
        for parity in (0, 1):
            scored = in_era & (pl.col("season") % 2 == parity)
            test = rx._count_matrix(counts.filter(scored))
            train = rx._count_matrix(counts.filter(in_era & ~scored))
            prior = rx._count_matrix(counts.filter(~scored))
            total += test.sum()
            for weight in WEIGHTS:
                loss[weight] -= float((test * np.log(we.run_distributions(train, prior, weight))).sum())
    return {weight: value / total for weight, value in loss.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--last", type=int, help="last season to count")
    parser.add_argument("--fit", action="store_true", help="only print the held-out log loss by prior weight")
    args = parser.parse_args()
    if args.fit:
        for weight, loss in held_out_loss(rx._bundled_counts()).items():
            print(f"{weight:>8.0f}  {loss:.6f}")
        return
    if args.last is None:
        parser.error("--last is required to build")
    counts = build(args.last)
    counts.write_parquet(OUT, compression="zstd")
    print(f"{OUT}: {counts.height} rows, {counts['n'].sum()} plate appearances")


if __name__ == "__main__":
    main()
