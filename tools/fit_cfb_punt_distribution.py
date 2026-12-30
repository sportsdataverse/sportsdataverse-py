"""Fit ``cfb/models/punt_distribution.parquet``: where the next drive starts after a college punt.

``get_punt_wp`` reads one probability table: for each yard line punted from (``yards_to_goal``, 31 to 99), the
chance of each spot the ball is next put in play (``yards_to_goal_end``, from the punting team's side, so the other
team starts ``100 - yards_to_goal_end`` from its goal; 100 is a return touchdown).

* The spot is read from the play-by-play, not worked out from the punt's yards: the first snap of the receiving team
  after the punt, in the same half, at most two rows later and on first down. So touchbacks, fair catches, returns,
  blocks and penalties are all in it. About 4% of punts have no readable next spot and are left out: the half ends, the
  kicking team keeps a muff or scores, or ESPN's rows are out of order, repeated or name the wrong team. Reading 1,584
  of those from the play text instead moves a yard line's average spot by 0.03 yards.
* The counts are smoothed over the kick's yard line only (a normal kernel, :data:`BANDWIDTH` yards). Smoothing the
  landing spot too, as nfl4th's density does, spreads the touchbacks at the 20 over the yards around it.
* Seasons :data:`FIRST_SEASON` on: punting has improved, and a table with every season since 2004 puts today's punts
  too close to the kicker (1.4 yards on 2024 and 2025).

Chosen on 2024 and 2025 (built on earlier seasons); the rule for replacing the older table was written before 2026
was scored, once: a lower CRPS on 2026's punts with the paired difference plus 2 standard errors, by game, below 0.
Measured 2026-12-30 on 7,678 punts: 6.128 yards against 6.175, difference -0.047 (se 0.005). The gain is in the shape
(the touchbacks), not the average: the new table's mean spot is off by 0.45 yards on 2026, the older one's by 0.39.

    uv run python tools/fit_cfb_punt_distribution.py                  # fit 2019 to 2025, score 2026, write nothing
    uv run python tools/fit_cfb_punt_distribution.py --write          # also write the bundled table

The score is against the bundled table unless ``--against`` names another. For the comparison above, take the older
table from git first: ``git show 3d796cff:sportsdataverse/cfb/models/punt_distribution.parquet > old.parquet``.

Input: the ``espn_cfb_pbp`` release (``play_by_play_{season}.parquet``), or a folder of the same files (``--pbp-dir``).
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _fetch_release_parquet

BUNDLED = Path(__file__).resolve().parents[1] / "sportsdataverse/cfb/models/punt_distribution.parquet"
RELEASE = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_pbp/play_by_play_{}.parquet"
)
FIRST_SEASON, LAST_SEASON, HOLDOUT = 2019, 2025, 2026
YARDS_TO_GOAL = range(31, 100)  # closer in, teams kick or go
BANDWIDTH = 2.0
COLUMNS = [
    "season",
    "game_id",
    "game_play_number",
    "period",
    "punt",
    "scoringPlay",
    "type.text",
    "start.down",
    "start.yardsToEndzone",
    "start.pos_team.id",
]


def next_spots(pbp: pl.DataFrame) -> pl.DataFrame:
    """One row per punt from the 31 or further: ``season``, ``game_id``, ``yards_to_goal``, ``yards_to_goal_end``.

    ``yards_to_goal_end`` is null where the next spot can't be read (see the module docstring).
    """
    snap = pl.col("type.text").str.contains("(?i)rush|pass|sack|incompletion|interception|fumble") & pl.col(
        "start.down"
    ).is_between(1, 4)
    half = pl.when(pl.col("period") <= 2).then(1).when(pl.col("period") <= 4).then(2).otherwise(pl.col("period"))

    def following(column: str) -> pl.Expr:
        return pl.when(snap).then(pl.col(column)).shift(-1).backward_fill().over("game_id", "_half")

    plays = (
        pbp.sort("game_id", "game_play_number")
        .with_columns(_half=half)
        .with_columns(
            _spot=following("start.yardsToEndzone"),
            _team=following("start.pos_team.id"),
            _down=following("start.down"),
            _row=following("game_play_number"),
        )
    )
    scored = pl.col("type.text").str.contains("(?i)punt.*touchdown") & (pl.col("scoringPlay") == True)
    by_kicking_team = pl.col("type.text").str.contains("(?i)punt team")  # recovers a fumble and scores: no next spot
    readable = (
        (pl.col("_team") != pl.col("start.pos_team.id"))
        & (pl.col("_down") == 1)
        & (pl.col("_row") - pl.col("game_play_number") <= 2)
    )
    return (
        plays.filter(
            (pl.col("punt") == True)
            & pl.col("start.yardsToEndzone").is_between(YARDS_TO_GOAL.start, YARDS_TO_GOAL.stop - 1)
        )
        .select(
            "season",
            "game_id",
            pl.col("start.yardsToEndzone").cast(pl.Int64).alias("yards_to_goal"),
            pl.when(scored & by_kicking_team)
            .then(None)
            .when(scored)
            .then(100)
            .when(readable)
            .then(100 - pl.col("_spot"))
            .cast(pl.Int64)
            .alias("end"),
        )
        .with_columns(pl.when(pl.col("end").is_between(1, 100)).then(pl.col("end")).alias("yards_to_goal_end"))
        .drop("end")
    )


def fit(punts: pl.DataFrame, bandwidth: float = BANDWIDTH) -> pl.DataFrame:
    """The table: ``yards_to_goal``, ``yards_to_goal_end``, ``pct`` (sums to 1 for each ``yards_to_goal``)."""
    known = punts.drop_nulls("yards_to_goal_end")
    counts = np.zeros((100, 101))
    np.add.at(counts, (known["yards_to_goal"].to_numpy(), known["yards_to_goal_end"].to_numpy()), 1.0)
    line = np.arange(100)
    weight = np.exp(-0.5 * ((line[:, None] - line[None, :]) / bandwidth) ** 2)
    smooth = weight @ counts
    frames = []
    for y in YARDS_TO_GOAL:
        end = np.flatnonzero(smooth[y])
        frames.append(
            pl.DataFrame(
                {
                    "yards_to_goal": np.full(len(end), y, dtype=np.int64),
                    "yards_to_goal_end": end.astype(np.int64),
                    "pct": smooth[y, end] / smooth[y].sum(),
                }
            )
        )
    return pl.concat(frames)


def crps(table: pl.DataFrame, punts: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Per punt: the CRPS of the table in yards, and its mean spot minus the real one."""
    grid = np.zeros((100, 101))
    grid[table["yards_to_goal"].to_numpy(), table["yards_to_goal_end"].to_numpy()] = table["pct"].to_numpy()
    y, end = punts["yards_to_goal"].to_numpy(), punts["yards_to_goal_end"].to_numpy()
    spots = np.arange(101)
    score = ((grid[y].cumsum(1) - (spots[None, :] >= end[:, None])) ** 2).sum(1)
    return score, (grid[y] * spots).sum(1) - end


def by_game_se(difference: np.ndarray, game: np.ndarray) -> float:
    """Standard error of a mean with whole games as the unit."""
    _, group = np.unique(game, return_inverse=True)
    sums = np.bincount(group, difference - difference.mean())
    return float(np.sqrt((sums**2).sum()) / len(difference))


def load(seasons: range, pbp_dir: Path | None) -> pl.DataFrame:
    frames = []
    for season in seasons:
        if pbp_dir is None:
            pbp = _fetch_release_parquet(RELEASE.format(season)).select(COLUMNS)
        else:
            pbp = pl.read_parquet(pbp_dir / f"play_by_play_{season}.parquet", columns=COLUMNS)
        frames.append(next_spots(pbp))
        print(
            f"{season}: {frames[-1].height:,} punts, {frames[-1]['yards_to_goal_end'].null_count():,} without a next spot"
        )
    return pl.concat(frames)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--pbp-dir", type=Path, help="folder of play_by_play_{season}.parquet, else the release")
    parser.add_argument("--against", type=Path, default=BUNDLED, help="table to compare with, else the bundled one")
    parser.add_argument("--write", action="store_true", help=f"write {BUNDLED.name} into the package")
    args = parser.parse_args()

    table = fit(load(range(FIRST_SEASON, LAST_SEASON + 1), args.pbp_dir))
    test = load(range(HOLDOUT, HOLDOUT + 1), args.pbp_dir).drop_nulls("yards_to_goal_end")
    old_score, old_bias = crps(pl.read_parquet(args.against), test)
    new_score, new_bias = crps(table, test)
    gap = new_score - old_score
    print(f"{args.against.name}: CRPS {old_score.mean():.4f}, mean spot off by {old_bias.mean():+.2f} yards")
    print(f"this fit: CRPS {new_score.mean():.4f}, mean spot off by {new_bias.mean():+.2f} yards")
    print(f"difference {gap.mean():+.4f}, se {by_game_se(gap, test['game_id'].to_numpy()):.4f}, {test.height:,} punts")
    if args.write:
        table.write_parquet(BUNDLED)
        print(f"wrote {BUNDLED}")


if __name__ == "__main__":
    main()
