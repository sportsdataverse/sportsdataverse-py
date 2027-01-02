"""Capture the college transfers the transfer projection is fitted and scored on, from the released boxes.

Two committed files per league, in ``tests/fixtures/{mbb,wbb}_player_value/``:

* ``transfer_moves.parquet``: one row per move with 150 or more minutes before and after it, with the shipped box
  BPM split into the player's own part and his team's level on both sides.
* ``transfer_team_net.parquet``: every rated team's net efficiency against its season's mean.

Run ``PRED_LEAGUE=womens python -m tools.models.mbb_player_value.capture_transfer_moves OUTPUT`` (men without the
variable). It writes ``OUTPUT/{file}``; copy both into the fixture folder, then rerun ``fit_transfer``.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_box_bpm import mbb_box_bpm
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
from sportsdataverse.mbb.mbb_transfer_projection import _split_team_level, _team_net, transfer_cohort

from tools.models.mbb_player_value.fit_transfer import MIN_MINUTES, SCORE, TRAIN


def transfer_moves(bpm: pl.DataFrame) -> pl.DataFrame:
    """Every move in ``bpm`` (``mbb_box_bpm`` rows) between two qualified seasons, with both seasons' parts."""
    q = _split_team_level(bpm.filter((pl.col("min") >= MIN_MINUTES) & pl.col("box_bpm").is_not_null()))
    side = q.select("player_id", "season", "team_id", "own_bpm", "team_bpm")
    moves = transfer_cohort(q.select("player_id", "team_id", "season"))
    for when, name in (("from", "pre"), ("to", "post")):
        moves = moves.join(
            side.rename(
                {
                    "season": f"{when}_season",
                    "team_id": f"{when}_team_id",
                    "own_bpm": f"{name}_own_bpm",
                    "team_bpm": f"{name}_team_bpm",
                }
            ),
            on=["player_id", f"{when}_season", f"{when}_team_id"],
            validate="m:1",
        )
    return moves.sort("player_id", "to_season", "from_team_id", "to_team_id")


def main() -> None:
    league = os.environ.get("PRED_LEAGUE", "mens")
    out = Path(sys.argv[1])
    out.mkdir(parents=True, exist_ok=True)
    seasons = list(range(min(TRAIN[league]) - 1, max(SCORE) + 1))
    moves = transfer_moves(pl.concat([mbb_box_bpm(s, league=league) for s in seasons]))
    net = pl.concat([_team_net(mbb_team_ratings([s], league=league)) for s in seasons[:-1]]).sort("season", "team_id")
    moves.write_parquet(out / "transfer_moves.parquet", compression="zstd")
    net.write_parquet(out / "transfer_team_net.parquet", compression="zstd")
    print(f"{league}: {moves.height} moves into {seasons[1]}-{seasons[-1]}, {net.height} team seasons")


if __name__ == "__main__":
    main()
