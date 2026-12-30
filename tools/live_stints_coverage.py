"""How well ``{mbb,wbb}_live_stints`` does on a season of finished games: the figures its docstrings quote.

For a fixed random sample of games it measures, against ESPN's own box and final score:

* the clock left out because a side did not have exactly five known players, with the plays in ESPN's list order (what the
  function uses) and again in ``sequence_number`` order,
* how often a player's minutes come within one of the box's,
* how many games have a substitution without a player id.

Run (any IP; about a minute a league, from the published play-by-play and player boxes)::

    uv run python tools/live_stints_coverage.py --out tools/live_stints_coverage.json
"""

from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse._common.live_stints import live_stints

REGULATION = {"mbb": 2, "wbb": 4}


def _left_out(stints: pl.DataFrame, plays: pl.DataFrame, regulation: int) -> float:
    """The share of both sides' five-player clock with no stint."""
    periods = plays.group_by("game_id").agg(pl.col("period_number").max())
    full = periods.select((2400 + 300 * (pl.col("period_number") - regulation).clip(0)).sum()).item() * 10
    return round(float(1 - stints["seconds"].sum() / full), 4)


def coverage(league: str, season: int, games: int) -> dict[str, Any]:
    """One league's figures over ``games`` games of ``season``, always the same ones."""
    module = importlib.import_module(f"sportsdataverse.{league}")
    plays = getattr(module, f"load_{league}_pbp")([season])
    box = getattr(module, f"load_{league}_player_boxscore")([season])
    subs = plays.filter(pl.col("type_text") == "Substitution")
    nameless = subs.filter(pl.col("athlete_id_1").is_null())["game_id"].n_unique()
    share_nameless = round(nameless / plays["game_id"].n_unique(), 4)
    ids = plays["game_id"].unique().sort().sample(games, seed=3).implode()
    plays, box = plays.filter(pl.col("game_id").is_in(ids)), box.filter(pl.col("game_id").is_in(ids))
    regulation = REGULATION[league]
    listed = live_stints(plays, box, regulation_periods=regulation)
    order = pl.col("sequence_number").cast(pl.Int64).rank("ordinal").over("game_id")
    sequenced = live_stints(plays.with_columns(game_play_number=order), box, regulation_periods=regulation)
    minutes = listed.group_by("game_id", "athlete_id").agg(pl.col("minutes").sum())
    both = (
        box.select(pl.col("game_id", "athlete_id").cast(pl.Int64), box=pl.col("minutes").cast(pl.Float64))
        .filter(pl.col("box") > 0)
        .join(minutes, on=["game_id", "athlete_id"], how="left", validate="1:1")
    )
    within = (pl.col("minutes").fill_null(0) - pl.col("box")).abs() <= 1
    return {
        "season": season,
        "games": games,
        "games_with_stints": listed["game_id"].n_unique(),
        "clock_left_out": _left_out(listed, plays, regulation),
        "clock_left_out_in_sequence_order": _left_out(sequenced, plays, regulation),
        "minutes_within_one_of_the_box": round(both.select(within.mean()).item(), 4),
        "season_share_of_games_with_a_nameless_substitution": share_nameless,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("--season", type=int, default=2026)
    ap.add_argument("--games", type=int, default=600)
    ap.add_argument("--leagues", nargs="+", choices=sorted(REGULATION), default=sorted(REGULATION))
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    result = {league: coverage(league, args.season, args.games) for league in args.leagues}
    text = json.dumps(result, indent=1) + "\n"
    print(text)
    if args.out:
        args.out.write_text(text, encoding="utf-8")


if __name__ == "__main__":
    main()
