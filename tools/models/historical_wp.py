"""Replay the packaged NBA/WNBA win models on completed ESPN regular-season games.

python -m tools.models.historical_wp [--releases DIR] [--full]
Input files are {league}_pbp_{season}.parquet, renamed from the respective
sportsdataverse/sportsdataverse-data espn_{league}_pbp/play_by_play_{season}.parquet
releases. No network or fitting. --full leaves the fixture alone and prints the
report with source and model hashes for historical_wp_full.csv. With a directory
but without --full, replace the 32-game sample per season. Review the printed
metrics before updating tests/fixtures/nba_prediction/historical_wp.csv.

The packaged scorer uses the released spread or its ordinary league fallback
even in the 2020 WNBA bubble. Compare it with the same game's fixed pregame
probability. Exclude expired clocks and settlement rows. Each game contributes
one unit of weight divided evenly over its live plays. Calibration error is the
weighted absolute gap between predicted and actual win rates in ten fixed bins.
NBA 2026 and WNBA 2025 are the model cards' holdouts. NBA 2024 and WNBA 2020
provide additional out-of-training checks. These are historical replays, not
prospective estimates or authorization to replace a booster.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import polars as pl

from sportsdataverse.basketball.espn_order_repairs import _sort_in_play_order
from sportsdataverse.nba.nba_game_page import score_win_prob
from sportsdataverse.nba.nba_prediction_constants import get_constants

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests/fixtures/nba_prediction/historical_wp.parquet"
SEASONS = {"nba": (2024, 2026), "wnba": (2020, 2025)}
ARTIFACT = {lg: get_constants(i).in_game_wp_artifact for lg, i in (("nba", "00"), ("wnba", "10"))}
COLUMNS = [
    "game_id",
    "season",
    "season_type",
    "game_play_number",
    "order_index",
    "period_number",
    "start_game_seconds_remaining",
    "start_quarter_seconds_remaining",
    "home_team_spread",
    "game_spread_available",
    "home_team_id",
    "team_id",
    "home_score",
    "away_score",
    "type_text",
]


def read_games(directory: Path, league: str, year: int, full: bool) -> pl.DataFrame:
    """Choose whole games by a stable hash of their IDs, independent of winner and model."""
    pbp = pl.read_parquet(directory / f"{league}_pbp_{year}.parquet", columns=COLUMNS)
    if pbp["season"].unique().to_list() != [year]:
        raise ValueError("Season differs from filename")
    games = _sort_in_play_order(pbp.filter(pl.col("season_type") == 2))
    finals = (
        games.group_by("game_id")
        .last()
        .filter(
            (pl.col("type_text") == "End Game")
            & (pl.col("period_number") >= 4)
            & (pl.col("home_score") != pl.col("away_score"))
        )
    )
    ids = sorted(finals["game_id"].to_list(), key=lambda game: hashlib.sha256(str(game).encode()).digest())
    if len(ids) < 32:
        raise ValueError("Fewer than 32 complete games")
    return games.filter(pl.col("game_id").is_in(ids if full else ids[:32])).with_columns(pl.lit(league).alias("league"))


def score(frame: pl.DataFrame, league: str, year: int) -> pl.DataFrame:
    """Compare live probabilities with observed outcomes before final settlement."""
    card = json.loads((ROOT / f"sportsdataverse/nba/models/{league}_in_game_wp.card.json").read_bytes())
    if year in card["training_seasons"] or year == (card.get("early_stopping") or {}).get("validation_season"):
        raise ValueError(f"{league} {year} is not held out")
    rows = frame.filter((pl.col("league") == league) & (pl.col("season") == year))
    if rows.is_empty():
        raise ValueError(f"Missing {league} {year}")
    scored = []
    for game in _sort_in_play_order(rows).partition_by("game_id", maintain_order=True):
        final = game.row(-1, named=True)
        if final["type_text"] != "End Game" or final["home_score"] == final["away_score"] or final["period_number"] < 4:
            raise ValueError(f"Incomplete game {final['game_id']}")
        live = score_win_prob(game, league=league).filter(
            (pl.col("start_quarter_seconds_remaining") > 0)
            & ~pl.col("type_text").is_in(["End Period", "End Game"]).fill_null(False)
        )
        if live.is_empty() or not live["home_win_prob"].is_between(0, 1).fill_null(False).all():
            raise ValueError(f"Missing or invalid probabilities for game {final['game_id']}")
        scored.append(
            live.select(
                "game_id",
                "home_win_prob",
                "pregame_home_prob",
                pl.lit(float(final["home_score"] > final["away_score"])).alias("actual"),
            )
        )
    return pl.concat(scored)


def metrics(frame: pl.DataFrame) -> pl.DataFrame:
    results = []
    for league, years in SEASONS.items():
        for year in years:
            rows = score(frame, league, year)
            p, y = pl.col("home_win_prob"), pl.col("actual")
            # Each game carries unit weight, even if one game has more recorded plays.
            rows = rows.with_columns(weight=1 / pl.len().over("game_id"))
            weight = pl.col("weight")
            bins = rows.group_by((p * 10).floor().clip(0, 9).alias("bin")).agg(
                ((p - y) * weight).sum().abs().alias("error")
            )
            games = rows["game_id"].n_unique()
            results.append(
                {
                    "league": league,
                    "season": year,
                    "games": games,
                    "plays": rows.height,
                    "brier": rows.select(((p - y).pow(2) * weight).sum()).item() / games,
                    "prior_brier": rows.select(((pl.col("pregame_home_prob") - y).pow(2) * weight).sum()).item()
                    / games,
                    "calibration_error": bins["error"].sum() / games,
                }
            )
    return pl.DataFrame(results)


def provenance(result: pl.DataFrame, directory: Path) -> pl.DataFrame:
    """Stamp the sources used for a full run without updating the offline baseline."""
    seasons = result.select("league", "season").rows()
    return result.with_columns(
        pl.Series(
            "release_sha256",
            [hashlib.sha256((directory / f"{lg}_pbp_{year}.parquet").read_bytes()).hexdigest() for lg, year in seasons],
        ),
        pl.Series(
            "model_sha256",
            [
                hashlib.sha256((ROOT / "sportsdataverse/nba/models" / ARTIFACT[lg]).read_bytes()).hexdigest()
                for lg, _ in seasons
            ],
        ),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--releases", type=Path)
    parser.add_argument("--full", action="store_true")
    args = parser.parse_args()
    if args.full and not args.releases:
        parser.error("--full requires --releases")
    if args.releases:
        frame = pl.concat(
            [read_games(args.releases, league, year, args.full) for league, years in SEASONS.items() for year in years],
            how="vertical_relaxed",
        )
    else:
        frame = pl.read_parquet(FIXTURE)
    result = metrics(frame)
    if args.full:
        result = provenance(result, args.releases)
    elif args.releases:
        frame.write_parquet(FIXTURE)
    print(result.write_csv(float_precision=6), end="")


if __name__ == "__main__":
    main()
