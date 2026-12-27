"""Report separate NBA schedule, scoring, lineup count and release card failures.

Run python -m tools.validation.nba_release_review DIRECTORY YEAR [YEAR ...].
Diagnostics use the files as supplied. Only the strict published reader can
verify them, and this diagnostic never returns data for production use.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_rapm import build_rapm_design
from tools.verified_nba_release import _check_games, load


def count_differences(rows: pl.DataFrame, impact: pl.DataFrame) -> dict:
    """Compare the intersection as well as players appearing on only one side."""
    matrix, _, ids = build_rapm_design(rows)
    counts = matrix.sum(axis=0).A1.tolist()
    rebuilt = dict(zip(ids, zip(counts[: len(ids)], counts[len(ids) :])))
    fitted = {
        player: (off, defense)
        for player, off, defense in impact.select("player_id", "off_poss", "def_poss").iter_rows()
    }
    if None in fitted or not rebuilt or len(fitted) != impact.height:
        raise ValueError("Empty design or ambiguous fitted player IDs")
    common = rebuilt.keys() & fitted.keys()
    return {
        "only_in_possessions": sorted(rebuilt.keys() - fitted.keys()),
        "only_in_fit": sorted(fitted.keys() - rebuilt.keys()),
        "off_poss": sorted(p for p in common if rebuilt[p][0] != fitted[p][0]),
        "def_poss": sorted(p for p in common if rebuilt[p][1] != fitted[p][1]),
    }


def review(directory: Path, year: int) -> dict:
    """Report independent problems even when a disputed year has no alignment stamp."""

    def read(stem: str) -> pl.DataFrame:
        frame = pl.read_parquet(directory / f"nba_{stem}_{year}.parquet")
        if frame["season"].unique().to_list() != [year]:
            raise ValueError(f"Unexpected season in {stem}")
        return frame

    schedule = read("schedule").filter(pl.col("season_type") == "regular-season")
    games = schedule.drop_nulls(["home_pts", "away_pts"])
    possessions = read("possessions")
    impact = read("player_impact").filter(pl.col("season_type") == "Regular Season")
    rows = possessions.filter(pl.col("game_id").str.starts_with("002"))
    if schedule["game_id"].null_count() or possessions["game_id"].null_count():
        raise ValueError("Missing game id")
    missing = sorted(set(games["game_id"]) - set(rows["game_id"]))
    extra = sorted(set(rows["game_id"]) - set(games["game_id"]))
    errors = {}
    if (
        not games.height
        or schedule["game_id"].n_unique() != schedule.height
        or schedule.filter(pl.col("home_pts").is_null() != pl.col("away_pts").is_null()).height
        or missing
        or extra
    ):
        errors["schedule"] = "Incomplete or inconsistent regular-season game list"
    try:
        _check_games(rows, games)
    except ValueError as exc:
        errors["scores_or_sequence"] = str(exc)
    differences = count_differences(rows, impact)
    if any(differences.values()):
        errors["player_counts"] = "Regular season player set or possession totals differ"
    try:
        load(directory, year, published=True)
    except ValueError as exc:
        errors["published_fit"] = str(exc)
    return {
        "games": games.height,
        "missing": missing,
        "extra": extra,
        "possessions": rows.height,
        "players": impact.height,
        "player_differences": differences,
        "errors": errors,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("years", nargs="+", type=int)
    args = parser.parse_args()
    reports = {year: review(args.directory, year) for year in args.years}
    print(json.dumps(reports, indent=2))
    return int(any(r["errors"] for r in reports.values()))


if __name__ == "__main__":
    raise SystemExit(main())
