"""Cut the real-data slices behind ``tests/mbb/test_mbb_transfer_impact.py`` (reads published releases).

Run::

    python -X utf8 tools/models/cbb_transfer_impact/capture_fixtures.py
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl

impact = importlib.import_module("sportsdataverse.mbb.mbb_transfer_impact")

OUT = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "cbb_transfer"
#: The men's slice: the 2025-26 Big 12 and SEC, whole rosters, so moves between them are all there.
TEAMS = (
    "251 2579 245 201 2633 145 2 57 142 61 96 99 333 8 238 344 "  # SEC
    "2132 254 2628 2116 12 239 9 252 66 38 2306 2305 2641 197 248 277"  # Big 12
).split()
SEASONS = list(range(2016, 2027))
LABELED = {"mens": range(2007, 2027), "womens": range(2018, 2027)}
#: Whole rosters of the teams behind the known box-score faults and one real mid-season transfer.
CASES = {
    "mens": ("2579 2377 249 152 2655 46 2 2029".split(), range(2006, 2022)),  # Lawson, Yurtseven, Larry Williams
    "womens": ("305 2181 2341 112358 41 258".split(), range(2017, 2027)),  # DePaul-Drake, LIU, Mir McLean
}


def capture(name: str, league: str, teams: list[str], seasons: list[int]) -> None:
    """Write one slice's player values, ratings and Division I team-seasons."""
    mine = pl.col("team_id").is_in(teams)
    frames = {
        "value": impact._load_player_value(seasons, league)
        .filter(mine)
        .select("season", "team_id", "player_id", "player", pl.col("min", "box_bpm").cast(pl.Float32))
        .sort("season", "team_id", "player_id"),
        "ratings": impact._load_ratings(seasons, league)
        .filter(mine)
        .select("season", "team_id", pl.col("adj_em").cast(pl.Float32), "games")
        .sort("season", "team_id"),
        "d1": impact._conferences(seasons, league)
        .filter(mine)
        .select("season", "team_id")
        .unique()
        .sort("season", "team_id"),
    }
    for kind, frame in frames.items():
        frame.write_parquet(OUT / f"{name}_{kind}.parquet", compression="zstd")
        print(f"{name}_{kind}.parquet {frame.height}")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    capture("mens_slice", "mens", TEAMS, SEASONS)
    for league, (teams, years) in CASES.items():
        capture(f"{league}_cases", league, teams, list(years))
    for league, seasons in LABELED.items():
        impact._labeled(list(seasons), league).select(
            "season",
            "team_id",
            pl.col("transfers_in").cast(pl.Int16),
            pl.col("net_transfer_talent", "prior_adj_em", "em_delta").cast(pl.Float32),
        ).sort("season", "team_id").write_parquet(OUT / f"{league}_labeled.parquet", compression="zstd")


if __name__ == "__main__":
    main()
