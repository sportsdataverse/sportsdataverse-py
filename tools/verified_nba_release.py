"""Read one producer-staged regular-season release with matching input hashes.

Run python -m tools.verified_nba_release DIRECTORY END_YEAR. The card must
come from the trusted producer. Hashes establish file consistency only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY


def alignment(card: dict, year: int) -> dict:
    entries = [row for row in card.get("seasons", []) if row.get("season") == year]
    if card.get("dataset") != "nba_player_impact" or len(entries) != 1:
        raise ValueError(f"Expected a unique impact entry for {year}")
    entry = entries[0].get("alignment") or {}
    if (
        entry.get("version") != 1
        or entry.get("scope") != "regular-season"
        or entry.get("penalty") != RAPM_PENALTY["00"]
        or not entry.get("lineup_source")
        or not re.fullmatch("[0-9a-f]{40}", entry.get("producer_revision", ""))
        or entry.get("parity", {}).get("passes") is not True
    ):
        raise ValueError(f"No verified regular-season fit for {year}")
    return entry


def load(directory: Path, year: int) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Return the regular-season possessions, played schedule and impact, or fail closed."""
    card = json.loads((directory / "nba_player_impact_card.json").read_text(encoding="utf8"))
    info = alignment(card, year)

    def read(name: str) -> pl.DataFrame:
        filename = f"nba_{name}_{year}.parquet"
        blob = (directory / filename).read_bytes()
        if hashlib.sha256(blob).hexdigest() != info.get("sha256", {}).get(filename):
            raise ValueError(f"Unverified or changed file: {filename}")
        return pl.read_parquet(blob)

    possessions = read("possessions")
    schedule = read("schedule").filter(pl.col("season_type") == "regular-season")
    impact = read("player_impact").filter(pl.col("season_type") == "Regular Season")
    games = schedule.join(possessions.select("game_id"), on="game_id", how="semi")
    ids = sorted(games["game_id"].unique().to_list())
    observed = sorted(g for g in possessions["game_id"].unique() if g.startswith("002"))
    finals = sorted(schedule.drop_nulls(["home_pts", "away_pts"])["game_id"].to_list())
    if ids != observed or ids != finals or games.height != len(ids):
        raise ValueError("Missing, duplicate or unscheduled regular-season games")
    if not ids or ids != info.get("game_ids") or str(games["game_date"].max()) != info.get("cutoff"):
        raise ValueError("Regular-season game list or cutoff does not match the impact card")
    return possessions.join(games.select("game_id"), on="game_id", how="semi"), games, impact


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("year", type=int)
    args = parser.parse_args()
    rows, games, players = load(args.directory, args.year)
    print(f"{args.year}: {len(rows)} possessions, {len(games)} games, {len(players)} players")
