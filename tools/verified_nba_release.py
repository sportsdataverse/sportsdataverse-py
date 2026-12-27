"""Read one producer-stamped regular-season release with matching input hashes.

Run python -m tools.verified_nba_release DIRECTORY END_YEAR --published.
Use --retained-possessions FILE with --published to replay an earlier public
possession file named by the impact card when a later refresh has replaced it.
No automatic fallback or change to the published files occurs.
Omit --published to allow local rehearsals and alternate lineup builds. The card must
come from the trusted producer. Hashes establish file consistency only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path

import polars as pl

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design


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


def _check_games(rows: pl.DataFrame, games: pl.DataFrame) -> None:
    """Require both final scores and a contiguous possession sequence per game."""
    ordered = rows.group_by("game_id").agg(
        pl.len().alias("n"),
        pl.col("possession_number").min().alias("first"),
        pl.col("possession_number").max().alias("last"),
        pl.col("possession_number").n_unique().alias("distinct"),
    )
    if (
        rows["possession_number"].null_count()
        or ordered.filter(
            (pl.col("first") != 1) | (pl.col("last") != pl.col("n")) | (pl.col("distinct") != pl.col("n"))
        ).height
    ):
        raise ValueError("Missing or duplicate possessions")
    pairs = pl.concat(
        [
            games.select("game_id", offense_team_id="home_team_id", defense_team_id="away_team_id"),
            games.select("game_id", offense_team_id="away_team_id", defense_team_id="home_team_id"),
        ]
    )
    if rows.join(pairs, on=["game_id", "offense_team_id", "defense_team_id"], how="anti").height:
        raise ValueError("Possession teams differ from scheduled opponents")
    totals = rows.group_by("game_id", "offense_team_id").agg(pl.col("points").sum())
    if rows["points"].null_count() or totals.height != games.height * 2:
        raise ValueError("Incomplete team totals")
    for side in ("home", "away"):
        comparison = games.join(
            totals, left_on=["game_id", f"{side}_team_id"], right_on=["game_id", "offense_team_id"], how="left"
        )
        if comparison.filter(pl.col("points").is_null() | (pl.col("points") != pl.col(f"{side}_pts"))).height:
            raise ValueError(f"Incomplete or misattributed {side} score")


def _check_players(rows: pl.DataFrame, impact: pl.DataFrame, expected: int) -> None:
    """Rebuild player counts with the same complete-lineup mask as the fit."""
    matrix, _, ids = build_rapm_design(rows)
    published = impact.sort("player_id")
    if not ids or len(ids) != expected or ids != published["player_id"].to_list():
        raise ValueError("Regular-season player set differs from the fit")
    counts = matrix.sum(axis=0).A1
    for name, vector in (("off_poss", counts[: len(ids)]), ("def_poss", counts[len(ids) :])):
        if published[name].to_list() != vector.tolist():
            raise ValueError(f"Regular-season player {name} differ from the fit")


def load(
    directory: Path, year: int, *, published: bool = False, retained_possessions: Path | None = None
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Return the regular-season possessions, played schedule and impact, or fail closed."""
    if retained_possessions is not None and not published:
        raise ValueError("Retained possessions require a published fit")
    card = json.loads((directory / "nba_player_impact_card.json").read_text(encoding="utf8"))
    info = alignment(card, year)
    if published and (card.get("local_rehearsal") or info.get("fit_source") != "release"):
        raise ValueError("Expected a fit from released possessions")
    if any(info.get(key) != [] for key in ("missing_games", "incomplete_games", "unscheduled_games", "later_games")):
        raise ValueError("Partial regular-season coverage on card")

    def read(name: str) -> pl.DataFrame:
        filename = f"nba_{name}_{year}.parquet"
        path = (
            retained_possessions if name == "possessions" and retained_possessions is not None else directory / filename
        )
        blob = path.read_bytes()
        if hashlib.sha256(blob).hexdigest() != info.get("sha256", {}).get(filename):
            raise ValueError(f"Unverified or changed file: {filename}")
        frame = pl.read_parquet(blob)
        if frame["season"].unique().to_list() != [year]:
            raise ValueError(f"Unexpected season in {filename}")
        return frame

    possessions = read("possessions")
    schedule = read("schedule").filter(pl.col("season_type") == "regular-season")
    impact = read("player_impact").filter(pl.col("season_type") == "Regular Season")
    if (
        possessions["game_id"].null_count()
        or schedule["game_id"].null_count()
        or schedule["game_id"].n_unique() != schedule.height
    ):
        raise ValueError("Missing or duplicate game ID")
    if schedule.filter(pl.col("home_pts").is_null() != pl.col("away_pts").is_null()).height:
        raise ValueError("Partial final score")
    games = schedule.join(possessions.select("game_id"), on="game_id", how="semi")
    ids = sorted(games["game_id"].unique().to_list())
    observed = sorted(g for g in possessions["game_id"].unique() if g.startswith("002"))
    finals = sorted(schedule.drop_nulls(["home_pts", "away_pts"])["game_id"].to_list())
    if ids != observed or ids != finals or games.height != len(ids):
        raise ValueError("Missing, duplicate or unscheduled regular-season games")
    if (
        not ids
        or games["game_date"].null_count()
        or ids != info.get("game_ids")
        or str(games["game_date"].max()) != info.get("cutoff")
    ):
        raise ValueError("Regular-season game list or cutoff does not match the impact card")
    rows = possessions.join(games.select("game_id"), on="game_id", how="semi")
    _check_games(rows, games)
    _check_players(rows, impact, info["parity"].get("players"))
    return rows, games, impact


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("year", type=int)
    parser.add_argument("--published", action="store_true", help="Require a producer fit from released possessions")
    parser.add_argument(
        "--retained-possessions", type=Path, help="Use the archived possession file matching the published card"
    )
    args = parser.parse_args()
    rows, games, players = load(
        args.directory, args.year, published=args.published, retained_possessions=args.retained_possessions
    )
    if args.retained_possessions is not None:
        print("Historical replay using retained possessions. This does not validate the current public combination.")
    print(f"{args.year}: {len(rows)} possessions, {len(games)} games, {len(players)} players")
