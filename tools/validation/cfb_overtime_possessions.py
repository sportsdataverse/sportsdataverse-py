"""Reconcile the published OT2 possessions against ESPN drives and linescores.

Run with paths to cfbfastR-cfb-data/cfb and cfbfastR-cfb-raw/cfb/json/raw.
The score ledger and linescores are evidence only. Never turn them into snaps.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import CFBPlayProcess
from sportsdataverse.cfb.cfb_wp_overtime import NOT_A_SNAP


def _replay(game: int, summary: dict) -> pl.DataFrame:
    proc = CFBPlayProcess(gameId=game, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame.sort("game_play_number")


def _snaps(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.filter((pl.col("period") == 6) & ~pl.col("type.text").is_in(NOT_A_SNAP))


def _scoring_ids(summary: dict, sides: dict[str, int]) -> dict[str, str]:
    """Keep the independent scoring ledger by team, even without a drive snap."""
    ledger = [
        event
        for event in summary["scoringPlays"]
        if event["period"]["number"] == 6 and event["type"]["text"] != "End of Game"
    ]
    if any(int(event["team"]["id"]) not in sides.values() for event in ledger):
        raise ValueError("Unknown OT2 scoring team")
    result = {"score_ids": "|".join(str(event["id"]) for event in ledger)}
    for side, team in sides.items():
        result[f"{side}_score_ids"] = "|".join(str(event["id"]) for event in ledger if int(event["team"]["id"]) == team)
    return result


def _row(season: int, game: int, summary: dict, published: pl.DataFrame) -> dict | None:
    teams = {team["homeAway"]: team for team in summary["header"]["competitions"][0]["competitors"]}
    old = _snaps(published)
    if old.is_empty() and not any(len(team.get("linescores", [])) >= 6 for team in teams.values()):
        return None

    drive_ids = [
        int(play["id"])
        for drive in summary["drives"]["previous"]
        for play in drive.get("plays", [])
        if play["period"]["number"] >= 5
    ]
    current = _snaps(_replay(game, summary))
    if not set(current["id"]) <= set(drive_ids):
        raise ValueError(f"{game}: OT2 has plays outside the captured drives")
    row = {
        "season": season,
        "game": game,
        **_scoring_ids(summary, {side: int(team["team"]["id"]) for side, team in teams.items()}),
        "duplicate_ids": len(drive_ids) - len(set(drive_ids)),
    }
    for side in ("home", "away"):
        team = teams[side]
        team_id = int(team["team"]["id"])
        plays = current.filter(pl.col("start.pos_team.id") == team_id)
        row[side] = team_id
        row[f"{side}_points"] = int(team["linescores"][5]["displayValue"])
        row[f"{side}_published"] = team_id in old["start.pos_team.id"]
        row[f"{side}_opening_id"] = plays["id"][0] if plays.height else None
    return row


def audit(root: Path, raw: Path) -> pl.DataFrame:
    rows = []
    for season in range(2022, 2026):
        plays = pl.read_parquet(
            root / f"pbp/parquet/play_by_play_{season}.parquet",
            columns=["game_id", "period", "start.pos_team.id", "type.text"],
        ).filter(pl.col("period") >= 5)
        for group in plays.partition_by("game_id"):
            game = int(group["game_id"][0])
            summary = json.loads((raw / f"{game}.json").read_bytes())
            row = _row(season, game, summary, group)
            if row is not None:
                rows.append(row)
    return pl.DataFrame(rows).sort("season", "game")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    audit(args.root, args.raw).write_csv(args.output)
