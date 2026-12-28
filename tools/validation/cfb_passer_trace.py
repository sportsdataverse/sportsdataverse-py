"""Trace contested CFB passers across ESPN drive plays and NCAA scorebooks.

Run python -m tools.validation.cfb_passer_trace ESPN/cfb/json/raw NCAA/mfb/json.
Only the independently checked game, team name and play crosswalk is an input.
No source can be used to assign player credit automatically.
"""

from __future__ import annotations

import argparse
import gzip
import json
from pathlib import Path

# ESPN game, NCAA contest, offense IDs and names, and unresolved ESPN play keys
# within the NCAA archive (2013 onwards). Never infer offense by home/away.
_CROSSWALK = (
    (400869336, 200562, 2050, "Ball St.", [400869336101849907]),
    (
        400950579,
        61559,
        16,
        "Sacramento St.",
        [
            400950579103944921,
            400950579103944923,
            400950579104849910,
            400950579104849912,
            400950579104849913,
        ],
    ),
    (
        401012765,
        1521810,
        30,
        "Southern California",
        [
            401012765104967604,
            401012765104967606,
            401012765104967607,
            401012765104967608,
        ],
    ),
    (
        401249031,
        1977250,
        21,
        "San Diego St.",
        [
            401249031102868503,
            401249031102895002,
            401249031103849924,
            401249031103868507,
            401249031103895015,
        ],
    ),
)


def candidates(play: dict, team: str, scorebook: dict) -> list[dict]:
    """Return named, counted passes on single-period drives with the same state and result."""
    start = play["start"]
    complete = {"Pass Reception": True, "Pass Incompletion": False}[play["type"]["text"]]
    drives = {
        d["drive_number"]
        for d in scorebook["drives"]
        if d["team"] == team and d["start_period"] == d["end_period"] == play["period"]["number"]
    }
    # NCAA and ESPN can use different abbreviations (BALLST vs BALL).
    # Midfield has no side. For every other spot in this panel they agree.
    spot = start["possessionText"].split()
    signature = (start["down"], start["distance"], int(spot[-1]), complete, play["statYardage"])
    results = []
    for p in scorebook["pbp"]:
        if p["drive_number"] not in drives or p["offense"] != team or p["play_type"] != "pass":
            continue
        if p["no_play"] is not False or not p["passer"]:
            continue
        if spot != ["50"] and spot[0] != p["yard_line_side"]:
            continue
        observed = (p["down"], p["distance"], p["yard_line_number"], p["pass_complete"], p["yards_gained"])
        if observed == signature:
            results.append({key: p[key] for key in ("drive_number", "play_number", "passer", "play_text")})
    return results


def trace(raw: Path, ncaa: Path) -> list[dict]:
    rows = []
    for game, contest, team_id, team, ids in _CROSSWALK:
        summary = json.loads((raw / f"{game}.json").read_bytes())
        with gzip.open(ncaa / f"{contest}.json.gz", "rt", encoding="utf-8") as source:
            scorebook = json.load(source)
        if (
            int(summary["header"]["id"]) != game
            or int(scorebook["espn_game_id"]) != game
            or int(scorebook["contest_id"]) != contest
            or not scorebook["drives"]
            or not scorebook["pbp"]
            or [int(t["espn_team_id"]) for t in scorebook["teams"] if t["team"] == team] != [team_id]
        ):
            raise ValueError(f"Missing scorebook or changed crosswalk for {game}")
        plays = [play for drive in summary["drives"]["previous"] for play in drive.get("plays", [])]
        for play_id in ids:
            (play,) = (p for p in plays if int(p["id"]) == play_id)
            if int(play["start"]["team"]["id"]) != team_id:
                raise ValueError(f"Offense changed for {play_id}")
            rows.append(
                {
                    "game": game,
                    "contest": contest,
                    "play": play_id,
                    "team": team,
                    "text": play["text"],
                    "start": play["start"]["downDistanceText"],
                    "candidates": candidates(play, team, scorebook),
                }
            )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("ncaa", type=Path)
    args = parser.parse_args()
    print(json.dumps(trace(args.raw, args.ncaa), indent=2))
