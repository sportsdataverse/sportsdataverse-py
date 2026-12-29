"""Cross-check missing ESPN second-overtime possessions against NCAA drive summaries.

The NCAA drive records corroborate possession and field position, never a snap ID.
Pass the archived NCAA mfb/json directory and the manually verified contest mapping.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import sys
from pathlib import Path


def trace_drive(game: dict, team: str, team_id: int) -> dict:
    """Require one team, one second-overtime drive and an independent linescore."""
    # Neutral sites can reverse the feeds’ home/away labels and hence the mapped IDs.
    (source_id,) = (int(row["espn_team_id"]) for row in game["teams"] if row["team"] == team)
    (drive,) = (row for row in game["drives"] if row["team"] == team and row["period"] == 6)
    (points,) = (row["points"] for row in game["linescore"] if row["team"] == team and row["period"] == "2OT")
    if not drive["start_yard_line"] or drive["n_plays"] <= 0:
        raise ValueError(f"No opening drive evidence for {team}")
    return {
        "game": game["espn_game_id"],
        "contest_id": game["contest_id"],
        "team_id": team_id,
        "team": team,
        "mapped_team_id": source_id,
        "points": points,
        "drive_number": drive["drive_number"],
        "start_yard_line": drive["start_yard_line"],
        "end_how": drive["end_how"],
        "n_plays": drive["n_plays"],
        "play_rows": sum(row["drive_number"] == drive["drive_number"] for row in game["pbp"]),
    }


def _check_empty_section(html: str, contest: int) -> None:
    """Require a real, empty second-overtime block. An absent heading proves nothing."""
    from bs4 import BeautifulSoup

    page = BeautifulSoup(html, "html.parser")
    headings = [h for h in page.select("h1") if h.get_text(strip=True) == "2nd OT"]
    if len(headings) == 1 and headings[0].parent:
        block = headings[0].parent.find_next_sibling()
        if block and block.name == "div" and "drives" in block.get("class", []):
            if block.find(True) or block.get_text(strip=True):
                raise ValueError(f"Review newly available second-overtime content for contest {contest}")
            return
    raise ValueError(f"Unrecognized second-overtime section for contest {contest}")


def check_raw_pages(directory: Path, records: list[dict]) -> None:
    """Verify drive-only evidence before attributing missing snaps to the source."""
    for contest in sorted({int(row["contest_id"]) for row in records}):
        (path,) = directory.glob(f"*/{contest}.json.gz")
        with gzip.open(path, "rt", encoding="utf-8") as raw:
            game = json.load(raw)
        if int(game["contest_id"]) != contest:
            raise ValueError(f"Raw page crosswalk changed for contest {contest}")
        _check_empty_section(game["play_by_play"], contest)


def check_openings(records: list[dict], ledger: Path) -> None:
    """Require exactly the missing ESPN sides, with matching second-overtime points."""
    missing = {}
    with ledger.open(encoding="utf-8", newline="") as source:
        for row in csv.DictReader(source):
            for side in ("home", "away"):
                if row[f"{side}_opening_id"]:
                    continue
                key = (int(row["game"]), int(row[side]))
                if key in missing:
                    raise ValueError(f"Repeated missing opening for {key}")
                missing[key] = int(row[f"{side}_points"])
    for record in records:
        key = (int(record["game"]), int(record["team_id"]))
        if key not in missing or missing.pop(key) != record["points"]:
            raise ValueError(f"Missing side or score disagrees with ESPN for {key}")
        if record["play_rows"]:
            raise ValueError(f"Review new second-overtime plays for {key}")
    if missing:
        raise ValueError(f"Unaccounted ESPN sides: {sorted(missing)}")


def audit(directory: Path, mapping: Path) -> list[dict]:
    """Project the archived team drive for each independently mapped missing side."""
    rows = []
    with mapping.open(encoding="utf-8", newline="") as source:
        for key in csv.DictReader(source):
            contest = int(key["contest_id"])
            with gzip.open(directory / f"{contest}.json.gz", "rt", encoding="utf-8") as raw:
                game = json.load(raw)
            if int(game["contest_id"]) != contest or int(game["espn_game_id"]) != int(key["game"]):
                raise ValueError(f"Game crosswalk changed for contest {contest}")
            rows.append(trace_drive(game, key["team"], int(key["team_id"])))
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("mapping", type=Path)
    parser.add_argument("--openings", type=Path, help="Cross-check all missing sides against the ESPN ledger")
    parser.add_argument("--check-empty-pages", type=Path, help="Check the original mfb/raw pages for new OT2 content")
    args = parser.parse_args()

    records = audit(args.directory, args.mapping)
    if not records:
        parser.error("Expected a nonempty contest mapping")
    if args.openings:
        check_openings(records, args.openings)
    if args.check_empty_pages:
        check_raw_pages(args.check_empty_pages, records)
    output = csv.DictWriter(sys.stdout, fieldnames=list(records[0]), lineterminator="\n")
    output.writeheader()
    output.writerows(records)
