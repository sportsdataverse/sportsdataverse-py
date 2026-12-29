"""Save the games ``tests/hockeytech/test_shot_tables.py`` reads (needs network; one request a second).

uv run python tests/fixtures/hockeytech/shot_games/_capture.py
uv run python tests/fixtures/hockeytech/shot_games/_capture.py --forward
uv run python tests/fixtures/hockeytech/shot_games/_capture.py --december
uv run python tests/fixtures/hockeytech/shot_games/_capture.py --late
"""

from __future__ import annotations

import argparse
import gzip
import json
import time
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.hockeytech import hockeytech_api
from sportsdataverse.hockeytech._family import build_family

GAMES = {
    "ahl": (1028742, 1027826, 1028197, 1027696, 1027260, 1027384, 1027461),
    "ohl": (28211, 28288, 28455, 28209),
    "qmjhl": (31937, 31961, 31944),
    "echl": (24320, 25334, 24823),
}
HERE = Path(__file__).parent


def without_personal(node: Any) -> Any:
    """The answer without the players' birth dates and portrait links, which nothing here reads."""
    if isinstance(node, dict):
        return {k: without_personal(v) for k, v in node.items() if k not in ("birthDate", "playerImageURL")}
    return [without_personal(v) for v in node] if isinstance(node, list) else node


def capture(league: str, game: int, destination: Path = HERE) -> None:
    time.sleep(1)
    pbp = hockeytech_api(league, "statviewfeed", "gameCenterPlayByPlay", {"game_id": game, "league_id": ""})
    time.sleep(1)
    summary = hockeytech_api(league, "gc", "gamesummary", {"game_id": game})["GC"]["Gamesummary"]
    box = {k: summary[k] for k in ("goalies", "shotsByPeriod", "goalsByPeriod", "penaltyshots", "shootout")}
    # what enrich_pbp reads of a summary; the line-ups (names, birth dates) stay out
    summary = {
        "meta": {k: summary["meta"][k] for k in ("home_team", "visiting_team", "date_played", "season_id")},
        "home": {"name": summary["home"]["name"]},
        "visitor": {"name": summary["visitor"]["name"]},
    }
    saved = json.dumps(
        {"pbp": without_personal(pbp), "summary": summary, "box": box}, separators=(",", ":"), sort_keys=True
    )
    (destination / f"{league}_{game}.json.gz").write_bytes(gzip.compress(saved.encode(), mtime=0))


def capture_forward(window: str) -> None:
    """Freeze five finals per league in schedule order, independent of results and missing features."""
    destination = HERE / "2027"
    if window != "opening":
        destination /= window
    destination.mkdir(parents=True, exist_ok=True)
    for league in GAMES:
        time.sleep(1)
        schedule = build_family(league)[f"{league}_schedule"](season=2027)
        if window == "late":
            schedule = schedule.filter(pl.col("game_date") >= "2026-12-15")
        elif window == "december":
            schedule = schedule.filter(pl.col("game_date").str.starts_with("2026-12-"))
        finals = schedule.filter(pl.col("game_status").str.starts_with("Final")).sort("game_date", "game_id")
        if finals.height < 5:
            raise ValueError(f"Expected five or more completed games for {league} in 2026–27")
        for game in finals.head(5)["game_id"]:
            capture(league, int(game), destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    panel = parser.add_mutually_exclusive_group()
    panel.add_argument("--forward", action="store_true", help="capture the opening 2026–27 holdout")
    panel.add_argument("--december", action="store_true", help="capture the December 2026 holdout")
    panel.add_argument("--late", action="store_true", help="capture the first finals from December 15 onward")
    args = parser.parse_args()
    if args.forward or args.december or args.late:
        capture_forward("late" if args.late else "december" if args.december else "opening")
    else:
        for lg, games in GAMES.items():
            for game_id in games:
                capture(lg, game_id)
