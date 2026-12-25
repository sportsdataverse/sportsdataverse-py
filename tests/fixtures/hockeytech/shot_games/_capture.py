"""Save the games ``tests/hockeytech/test_shot_tables.py`` reads (needs network; one request a second).

uv run python tests/fixtures/hockeytech/shot_games/_capture.py
"""

from __future__ import annotations

import gzip
import json
import time
from pathlib import Path
from typing import Any

from sportsdataverse.hockeytech import hockeytech_api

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


def capture(league: str, game: int) -> None:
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
    (HERE / f"{league}_{game}.json.gz").write_bytes(gzip.compress(saved.encode(), mtime=0))


if __name__ == "__main__":
    for lg, games in GAMES.items():
        for game_id in games:
            capture(lg, game_id)
