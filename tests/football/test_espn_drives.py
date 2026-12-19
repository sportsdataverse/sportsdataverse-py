"""Drive grouping and order on a committed ESPN game."""

from __future__ import annotations

import json
from pathlib import Path

from sportsdataverse.football.espn_drives import flatten_drives


def test_current_drive_position_and_play_metadata() -> None:
    # Split the captured final drive out of the archive to replay a live feed
    # whose current group arrives first. Keep all play and drive records intact.
    fixture = Path(__file__).parents[1] / "cfb" / "fixtures" / "summary_401754598.json"
    previous = json.loads(fixture.read_text(encoding="utf-8"))["drives"]["previous"]
    groups = {"current": previous[-1], "previous": previous[:-1]}
    for current_last, drives in ((True, previous), (False, previous[-1:] + previous[:-1])):
        expected = [(play["id"], drive["id"]) for drive in drives for play in drive["plays"]]
        plays = flatten_drives(groups, current_last=current_last)
        assert plays.select("id", "drive.id").rows() == expected
