"""Who took and who blocked a shot, on real PWHL events (games 105, 106, 12 and 277 of the statviewfeed play-by-play)."""

from __future__ import annotations

from typing import Any

import polars as pl

from sportsdataverse.hockeytech._parsers import _parse_pbp_a


def _who(pid: int, first: str | None, last: str | None, pos: str | None) -> dict[str, Any]:
    return {"id": pid, "firstName": first, "lastName": last, "position": pos}


FRANKEL = _who(6, "Aerin", "Frankel", "G")
SHOTS = [
    {
        "event": "blocked_shot",
        "details": {
            "shooter": _who(207, "Lauren", "Bernard", "LD"),
            "blocker": _who(2, "Emily", "Brown", "LD"),
            "goalie": FRANKEL,
            "shooterTeamId": "6",
            "period": {"id": "1"},
            "time": "5:59",
        },
    },
    {
        "event": "shootout",
        "details": {
            "shooter": _who(31, "Marie-Philip", "Poulin", "C"),
            "goalie": _who(59, "Emerance", "Maschmeyer", "G"),
            "isGoal": False,
            "shooterTeam": {"id": 3, "abbreviation": "MTL"},
        },
    },
    {
        "event": "penaltyshot",
        "details": {
            "shooter": _who(25, "Grace", "Zumwinkle", "RW"),
            "goalie": _who(155, "Corinne", "Schroeder", "G"),
            "shooter_team": {"id": 2, "abbreviation": "MIN"},
            "period": {"id": "4"},
            "time": "3:20",
            "isGoal": False,
        },
    },
]


def test_each_attempt_names_its_shooter_team_and_blocker() -> None:
    blocked, shootout, penalty = _parse_pbp_a(SHOTS, game_id=1)
    assert [r["player_id"] for r in (blocked, shootout, penalty)] == [207, 31, 25]
    assert [r["team_id"] for r in (blocked, shootout, penalty)] == ["6", "3", "2"]
    assert [r["player_team_id"] for r in (blocked, shootout, penalty)] == ["6", "3", "2"]
    assert [r["goalie_id"] for r in (blocked, shootout, penalty)] == [6, 59, 155]
    assert (blocked["player_two_id"], blocked["player_two_name_last"], blocked["player_two_position"]) == (
        2,
        "Brown",
        "LD",
    )
    assert "player_two_id" not in shootout and "player_two_id" not in penalty
    assert [r["goal"] for r in (blocked, shootout, penalty)] == [False, False, False]


def test_a_block_the_feed_names_nobody_for_has_no_blocker() -> None:
    nobody = {**SHOTS[0], "details": {**SHOTS[0]["details"], "blocker": _who(0, None, None, None)}}
    assert _parse_pbp_a([nobody], game_id=1)[0]["player_two_id"] is None


def test_a_scored_penalty_shot_is_a_twin_and_a_shootout_goal_is_not() -> None:
    # Carpenter's penalty shot in game 277 has its own goal row a line later; a shootout goal has none
    goal = {
        "event": "goal",
        "details": {"scoredBy": SHOTS[2]["details"]["shooter"], "team": {"id": 2}, "period": {"id": "4"}},
    }
    made = [{**e, "details": {**e["details"], "isGoal": True}} for e in SHOTS]
    rows = _parse_pbp_a([*made, goal], game_id=277)
    assert [(r["event"], r["goal"], r["is_goal_twin"]) for r in rows] == [
        ("blocked_shot", False, False),
        ("shootout", True, False),
        ("penaltyshot", True, True),
        ("goal", True, False),
    ]
    frame = pl.DataFrame(rows, infer_schema_length=None)
    assert frame.filter(pl.col("event") == "goal").height == 1
