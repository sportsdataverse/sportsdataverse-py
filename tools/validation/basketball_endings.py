"""Replay a saved ESPN college summary before discarding a game for a bad last score.

Run python -m tools.validation.basketball_endings GAME_ID summary.json.
Diagnostic only. Exit 1 keeps unresolved scores visible. Even a corroborated
ending needs a separate play-coverage check before publication.
"""

from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_play_by_play import helper_mbb_play_by_play
from sportsdataverse.nba.nba_game_page import league_pbp_functions
from sportsdataverse.wbb.wbb_play_by_play import helper_wbb_play_by_play


def _points(value: object) -> int:
    if type(value) not in (int, str) or not str(value).isascii() or not str(value).isdigit():
        raise ValueError("missing or invalid points")
    return int(str(value))


def _box_points(players: list[dict], team: str, seen: set[str], findings: list[str]) -> int | None:
    """Require all active players, a unique points column and a consistent totals row."""
    try:
        (box,) = [r for r in players if r["team"]["id"] == team]
        (stats,) = box["statistics"]
        (index,) = [i for i, label in enumerate(stats["labels"]) if label == "PTS"]
        active = []
        for row in stats["athletes"]:
            if row["didNotPlay"] is True and not row["stats"]:
                continue
            if row["didNotPlay"] is not False:
                return None
            key = row["athlete"].get("id")
            if not isinstance(key, str) or not key.strip():
                if "player_identity" not in findings:
                    findings.append("player_identity")
            elif key.strip() in seen:
                if "duplicate_player" not in findings:
                    findings.append("duplicate_player")
            else:
                seen.add(key.strip())
            active.append(_points(row["stats"][index]))
        total = _points(stats["totals"][index])
        return total if active and sum(active) == total else None
    except (ValueError, KeyError, TypeError, IndexError):
        return None


def _replay(summary: dict, league: str, game_id: int) -> pl.DataFrame:
    _, parse = league_pbp_functions(league)
    payload = copy.deepcopy(summary)
    for key in (
        "videos",
        "broadcasts",
        "pickcenter",
        "againstTheSpread",
        "odds",
        "winprobability",
        "leaders",
        "standings",
    ):
        payload.setdefault(key, [])
    final = parse(game_id, payload)
    frame = (helper_mbb_play_by_play if league == "mbb" else helper_wbb_play_by_play)(final)
    return frame


def _play_issues(plays: list[dict], home: dict, away: dict, expected: list[int]) -> list[str]:
    findings = []
    last = plays[-1]
    if any(p.get("scoringPlay") and (p.get("team") or {}).get("id") not in {home["id"], away["id"]} for p in plays):
        findings.append("foreign_scorer")
    if last["clock"]["displayValue"] != "0:00":
        findings.append("unfinished_clock")
    if expected[0] == expected[1]:
        findings.append("tied_final")
    ids = [p.get("id") for p in plays]
    if not all(ids) or len(set(ids)) != len(ids):
        findings.append("play_identity")
    if any(type(p.get("scoringPlay")) is not bool for p in plays):
        findings.append("unknown_scoring_flag")
    return findings


def review(summary: dict, game_id: int) -> dict:
    """Compare original, parsed, player and header scores. Never repair or fetch a play."""
    header = summary["header"]
    (game,) = header["competitions"]
    if (
        header["id"] != str(game_id)
        or game["id"] != str(game_id)
        or game["status"]["type"]["completed"] is not True
        or game["status"]["type"].get("name") != "STATUS_FINAL"
    ):
        raise ValueError("expected the requested final game")
    league = {"NCAAM": "mbb", "NCAAW": "wbb"}[header["league"]["abbreviation"]]
    teams = {c["homeAway"]: c for c in game["competitors"]}
    home, away = teams["home"], teams["away"]
    if len(game["competitors"]) != 2 or not home["id"] or not away["id"] or home["id"] == away["id"]:
        raise ValueError("invalid matchup")
    sides = (home, away)
    expected = [_points(c["score"]) for c in sides]
    boxes = summary["boxscore"].get("players") or []
    findings: list[str] = []
    seen: set[str] = set()
    totals = [_box_points(boxes, c["id"], seen, findings) for c in sides]
    plays = summary["plays"]
    prev, last = plays[-2:]
    raw = [_points(last[k]) for k in ("homeScore", "awayScore")]
    prior = [_points(prev[k]) for k in ("homeScore", "awayScore")]
    frame = _replay(summary, league, game_id)
    parsed = list(frame.select("home_score", "away_score").row(-1)) if frame.height else []
    if len(boxes) != 2 or totals != expected:
        findings.append("player_totals")
    if frame.height == 0 or parsed != expected or frame.height != len(plays) or frame["score_source"][-1] != "rebuilt":
        findings.append("scoring_sequence")
    findings.extend(_play_issues(plays, home, away, expected))
    marker = (
        raw != expected
        and prior == expected
        and prev["scoringPlay"] is True
        and last["scoringPlay"] is False
        and type(last["scoreValue"]) is int
        and last["scoreValue"] == 0
        and last["type"]["id"] == "402"
        and prev["period"]["number"] == last["period"]["number"]
    )
    if raw != expected and not marker:
        findings.append("other_score_disagreement")
    return dict(
        game_id=game_id,
        league=league,
        plays=len(plays),
        header=expected,
        player_totals=totals,
        raw=raw,
        parsed=parsed,
        corroborated_stale_marker=marker and all(f == "player_identity" for f in findings),
        findings=findings,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("game", type=int)
    parser.add_argument("summary", type=Path)
    args = parser.parse_args()
    try:
        result = review(json.loads(args.summary.read_bytes()), args.game)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OSError, pl.exceptions.PolarsError) as exc:
        parser.exit(2, f"Invalid input or parser failure ({type(exc).__name__})\n")
    print(json.dumps(result))
    return int(bool(result["findings"]))


if __name__ == "__main__":
    raise SystemExit(main())
