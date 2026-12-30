"""Replay a saved ESPN college summary before discarding a game for a bad last score.

Run python -m tools.validation.basketball_endings GAME_ID summary.json.
Diagnostic only. Exit 1 keeps unresolved scores visible. Even a corroborated
ending needs a separate play-coverage check before publication.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
from itertools import accumulate
from pathlib import Path

import polars as pl

from sportsdataverse.mbb.mbb_play_by_play import helper_mbb_play_by_play
from sportsdataverse.nba.nba_game_page import league_pbp_functions
from sportsdataverse.wbb.wbb_play_by_play import helper_wbb_play_by_play


def _points(value: object) -> int:
    if type(value) not in (int, str) or not str(value).isascii() or not str(value).isdigit():
        raise ValueError("missing or invalid points")
    return int(str(value))


def _shots(line: list, labels: list) -> tuple[int, ...]:
    """Validate one player or team line before comparing its totals."""
    if not isinstance(line, list) or len(line) != len(labels) or len(set(labels)) != len(labels):
        raise ValueError("incomplete shooting line")
    result: list[int] = []
    for key in ("FG", "3PT", "FT"):
        made, attempts = map(_points, line[labels.index(key)].split("-"))
        if made > attempts:
            raise ValueError("more makes than attempts")
        result.extend((made, attempts))
    fg, fga, threes, three_attempts, ft, _ = result
    if not 0 <= fg - threes <= fga - three_attempts or 2 * fg + threes + ft != _points(line[labels.index("PTS")]):
        raise ValueError("invalid shot split or score")
    return tuple(result)


def _check_shots(stats: dict, findings: list[str]) -> None:
    try:
        labels = stats["labels"]
        players = [_shots(row["stats"], labels) for row in stats["athletes"] if row["didNotPlay"] is False]
        team = _shots(stats["totals"], labels)
        if tuple(sum(column) for column in zip(*players, strict=True)) != team:
            findings.append("shot_totals")
    except (AttributeError, ValueError, TypeError, KeyError, IndexError):
        findings.append("shooting_line")


def _box_points(players: list[dict], team: str, seen: set[str], findings: list[str]) -> int | None:
    """Require all active players, a unique points column and a consistent totals row."""
    try:
        (box,) = [r for r in players if r["team"]["id"] == team]
        (stats,) = box["statistics"]
        (index,) = [i for i, label in enumerate(stats["labels"]) if label == "PTS"]
        _check_shots(stats, findings)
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
        return total if len(active) >= 5 and sum(active) == total else None
    except (AttributeError, ValueError, KeyError, TypeError, IndexError):
        return None


def _rotation_issues(boxes: list[dict], sides: tuple[dict, dict], regulation: int) -> list[str]:
    """Corroborate the roster independently of points and terminal clock.

    ESPN lists whole minutes. Allow half a minute of rounding per active
    player, but never credit minutes to a DNP or assume a missing zero.
    """
    issues: set[str] = set()
    try:
        lengths = [len(side["linescores"]) for side in sides]
        if lengths[0] != lengths[1] or lengths[0] < regulation:
            return ["rotation_duration"]
        duration = 40 + 5 * (lengths[0] - regulation)
        for box in boxes:
            (stats,) = box["statistics"]
            (index,) = [i for i, key in enumerate(stats["labels"]) if key == "MIN"]
            starters = 0
            minutes: list[int] = []
            for row in stats["athletes"]:
                starter = row.get("starter")
                if type(starter) is not bool:
                    issues.add("starter_unknown")
                if row["didNotPlay"] is True:
                    if starter is True:
                        issues.add("starter_inactive")
                    continue
                if starter is True:
                    starters += 1
                minutes.append(_points(row["stats"][index]))
            if starters != 5:
                issues.add("starter_count")
            if any(value > duration for value in minutes):
                issues.add("player_duration")
            if 2 * abs(sum(minutes) - 5 * duration) > len(minutes):
                issues.add("rotation_minutes")
    except (AttributeError, ValueError, KeyError, TypeError, IndexError):
        issues.add("rotation_incomplete")
    return sorted(issues)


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


def _period_issues(plays: list[dict], sides: tuple[dict, dict], regulation: int) -> list[str]:
    """Use scoring credits, since a stale marker can repeat an earlier scoreboard."""
    findings: set[str] = set()
    points: dict[int, dict[str, int]] = {}
    last_period, last_clock = 0, 0
    for play in plays:
        period = (play.get("period") or {}).get("number")
        if type(period) is not int or period < 1:
            findings.add("period_order")
            continue
        if period not in (last_period, last_period + 1):
            findings.add("period_order")
        clock = (play.get("clock") or {}).get("displayValue")
        if not isinstance(clock, str) or not re.fullmatch(r"[0-9]{1,2}:[0-5][0-9]", clock):
            findings.add("period_clock")
        else:
            seconds = int(clock[:-3]) * 60 + int(clock[-2:])
            limit = 2400 // regulation if period <= regulation else 300
            if seconds > limit or (period == last_period and seconds > last_clock):
                findings.add("period_clock")
            last_clock = seconds
        last_period = period
        bucket = points.setdefault(period, {})
        if play.get("scoringPlay") is True:
            credit = play.get("scoreValue")
            team = (play.get("team") or {}).get("id")
            if type(credit) is not int or credit not in (1, 2, 3):
                findings.add("scoring_credit")
            elif isinstance(team, str):
                bucket[team] = bucket.get(team, 0) + credit
    try:
        lines = [[_points(line["displayValue"]) for line in side["linescores"]] for side in sides]
    except (ValueError, KeyError, TypeError):
        return sorted(findings | {"period_totals"})
    for side, values in zip(sides, lines, strict=True):
        if len(values) < regulation or len(values) != len(points) or sum(values) != _points(side["score"]):
            findings.add("period_totals")
        if any(points.get(i, {}).get(side["id"], 0) != value for i, value in enumerate(values, 1)):
            findings.add("period_scoring")
    home, away = lines
    # Compare every cumulative score from the end of regulation up to, but excluding, the final.
    if len(home) != len(away):
        findings.add("period_totals")
    elif list(accumulate(home))[regulation - 1 : -1] != list(accumulate(away))[regulation - 1 : -1]:
        findings.add("overtime_boundary")
    return sorted(findings)


def _event_issues(plays: list[dict], game_id: int) -> list[str]:
    """Sequence numbers can be padded in the event ID and can decrease at the buzzer."""
    prefix = str(game_id)
    findings: set[str] = set()
    seen: set[str] = set()
    for play in plays:
        key, sequence = play.get("id"), play.get("sequenceNumber")
        if not isinstance(key, str) or not key.startswith(prefix):
            findings.add("foreign_play_id")
            continue
        suffix = key[len(prefix) :]
        if not isinstance(sequence, str) or not re.fullmatch(r"[0-9]+", sequence):
            findings.add("invalid_sequence")
            continue
        number = sequence.lstrip("0")
        if not suffix or suffix.lstrip("0") != number:
            findings.add("sequence_mismatch")
        if number in seen:
            findings.add("duplicate_sequence")
        seen.add(number)
    ends = [i for i, play in enumerate(plays) if (play.get("type") or {}).get("id") == "402"]
    if ends != [len(plays) - 1]:
        findings.add("end_marker")
    return sorted(findings)


def _play_issues(plays: list[dict], home: dict, away: dict, expected: list[int]) -> list[str]:
    findings = []
    last = plays[-1]
    if any(p.get("scoringPlay") and (p.get("team") or {}).get("id") not in {home["id"], away["id"]} for p in plays):
        findings.append("foreign_scorer")
    if (last.get("clock") or {}).get("displayValue") != "0:00":
        findings.append("unfinished_clock")
    if expected[0] == expected[1]:
        findings.append("tied_final")
    ids = [p.get("id") for p in plays]
    if not all(isinstance(key, str) and key.isascii() and key.isdigit() for key in ids) or len(set(ids)) != len(ids):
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
    for side in sides:
        if side["team"].get("id") != side["id"] or side.get("winner") is not (_points(side["score"]) == max(expected)):
            findings.append("team_identity")
            break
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
    findings.extend(_event_issues(plays, game_id))
    regulation = (summary.get("format") or {}).get("regulation") or {}
    periods = regulation.get("periods")
    if type(periods) is not int or periods not in (2, 4):
        findings.append("regulation_format")
    else:
        findings.extend(_period_issues(plays, sides, periods))
        findings.extend(_rotation_issues(boxes, sides, periods))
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
        findings=list(dict.fromkeys(findings)),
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
