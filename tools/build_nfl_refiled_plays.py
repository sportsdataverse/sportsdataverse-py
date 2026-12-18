"""Rebuild ``sportsdataverse/nfl/data/refiled_plays.json``: the second copies in three NFL games ESPN filed twice.

A normal ESPN play id is the game id followed by the league's own play number (nflverse ``play_id``). In these games
ESPN filed the plays again under numbers of its own, or only under those. A row stays if it has a league number and tells
that league play (four of ESPN's own numbers in 300103016 are another play's by chance; their texts share under 0.3,
the real ones over 0.5). Another row stays only where it's the sole filing of a league play, matched on quarter, down,
distance, kind of play and a clock within 45 seconds (two minutes if the gain is the same), the same gain first. Every
other row is a second copy, listed under ``drop``.

``quarter`` gives the league's quarter to a kept row ESPN filed under another one (its clock is right).
``order`` gives an id that sorts a row where nflverse lists its play: to a row filed under another number, and to a
league number that isn't in game order (nflverse lists 298 before 115 in 301024024).

    python tools/build_nfl_refiled_plays.py <folder holding the raw {season}/{game id}.json.gz ESPN summaries>
"""

import difflib
import gzip
import json
import re
import sys
from pathlib import Path

from sportsdataverse.nfl import load_nfl_pbp

GAMES = {"300103016": "2009_17_NYG_MIN", "301024024": "2010_07_NE_SD", "400554385": "2014_09_OAK_SEA"}
OUT = Path(__file__).parents[1] / "sportsdataverse" / "nfl" / "data" / "refiled_plays.json"
HOW = (
    "The second copies of plays in the three NFL games ESPN filed twice. Built by tools/build_nfl_refiled_plays.py "
    "from ESPN's summaries and nflverse play-by-play; its docstring states the rule."
)
KIND = {
    "timeout": "timeout",
    "kickoff": r"kick(?:s|off)",
    "extra_point": "extra point",
    "field_goal": r"field goal|\bFG\b",
    "punt": r"\bpunts?\b",
    "pass": r"\bpass|\bsacked",
    "run": r"\brush|\brun\b|scrambles|left|right|middle",
    "qb_kneel": r"kneel|\brush|\brun\b",
    "qb_spike": r"spike|\bpass",
    "no_play": "penalty",
}


def _seconds(clock):
    minutes, _, seconds = str(clock or "").partition(":")
    return int(minutes) * 60 + int(seconds) if minutes.isdigit() and seconds.isdigit() else None


def _words(text):
    return re.sub(r"[^a-z0-9 ]", "", re.sub(r"\([^)]*\)", "", (text or "").lower())).split()


def _tells(row, league):
    return difflib.SequenceMatcher(None, _words(row["text"]), _words(league["desc"])).ratio() > 0.4


def _gap(row, league):
    """How far the row is from the league play, or None if it's another play."""
    ours, theirs = _seconds(row["clock"]["displayValue"]), _seconds(league["time"])
    same_gain = row.get("statYardage") == league["yards_gained"]
    if row["period"]["number"] != league["qtr"] or ours is None or theirs is None:
        return None
    kind = "timeout" if league["desc"].startswith("Timeout") else league["play_type"]
    told = f"{row['type'].get('text')}: {row['text']}"  # "Kickoff Return (Offense): Domenik Hixon 23 yard return"
    if abs(ours - theirs) > (120 if same_gain else 45) or not re.search(KIND.get(kind, "$^"), told, re.IGNORECASE):
        return None
    down, distance = row["start"].get("down"), row["start"].get("distance") or "goal"  # goal to go is filed as 0
    to_go = "goal" if distance == "goal" and league["goal_to_go"] else league["ydstogo"]
    if league["down"] is not None and kind != "timeout" and (down, distance) != (league["down"], to_go):
        return None
    return not same_gain, abs(ours - theirs)


def refiled(game_id, summary, league_rows):
    """One game's second copies (``drop``), its out-of-place rows (``order``) and those in a wrong quarter (``quarter``).

    ``kept`` is how many plays the game has without the copies.
    """
    league_rows = list(league_rows)
    rows = {int(p["id"]): p for drive in summary["drives"]["previous"] for p in drive["plays"]}
    league = {int(r["play_id"]): r for r in league_rows}
    number = {i: int(str(i)[len(game_id) :]) for i in rows}
    filed = {n for i, n in number.items() if n in league and _tells(rows[i], league[n])}
    spare = {i: r for i, r in rows.items() if number[i] not in filed}
    order, place, later = {}, {}, float("inf")
    for play_id in reversed([int(r["play_id"]) for r in league_rows]):
        place[play_id] = later = min(play_id, later - 1)
    for play_id, play in league.items():
        if play_id in filed:
            continue
        gaps = {i: gap for i, r in spare.items() if (gap := _gap(r, play)) is not None}
        if gaps:
            sole = min(gaps, key=gaps.get)
            order[str(sole)] = place[play_id]
            del spare[sole]
    order |= {str(i): place[n] for i, n in number.items() if n in filed and i not in spare and place[n] != n}
    pad = min(len(str(i)) for i, n in number.items() if n in filed) - len(game_id)  # 36 is filed as "0036" in two games
    quarter = {
        str(i): int(league[n]["qtr"])
        for i, n in number.items()
        if n in filed and i not in spare and rows[i]["period"]["number"] != league[n]["qtr"]
    }
    order = {i: int(f"{game_id}{n:0{pad}d}") for i, n in order.items()}
    return {"drop": sorted(spare), "order": order, "quarter": quarter, "kept": len(rows) - len(spare)}


def main(folder):
    pbp = load_nfl_pbp(sorted({int(g[:4]) for g in GAMES.values()}))
    games = {}
    for espn_id, nflverse_id in GAMES.items():
        raw = (Path(folder) / nflverse_id[:4] / f"{espn_id}.json.gz").read_bytes()
        league_rows = pbp.filter(pbp["game_id"] == nflverse_id)
        if league_rows.is_empty():
            raise ValueError(f"nflverse has no plays for {nflverse_id}")
        games[espn_id] = refiled(espn_id, json.loads(gzip.decompress(raw)), league_rows.iter_rows(named=True))
    OUT.write_text(json.dumps({"how": HOW, "games": games}, indent=1) + "\n", encoding="utf-8", newline="\n")
    return {g: {k: v if k == "kept" else len(v) for k, v in game.items()} for g, game in games.items()}


if __name__ == "__main__":
    print(main(sys.argv[1]))
