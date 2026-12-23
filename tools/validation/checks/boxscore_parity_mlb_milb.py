"""Close baseball play-by-play to a team box from another company, major and minor leagues.

:mod:`tools.validation.checks.boxscore_parity_sources` rebuilds an MLB box from MLB.com's plays and holds it to
MLB.com's own box. Both halves come from one feed, so a fault they share does not show. The lines here cross
companies, one ``{"away": {stat: n}, "home": {stat: n}}`` per game:

* plays: :func:`feed_lines` (MLB.com and the minors, one feed), :func:`company_play_lines` (ESPN and Yahoo, which
  word their plays alike), :func:`statcast_lines` (Baseball Savant).
* boxes: :func:`feed_box_lines` (MLB.com), :func:`espn_box_lines`, :func:`yahoo_box_lines`.

:func:`compare_lines` counts the team values two of them agree on.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

import polars as pl

from tools.validation.checks.boxscore_parity_sources import MLB_BATTING, mlb_box, mlb_official_box

Lines = dict[str, dict[str, int]]
_SIDES = ("away", "home")
_ERRORS = {"f_fielding_error", "f_throwing_error", "f_error_dropped_ball", "c_catcher_interf", "f_interference"}
#: Team stats of an ESPN summary's ``boxscore.teams[].statistics[batting]``.
ESPN_BATTING = {
    "ab": "atBats",
    "r": "runs",
    "h": "hits",
    "2b": "doubles",
    "3b": "triples",
    "hr": "homeRuns",
    "rbi": "RBIs",
    "bb": "walks",
    "so": "strikeouts",
    "hbp": "hitByPitch",
    "sb": "stolenBases",
    "cs": "caughtStealing",
}
#: How ESPN and Yahoo word a batter's result, tried in order on the first clause of the text.
_RESULTS = tuple(
    (kind, re.compile(words))
    for kind, words in (
        ("bb", r"\bwalked"),
        ("ci", r"catcher's interference|on interference"),
        ("so", r"struck out|strikes out"),
        ("hbp", r"hit by (?:a )?pitch"),
        ("hr", r"homered|home run"),
        ("3b", r"tripled"),
        ("sac", r"sacrifice"),
        ("out", r"(?:double|triple) play|(?:grounded|flied|lined|popped|fouled)\b.* (?:out|into)|bunt(?:ed)? .*out"),
        ("2b", r"doubled|ground rule double"),
        ("1b", r"singled|infield single|bunt single"),
        ("out", r"fielder's choice|grounded out|flied out|lined out|popped out|fouled out|error|out at first"),
    )
)
_RUNNER = re.compile(
    r"runner's fielder's choice|\bstole\b|caught stealing|picked off|on (?:an? )?(?:wild pitch|passed ball|balk)|indifference"
    r"|^\S+(?: [A-Z]\S*)* to (?:second|third)\b|^on |scored on"
)
_AT_BATS = {"so", "hr", "3b", "2b", "1b", "out"}
_HITS = {"hr", "3b", "2b", "1b"}
_STATCAST = {
    "single": "1b",
    "double": "2b",
    "triple": "3b",
    "home_run": "hr",
    "walk": "bb",
    "intent_walk": "bb",
    "hit_by_pitch": "hbp",
    "strikeout": "so",
    "strikeout_double_play": "so",
    "strikeout_triple_play": "so",
    "sac_fly": "sac",
    "sac_fly_double_play": "sac",
    "sac_bunt": "sac",
    "sac_bunt_double_play": "sac",
    "catcher_interf": "ci",
    "truncated_pa": None,
    "": None,
}


def batter_result(text: str) -> str | None:
    """The batting stat ESPN's or Yahoo's words give the batter; ``None`` when only a runner moved.

    Args:
        text: One play result, such as ``"Mayo struck out looking."``.

    Returns:
        ``bb``, ``so``, ``hbp``, ``1b``, ``2b``, ``3b``, ``hr``, ``sac``, ``ci``, ``out`` or ``None``.
    """
    head = text.strip().split(",")[0]
    if _RUNNER.search(head) and "struck out" not in head and "walked" not in head:
        return None
    return next((kind for kind, words in _RESULTS if words.search(head)), None)


def _add(line: "Counter[str]", kind: str) -> None:
    line["ab"] += kind in _AT_BATS
    line["h"] += kind in _HITS
    if kind in {"bb", "so", "hbp", "2b", "3b", "hr"}:
        line[kind] += 1


def _sides(lines: Mapping[str, "Counter[str]"], stats: Iterable[str]) -> Lines:
    return {side: {s: lines[side][s] for s in stats} for side in _SIDES}


def _team_sum(frame: pl.DataFrame, payload: dict[str, Any], stats: Iterable[str]) -> Lines:
    ids = {side: payload["gameData"]["teams"][side]["id"] for side in _SIDES}
    return {
        side: {s: int(frame.filter(pl.col("team_id") == ids[side])[s].sum() or 0) for s in stats} for side in _SIDES
    }


def feed_lines(payload: dict[str, Any]) -> Lines:
    """Team batting lines and errors from a Stats API ``feed/live`` payload's plays.

    Args:
        payload: A ``/game/{pk}/feed/live`` body, major or minor league.

    Returns:
        Both teams' :data:`MLB_BATTING` stats plus ``e``.
    """
    lines = _team_sum(mlb_box(payload)[0], payload, MLB_BATTING)
    errors: Counter[str] = Counter()
    caught: Counter[str] = Counter()
    for play in payload["liveData"]["plays"]["allPlays"]:
        batting, fielding = ("away", "home") if play["about"]["halfInning"] == "top" else ("home", "away")
        # charged even when an error on the throw leaves the runner safe, which mlb_box does not count
        caught[batting] += len(
            {
                (move["details"].get("playIndex"), move["details"]["runner"]["id"])
                for move in play["runners"]
                if "caught_stealing" in (move["details"].get("movementReason") or "")
            }
        )
        # one error is repeated on the row of every runner it moved
        errors[fielding] += len(
            {
                (move["details"].get("playIndex"), credit["player"]["id"], credit["credit"])
                for move in play["runners"]
                for credit in move.get("credits") or []
                if credit["credit"] in _ERRORS
            }
        )
        # a dropped foul moves nobody, so it is only a line of the at-bat
        errors[fielding] += sum(e["details"].get("eventType") == "error" for e in play["playEvents"])
    return {side: {**lines[side], "cs": caught[side], "e": errors[side]} for side in _SIDES}


def feed_box_lines(payload: dict[str, Any]) -> Lines:
    """The same lines from the payload's own box score.

    Args:
        payload: A ``/game/{pk}/feed/live`` body.

    Returns:
        Both teams' :data:`MLB_BATTING` stats plus ``e``.
    """
    lines = _team_sum(mlb_official_box(payload)[0], payload, MLB_BATTING)
    box = payload["liveData"]["boxscore"]["teams"]
    return {
        side: {**lines[side], "e": int(box[side]["teamStats"].get("fielding", {}).get("errors") or 0)}
        for side in _SIDES
    }


def espn_box_lines(summary: dict[str, Any]) -> Lines:
    """Team batting lines of an ESPN ``summary`` payload's box score.

    Args:
        summary: An ESPN MLB ``summary`` body.

    Returns:
        :data:`ESPN_BATTING` stats per side; a team without a batting line is left out.
    """
    out: Lines = {}
    for team in (summary.get("boxscore") or {}).get("teams") or []:
        for group in team.get("statistics") or []:
            values = {s["name"]: s.get("displayValue") for s in group.get("stats") or []}
            if group.get("name") == "batting" and "atBats" in values:
                out[team["homeAway"]] = {k: int(float(values[v])) for k, v in ESPN_BATTING.items() if values.get(v)}
    return out


def yahoo_box_lines(game: dict[str, Any]) -> Lines:
    """Runs, hits and errors of a Yahoo ``playbookBoxscore`` game.

    Args:
        game: One entry of the payload's ``data.games``.

    Returns:
        ``r``, ``h`` and ``e`` per side; empty when Yahoo has no team line.
    """
    names = {"RUNS": "r", "HITS": "h", "ERRORS": "e"}
    out: Lines = {}
    for side in _SIDES:
        stats = (game.get(f"{side}TeamGameStats") or {}).get("stats") or []
        line = {names[s["statId"]]: int(s["value"]) for s in stats if s["statId"] in names and s["value"] is not None}
        if line:
            out[side] = line
    return out


def company_play_lines(plays: Iterable[tuple[bool, str]], score: tuple[int, int]) -> Lines:
    """Team batting lines from ESPN's or Yahoo's play texts.

    ``r`` is the ``score`` passed in, so it tests the last play's score, not each play. ESPN words "safe at second on
    throwing error" the same for a batter and a runner; it is read as the batter, which is right more often.

    Args:
        plays: ``(top half, text)`` of every result, in any order, each result once.
        score: Final ``(away, home)`` score on the last play.

    Returns:
        ``ab``, ``r``, ``h``, ``2b``, ``3b``, ``hr``, ``bb``, ``so``, ``hbp``, ``sb`` and ``cs`` per side.
    """
    lines: dict[str, Counter[str]] = {side: Counter() for side in _SIDES}
    for top, text in plays:
        line = lines["away" if top else "home"]
        kind = batter_result(text)
        if kind:
            _add(line, kind)
        line["sb"] += len(re.findall(r"\bstole\b", text))
        line["cs"] += len(re.findall(r"\bcaught stealing\b", text))
    lines["away"]["r"], lines["home"]["r"] = score
    return _sides(lines, ("ab", "r", "h", "2b", "3b", "hr", "bb", "so", "hbp", "sb", "cs"))


def statcast_lines(pitches: pl.DataFrame) -> Lines:
    """Team batting lines from one game of Baseball Savant pitches.

    Args:
        pitches: Savant rows with ``events``, ``inning_topbot``, ``at_bat_number``, ``pitch_number``,
            ``post_away_score`` and ``post_home_score``.

    Returns:
        ``ab``, ``r``, ``h``, ``2b``, ``3b``, ``hr``, ``bb``, ``so`` and ``hbp`` per side.
    """
    last = pitches.sort("at_bat_number", "pitch_number").group_by("at_bat_number", maintain_order=True).last()
    lines: dict[str, Counter[str]] = {side: Counter() for side in _SIDES}
    for row in last.iter_rows(named=True):
        kind = _STATCAST.get(row["events"] or "", "out")
        if kind:
            _add(lines["away" if row["inning_topbot"] == "Top" else "home"], kind)
    lines["away"]["r"], lines["home"]["r"] = int(last["post_away_score"].max()), int(last["post_home_score"].max())
    return _sides(lines, ("ab", "r", "h", "2b", "3b", "hr", "bb", "so", "hbp"))


def compare_lines(plays: Lines, box: Lines) -> list[tuple[str, str, int, int]]:
    """Every team value both sides carry, as ``(side, stat, from plays, from box)``.

    Args:
        plays: Lines rebuilt from play-by-play.
        box: Lines of a box score.

    Returns:
        One tuple per side and stat found in both.
    """
    return [(side, s, plays[side][s], n) for side in _SIDES for s, n in box.get(side, {}).items() if s in plays[side]]
