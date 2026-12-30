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
from typing import Any, TypeGuard

import polars as pl

from tools.validation.checks.boxscore_parity_sources import MLB_BATTING, mlb_box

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
    # A runner can make the third out while the batter is still at the plate.
    "truncated_pa": None,
    "caught_stealing_2b": None,
    "caught_stealing_3b": None,
    "caught_stealing_home": None,
    "pickoff_1b": None,
    "pickoff_2b": None,
    "pickoff_3b": None,
    "pickoff_caught_stealing_2b": None,
    "pickoff_caught_stealing_3b": None,
    "pickoff_caught_stealing_home": None,
    **dict.fromkeys(
        (
            "field_out",
            "force_out",
            "field_error",
            "fielders_choice",
            "fielders_choice_out",
            "grounded_into_double_play",
            "double_play",
            "triple_play",
            "other_out",
        ),
        "out",
    ),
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


def _count(value: Any) -> int:
    """Accept printed whole counts, including 0.0, without truncating fractional cells."""
    text = str(value).strip()
    if not re.fullmatch(r"[0-9]+(?:\.0+)?", text):
        raise ValueError("expected a nonnegative whole count")
    return int(text.split(".")[0])


def _valid_id(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool) and value > 0


def _team_ids(payload: dict[str, Any]) -> dict[str, int]:
    teams = payload["gameData"]["teams"]
    ids: dict[str, int] = {}
    for side in _SIDES:
        team_id = (teams.get(side) or {}).get("id")
        if not _valid_id(team_id) or team_id in ids.values():
            raise ValueError("expected distinct positive MLB team IDs")
        ids[side] = team_id
    return ids


def _check_plays(plays: list[dict[str, Any]]) -> None:
    if not plays:
        raise ValueError("missing MLB plays")
    seen: set[int] = set()
    for play in plays:
        about = play.get("about") or {}
        half = about.get("halfInning")
        top = half == "top"
        if half not in ("top", "bottom") or about.get("isTopInning", top) is not top:
            raise ValueError("invalid MLB half-inning")
        # Trimmed captures may omit the at-bat index entirely.
        if "atBatIndex" in about:
            index = about["atBatIndex"]
            if not isinstance(index, int) or isinstance(index, bool) or index < 0 or index in seen:
                raise ValueError("invalid or repeated MLB at-bat index")
            seen.add(index)


def feed_lines(payload: dict[str, Any]) -> Lines:
    """Team batting lines and errors from a Stats API ``feed/live`` payload's plays.

    Args:
        payload: A ``/game/{pk}/feed/live`` body, major or minor league.

    Returns:
        Both teams' :data:`MLB_BATTING` stats plus ``e``.
    """
    ids = _team_ids(payload)
    plays = (payload["liveData"].get("plays") or {}).get("allPlays") or []
    _check_plays(plays)
    batters = mlb_box(payload)[0]
    lines: Lines = {}
    for side, team in ids.items():
        rows = batters.filter(pl.col("team_id") == team)
        lines[side] = {key: int(rows[key].sum() or 0) for key in MLB_BATTING}
    errors: Counter[str] = Counter()
    for play in plays:
        fielding = "home" if play["about"]["halfInning"] == "top" else "away"
        # one error is repeated on the row of every runner it moved
        charged = {
            (move["details"].get("playIndex"), credit["player"]["id"], credit["credit"])
            for move in play["runners"]
            for credit in move.get("credits") or []
            if credit["credit"] in _ERRORS
        }
        # an error that moves nobody, such as a dropped foul, is only a line of the at-bat; others are listed twice
        alone = {e.get("index") for e in play["playEvents"] if e["details"].get("eventType") == "error"}
        errors[fielding] += len(charged) + len(alone - {index for index, _, _ in charged})
    return {side: {**lines[side], "e": errors[side]} for side in _SIDES}


def feed_box_lines(payload: dict[str, Any]) -> Lines:
    """The same lines from the payload's own box score.

    Args:
        payload: A ``/game/{pk}/feed/live`` body.

    Returns:
        Both teams' :data:`MLB_BATTING` stats plus ``e``.
    """
    ids = _team_ids(payload)
    box = payload["liveData"]["boxscore"]["teams"]
    lines: Lines = {}
    for side in _SIDES:
        team = box.get(side) or {}
        team_id = (team.get("team") or {}).get("id")
        if not _valid_id(team_id) or team_id != ids[side]:
            raise ValueError(f"mismatched {side} MLB team ID")
        totals = dict.fromkeys(MLB_BATTING, 0)
        seen: set[int] = set()
        # Validate before a numeric dataframe can truncate fractions or sum nulls as zero.
        for player in (team.get("players") or {}).values():
            batting = (player.get("stats") or {}).get("batting")
            if batting is None or batting == {}:  # An unused reserve or pitcher may have no batting line.
                continue
            if not isinstance(batting, dict):
                raise ValueError(f"invalid {side} batting line")
            player_id = (player.get("person") or {}).get("id")
            if not _valid_id(player_id) or player_id in seen:
                raise ValueError(f"invalid or repeated {side} batter ID")
            seen.add(player_id)
            for key, name in MLB_BATTING.items():
                try:
                    totals[key] += _count(batting.get(name))
                except ValueError as exc:
                    raise ValueError(f"invalid {side} batter {player_id} {name}") from exc
        if not seen or not totals["pa"]:
            raise ValueError(f"missing {side} batting lines")
        stats = team.get("teamStats") or {}
        official = stats.get("batting") or {}
        for key, name in MLB_BATTING.items():
            if name in official and _count(official[name]) != totals[key]:
                raise ValueError(f"{side} {name} differs from MLB team total")
        errors = (stats.get("fielding") or {}).get("errors")
        if errors is None:
            raise ValueError(f"missing {side} fielding errors")
        lines[side] = {**totals, "e": _count(errors)}
    return lines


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
            if group.get("name") != "batting":
                continue
            stats = group.get("stats") or []
            values = {s["name"]: s.get("displayValue") for s in stats}
            if len(values) != len(stats):
                raise ValueError("duplicate ESPN batting statistic")
            if "atBats" in values:
                side = team.get("homeAway")
                if side not in _SIDES or side in out:
                    raise ValueError("ambiguous ESPN batting side")
                out[side] = {k: _count(values[v]) for k, v in ESPN_BATTING.items() if values.get(v) not in (None, "")}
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
        line = {}
        for stat in stats:
            if stat["statId"] in names and stat.get("value") is not None:
                key = names[stat["statId"]]
                if key in line:
                    raise ValueError("duplicate Yahoo team statistic")
                line[key] = _count(stat["value"])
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
        if not isinstance(top, bool) or not isinstance(text, str):
            raise ValueError("invalid company play side or text")
        line = lines["away" if top else "home"]
        kind = batter_result(text)
        if kind:
            _add(line, kind)
        line["sb"] += len(re.findall(r"\bstole\b", text))
        line["cs"] += len(re.findall(r"\bcaught stealing\b", text))
    if any("ab" not in line for line in lines.values()):
        raise ValueError("missing company batting results")
    lines["away"]["r"], lines["home"]["r"] = map(_count, score)
    return _sides(lines, ("ab", "r", "h", "2b", "3b", "hr", "bb", "so", "hbp", "sb", "cs"))


def _last_pitches(pitches: pl.DataFrame) -> pl.DataFrame:
    keys = ["at_bat_number", "pitch_number"]
    if pitches.is_empty():
        raise ValueError("missing Statcast pitches")
    if "game_pk" in pitches and (pitches["game_pk"].null_count() or pitches["game_pk"].n_unique() != 1):
        raise ValueError("expected one Statcast game")
    for key in keys:
        if not pitches.schema[key].is_integer() or pitches[key].null_count() or pitches[key].min() <= 0:
            raise ValueError(f"invalid Statcast {key}")
    if pitches.select(keys).is_duplicated().any():
        raise ValueError("ambiguous Statcast pitch order")
    half = pl.col("inning_topbot")
    invalid = ~half.is_in(["Top", "Bot"]).fill_null(False) | (half.n_unique().over("at_bat_number") != 1)
    if pitches.filter(invalid).height:
        raise ValueError("invalid Statcast half-inning")
    return pitches.sort(keys).group_by("at_bat_number", maintain_order=True).last()


def statcast_lines(pitches: pl.DataFrame) -> Lines:
    """Team batting lines from one game of Baseball Savant pitches.

    Args:
        pitches: Savant rows with ``events``, ``inning_topbot``, ``at_bat_number``, ``pitch_number``,
            ``post_away_score`` and ``post_home_score``.

    Returns:
        ``ab``, ``r``, ``h``, ``2b``, ``3b``, ``hr``, ``bb``, ``so`` and ``hbp`` per side.

    Raises:
        ValueError: Ambiguous ordering, mixed games, invalid sides, unknown results or missing final scores.
    """
    last = _last_pitches(pitches)
    lines: dict[str, Counter[str]] = {side: Counter() for side in _SIDES}
    for row in last.iter_rows(named=True):
        if row["events"] not in _STATCAST:
            raise ValueError("unknown or missing Statcast result")
        kind = _STATCAST[row["events"]]
        if kind:
            _add(lines["away" if row["inning_topbot"] == "Top" else "home"], kind)
    # An earlier running score can be corrected. Never combine two unrelated maxima.
    for side in _SIDES:
        lines[side]["r"] = _count(last[f"post_{side}_score"][-1])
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
