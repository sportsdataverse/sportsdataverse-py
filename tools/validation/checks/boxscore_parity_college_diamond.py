"""College baseball and softball plays against a second company's box: ESPN's.

``boxscore_parity_sources`` grades ``ncaa_baseball_pbp`` against the NCAA's own individual stats page. This module
puts an ESPN ``summary`` payload (``sports/baseball/{college-baseball,college-softball}/summary``) on the same keys:

* :func:`espn_box` -- ESPN's team and batter box, on the keys of ``ncaa_baseball_box``.
* :func:`espn_plays` -- ESPN's own play rows. They carry the school scorer's wording, so the stats.ncaa.org parser
  reads them, and ESPN adds its own count of outs, which the text can be graded on.
* :func:`grade_outs` -- the parser's outs against ESPN's count, play by play.

The two boxes come from different companies but can start from the same scorer's file, so agreement shows that the
plays add up, not that the scorer was right.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

import polars as pl

from sportsdataverse.baseball.college_baseball.college_baseball_ncaa_pbp import decompose_college_baseball_plays
from tools.validation.checks.boxscore_parity_sources import _surname

c = pl.col

#: Our stat name -> ESPN's name in ``boxscore.teams[].statistics[name=batting]``.
ESPN_TEAM = {
    **{"ab": "atBats", "r": "runs", "h": "hits", "2b": "doubles", "3b": "triples", "hr": "homeRuns", "rbi": "RBIs"},
    **{"bb": "walks", "hbp": "hitByPitch", "k": "strikeouts", "sf": "sacFlies", "sh": "sacHits"},
    **{"sb": "stolenBases", "cs": "caughtStealing"},
}
#: Our stat name -> ESPN's column in ``boxscore.players[].statistics[type=batting]``.
ESPN_PLAYER = {"ab": "AB", "r": "R", "h": "H", "hr": "HR", "rbi": "RBI", "bb": "BB", "k": "K"}


_ESPN_NAME = r"[A-Z]\. [A-Z][\w.'\u2019-]*(?: [A-Z][\w.'\u2019-]*)*"
#: ESPN writes its own play text for the softball games it scores pitch by pitch (2022 on: "A. Yoder to second"). Each
#: pair turns one of its phrases into the school scorer's.
_ESPN_WORDING = [
    (re.compile(p), r)
    for p, r in (
        # "homered to center, C. Fagan, E. Ritter and J. Bailey scored": three runs
        (rf"({_ESPN_NAME}),? and (?={_ESPN_NAME} scored)", r"\1 scored, "),
        (rf"(?<=, )({_ESPN_NAME}), (?={_ESPN_NAME} scored)", r"\1 scored, "),
        (rf"(?<=on error)\. (?={_ESPN_NAME} (?:scored|advanced|out)\b)", "; "),
        (rf"^({_ESPN_NAME}) safe (?:at \w+ )?on (?=(?:throwing |fielding )?error\b)", r"\1 reached on a "),
        (r"\bpicked off (first|second|third)\b", r"out at \1, picked off"),
        (rf", (?={_ESPN_NAME} (?: ?out|to|scored|tagged|safe|advanced|doubled)\b)", "; "),
        (rf"((?:^|; ){_ESPN_NAME}) to (second|third)\b", r"\1 advanced to \2"),
        (r"\btagged out at\b|  out at\b", " out at"),
        (r"\bdoubled off (first|second|third)\b", r"out at \1"),
        (r"\breached on (?:an? )?(?:bunt|infield) single\b", "singled"),
        (r"\breached fielder's choice\b", "reached on a fielder's choice"),
        (r"\bsacrificed\b[^,;]*, safe at first on (error[^,;.]*)", r"reached on a \1, SAC, bunt"),
        (r"\bsafe at first on\b", "reached on a"),
        (r"\bsacrificed\b|\bhit sacrifice bunt\b", "grounded out, SAC, bunt"),
        (r"\bautomatic out (first|second|third)\b", r"out at \1"),
        (r"\bcaught stealing ?(second|third|home)\b", r"out at \1, caught stealing"),
        (r" on runner's fielder's choice\b", ""),
        (r"\bhit (?=sacrifice fly\b)", "hit a "),
        (r"^(?:- )?(?:[A-Z]{1,2} )?(\S+) relieved pitcher\.$", r"\1 to p."),
        (r"^(\S+) catching\.$", r"\1 to c."),
        (
            r"^(\S+) (?:in|at) ((?:left|center|right) field|first base|second base|third base|shortstop)\.$",
            r"\1 to dh.",
        ),
        (r"^(.+) hit for .*$", r"\1 pinch hit for X."),
        (r"^(.+) ran for .*$", r"\1 pinch ran for X."),
    )
]


def _scorer_wording(text: str) -> str:
    for pattern, replacement in _ESPN_WORDING:
        text = pattern.sub(replacement, text)
    return text


def _whole(value: Any) -> "int | None":
    text = str(value if value is not None else "")
    return int(text) if text.isdigit() else None


def _sides(payload: Mapping[str, Any]) -> "dict[str, str]":
    """ESPN team id -> ``home`` / ``away``."""
    competitions = payload["header"]["competitions"]
    if len(competitions) != 1:
        raise ValueError("expected one ESPN competition")
    sides = {}
    for entry in competitions[0]["competitors"]:
        team_id = str(entry["team"].get("id"))
        side = entry.get("homeAway")
        if not _whole(team_id) or team_id in sides or side not in ("home", "away") or side in sides.values():
            raise ValueError("ambiguous ESPN team or side")
        sides[team_id] = side
    if len(sides) != 2:
        raise ValueError("expected home and away competitors")
    return sides


def _batter_lines(block: dict, game_id: str, side: str) -> list[dict]:
    labels = block.get("names") or []
    if not isinstance(labels, list) or not all(isinstance(label, str) for label in labels):
        raise ValueError("invalid ESPN player labels")
    if len(labels) != len(set(labels)):
        raise ValueError("duplicate ESPN player statistic")
    players = []
    for athlete in block.get("athletes") or []:
        values = athlete.get("stats") or []
        # A missing middle cell shifts every subsequent batting total.
        if values and (not isinstance(values, list) or len(values) != len(labels)):
            raise ValueError("misaligned ESPN batting columns")
        got = dict(zip(labels, values, strict=False))
        row = {k: _whole(got.get(v)) for k, v in ESPN_PLAYER.items()}
        name = (athlete.get("athlete") or {}).get("displayName")
        # The redundant H-AB display catches a shifted cell even when the row length is unchanged.
        compact = re.fullmatch(r"([0-9]+)-([0-9]+)", str(got.get("H-AB")))
        if compact and (row["h"] not in (None, int(compact[1])) or row["ab"] not in (None, int(compact[2]))):
            raise ValueError(f"{game_id} {side} {name}: ESPN H-AB contradicts batting columns")
        players.append({"game_id": game_id, "team_id": side, "name": name, **row})
    return players


def _check_hits(row: dict, got: dict, game_id: str, side: str) -> None:
    """Only check equations with all inputs present. An absent double count is not a zero."""
    h, ab = row["h"], row["ab"]
    if h is not None and ab is not None and h > ab:
        raise ValueError(f"{game_id} {side}: ESPN hits exceed at-bats")
    doubles, triples, homers = row["2b"], row["3b"], row["hr"]
    if None in (doubles, triples, homers):
        return
    extra = doubles + triples + homers
    if (h is not None and extra > h) or _whole(got.get("extraBaseHits")) not in (None, extra):
        raise ValueError(f"{game_id} {side}: inconsistent ESPN extra-base hits")
    if h is not None and _whole(got.get("totalBases")) not in (None, h + doubles + 2 * triples + 3 * homers):
        raise ValueError(f"{game_id} {side}: inconsistent ESPN total bases")


def _check_totals(team: dict, players: list[dict]) -> None:
    # Check before surname filtering so namesakes and pinch runners still contribute.
    for stat in ESPN_PLAYER:
        if team[stat] is None or not players:
            continue
        values = [p[stat] for p in players if p[stat] is not None]
        total = sum(values)
        # Missing cells prevent proving a shortfall, but cannot explain an excess.
        if total > team[stat] or (len(values) == len(players) and total < team[stat]):
            raise ValueError(
                f"{team['game_id']} {team['team_id']} {stat}: ESPN batters sum to {total}, team has {team[stat]}"
            )


def espn_box(payload: Mapping[str, Any], game_id: str) -> "tuple[pl.DataFrame, pl.DataFrame]":
    """ESPN's team and batter box for one game.

    Args:
        payload: Raw ``summary`` payload.
        game_id: Id to stamp on every row (the stats.ncaa.org contest id when grading NCAA plays).

    Returns:
        ``(team, player)``; ``team_id`` is ``home`` or ``away`` and ``player_id`` the folded last name. Teammates who
        share a last name are left out of the player frame, since the plays cannot tell them apart. A side ESPN has
        no box for is absent, and ``sf`` / ``sh`` are null when ESPN counts none for either side.

    Raises:
        ValueError: Ambiguous teams, duplicate lines, shifted columns or contradictory batting totals.
    """
    sides, players = _sides(payload), []
    box = payload.get("boxscore") or {}
    by_side = {}
    for t in box.get("teams") or []:
        for group in t.get("statistics") or []:
            if group.get("name") != "batting" or not (batting := group.get("stats")):
                continue
            side = sides[str(t["team"]["id"])]
            if side in by_side:
                raise ValueError("duplicate ESPN batting line")
            got = {s["name"]: s.get("displayValue") for s in batting}
            if len(got) != len(batting):
                raise ValueError("duplicate ESPN team statistic")
            row = {k: _whole(got.get(v)) for k, v in ESPN_TEAM.items()}
            _check_hits(row, got, game_id, side)
            by_side[side] = {"game_id": game_id, "team_id": side, **row}
    seen = set()
    for t in box.get("players") or []:
        for block in t.get("statistics") or []:
            if block.get("type") != "batting":
                continue
            side = sides[str(t["team"]["id"])]
            if side in seen:
                raise ValueError(f"{game_id} {side}: duplicate ESPN batter block")
            seen.add(side)
            lines = _batter_lines(block, game_id, side)
            if side in by_side:
                _check_totals(by_side[side], lines)
            players.extend(lines)
    key = {"game_id": pl.String, "team_id": pl.String}
    team = pl.DataFrame(list(by_side.values()), schema={**key, **dict.fromkeys(ESPN_TEAM, pl.Int64)})
    if (((payload.get("header") or {}).get("season") or {}).get("year") or 0) >= 2020:
        # ESPN prints 0 for every sacrifice since then: a game with none on either side is unchecked, not zero
        team = team.with_columns(pl.when(c(k).sum() > 0).then(c(k)).alias(k) for k in ("sf", "sh"))
    player = pl.DataFrame(players, schema={**key, "name": pl.String, **dict.fromkeys(ESPN_PLAYER, pl.Int64)})
    player = (
        player.with_columns(player_id=_surname(c("name")))
        .filter(c("player_id").is_not_null() & (pl.len().over("game_id", "team_id", "player_id") == 1))
        .select("game_id", "team_id", "player_id", *ESPN_PLAYER)
    )
    return team, player


def _inning_marker(plays: list[dict[str, Any]], index: int) -> bool:
    """ESPN softball sometimes emits a null description at the side change."""
    p = plays[index]
    if (
        index == 0
        or index + 1 >= len(plays)
        or "text" not in p
        or p["text"] is not None
        or _whole(p.get("outs")) != 0
        or plays[index + 1].get("period") != p.get("period")
    ):
        return False
    prev = plays[index - 1]
    period = p.get("period") or {}
    before = prev.get("period") or {}
    if before == period:
        return _whole(prev.get("outs")) == 0 and bool(
            re.fullmatch(r".+ in (?:left|right|center) field[.]", str(prev.get("text")))
        )
    inning = _whole(period.get("number"))
    if not inning or _whole(prev.get("outs")) != 3:
        return False
    top = period.get("type") == "Top"
    return before.get("type") == ("Bottom" if top else "Top") and _whole(before.get("number")) == inning - int(top)


def espn_plays(payload: Mapping[str, Any], game_id: str) -> pl.DataFrame:
    """ESPN's play rows read by the stats.ncaa.org play parser.

    Args:
        payload: Raw ``summary`` payload.
        game_id: Id to stamp on every row.

    Returns:
        The parser's frame (``batting`` / ``fielding`` are ``home`` / ``away``) plus ``espn_outs``, ESPN's count of
        outs in the half-inning beside the play. Empty when the game has no plays.
    """
    rows, outs = [], []
    plays = payload.get("plays") or []
    for i, p in enumerate(plays):
        half = str((p.get("period") or {}).get("type") or "").lower()
        if (p.get("type") or {}).get("text") != "Play Result":
            continue
        if not isinstance(p.get("text"), str) or not p["text"].strip():
            if (
                half in ("top", "bottom")
                and _whole((p.get("period") or {}).get("number"))
                and _inning_marker(plays, i)
                and all(
                    _whole(p.get(k)) is not None and p[k] == plays[i - 1].get(k) for k in ("awayScore", "homeScore")
                )
            ):
                continue
            raise ValueError(f"{game_id}: missing ESPN Play Result text")
        inning = _whole((p.get("period") or {}).get("number"))
        if half not in ("top", "bottom") or not inning:
            raise ValueError("invalid ESPN half-inning")
        away = half == "top"
        rows.append(
            {
                "contest_id": game_id,
                "inning": inning,
                "inning_top_bot": "top" if away else "bot",
                "batting": "away" if away else "home",
                "fielding": "home" if away else "away",
                "score_away": p.get("awayScore"),
                "score_home": p.get("homeScore"),
                "description": _scorer_wording(p["text"]),
            }
        )
        outs.append(_whole(p.get("outs")))
    return decompose_college_baseball_plays(rows).with_columns(pl.Series("espn_outs", outs, dtype=pl.Int64))


def grade_outs(plays: pl.DataFrame) -> pl.DataFrame:
    """The parser's outs against ESPN's own count, one row per play.

    ESPN shows the outs *before* the play in most games (never above two) and *after* it in the 2026 softball feed
    (up to three), so each game is read by the largest count it reaches. A roster row may say 0, or follow the third
    out, so it is left out of the count and not graded; an out hidden in one shows up on the play before it.

    Args:
        plays: One or more games from :func:`espn_plays`.

    Returns:
        ``plays`` plus ``espn_change`` (the outs ESPN's count moves by; a half-inning's last play takes it to three,
        and the game's last half-inning may stop short, so its last play is null) and ``outs_ok``.

    Raises:
        ValueError: A non-substitution play lacks a whole out count from zero through three.
    """
    half = ["contest_id", "inning", "inning_top_bot"]
    order = pl.struct("inning", bottom=c("inning_top_bot") == "bot")
    last_half = order == order.max().over("contest_id")
    # A substitution can carry an unrelated count, including three. It must
    # neither pick the game's convention nor bridge a missing actual count.
    live = c("play_type").ne_missing(pl.lit("substitution"))
    if plays.filter(live & ~c("espn_outs").is_in([0, 1, 2, 3]).fill_null(False)).height:
        raise ValueError("invalid ESPN outs on a live play")
    observed = pl.when(live).then(c("espn_outs"))
    count = observed.cum_max().over(half)
    following = count.shift(-1).backward_fill().over(half)
    before = pl.when(following.is_not_null() | last_half).then(following).otherwise(3) - count
    after = count - count.forward_fill().shift(1).over(half).fill_null(0)
    return plays.with_columns(
        espn_change=pl.when(observed.max().over("contest_id") == 3).then(after).otherwise(before)
    ).with_columns(outs_ok=c("espn_change") == c("outs_on_play"))
