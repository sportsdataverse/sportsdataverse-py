"""Defensive box score from the stats.ncaa.org play-by-play.

The site's individual pages carry tackles and sacks for recent seasons only, and never tackles for loss,
quarterback hurries, forced fumbles or fumble recoveries. The play text names all of them, so
:func:`cfb_ncaa_player_defense` counts them from :func:`~sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp`'s
frame, on the credits the official team totals of the 2014 to 2019 seasons follow.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_pbp import (
    _CLOCK_RE,
    _FUMBLE_RE,
    _MARKER_TYPES,
    _RECOVERED_BY_RE,
    _REVIEW_RE,
    _tackler_match,
)
from sportsdataverse._codegen_runtime import _as_pandas

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["PLAYER_DEFENSE_SCHEMA", "cfb_ncaa_player_defense"]

_COUNTS = (
    "solo_tfl",
    "assist_tfl",
    "tfl",
    "tfl_yards",
    "sacks",
    "sack_yards",
    "qb_hurries",
    "pass_breakups",
    "forced_fumbles",
    "fumble_recoveries",
)
_HALVES = ("tfl", "tfl_yards", "sacks", "sack_yards")

# the play columns the credits are read from; release files built before fumble_recovered_by existed lack some
_NEEDED = (
    "contest_id",
    "offense",
    "play_type",
    "play_text",
    "yards_gained",
    "no_play",
    "turnover_type",
    "tackler_1",
    "tackler_2",
    "hurrier_1",
    "hurrier_2",
    "broken_up_by",
    "forced_by",
    "fumble_recovered_by",
    "fumble_recovery_team",
)

PLAYER_DEFENSE_SCHEMA: dict[str, Any] = {
    "contest_id": pl.Utf8,
    "team": pl.Utf8,
    "player": pl.Utf8,
    **{c: pl.Float64 if c in _HALVES else pl.Int64 for c in _COUNTS},
}

_KICKS = ("kickoff", "punt")
_INTERCEPTED_RE = re.compile(r"\bintercept", re.IGNORECASE)
_TEAM_NAMES = ("team", "tm")


def _ball_holders(play: dict[str, Any], text: str, other: dict[str, str]) -> list[tuple[int, str]]:
    """``(position in the text, team with the ball from there on)``, in order."""
    offense = play["offense"]
    # a kickoff sits in the drive of the team that receives it, a punt in the drive of the team that kicks it
    held = [(0, other[offense] if play["play_type"] == "punt" else offense)]
    picked = _INTERCEPTED_RE.search(text)
    if picked and play["play_type"] not in _KICKS:
        held.append((picked.start(), other[offense]))
    recoveries = list(_RECOVERED_BY_RE.finditer(text))
    if recoveries and play["fumble_recovery_team"]:
        held.append((recoveries[-1].start(), play["fumble_recovery_team"]))
    return sorted(held, key=lambda change: change[0])


def _holder_at(held: list[tuple[int, str]], position: int) -> str:
    # The offense or receiving team always holds the ball at position zero.
    return next(team for start, team in reversed(held) if start <= position)


def _stop_credits(play: dict[str, Any], tacklers: list[str]) -> list[tuple[str, str, float]]:
    """``(player, stat, amount)`` for a tackle for loss, a sack or both."""
    is_sack = play["play_type"] == "sack"
    lost = max(-(play["yards_gained"] or 0), 0)
    if play["play_type"] not in ("rush", "pass", "sack") or play["turnover_type"] == "interception":
        return []
    out: list[tuple[str, str, float]] = []
    # with no tackler named, the man who knocked the ball loose made the stop
    stoppers = tacklers or [t for t in (play["forced_by"],) if t]
    share = 1 / max(len(stoppers), 1)
    for player in stoppers:
        if lost:
            out += [
                (player, "solo_tfl" if share == 1 else "assist_tfl", 1),
                (player, "tfl", share),
                (player, "tfl_yards", lost * share),
            ]
        if is_sack:
            out += [(player, "sacks", share), (player, "sack_yards", lost * share)]
    return out


def _fumble_credits(
    play: dict[str, Any], defense: str, tacklers: list[str], text: str
) -> list[tuple[str, str | None, str, float]]:
    """``(team, player, stat, amount)`` for a fumble, ``defense`` being the team without the ball at the time."""
    out: list[tuple[str, str | None, str, float]] = []
    if play["forced_by"]:
        out.append((defense, play["forced_by"], "forced_fumbles", 1))
    elif play["play_type"] == "sack" and len(tacklers) == 1 and "fumble by" in text:
        # a sack's text (2 of 186 aside) names no forcer, and the official totals give it to the sacker
        out.append((defense, tacklers[0], "forced_fumbles", 1))
    if play["fumble_recovery_team"] == defense:
        out.append((defense, play["fumble_recovered_by"], "fumble_recoveries", 1))
    return out


def _play_credits(play: dict[str, Any], other: dict[str, str]) -> list[tuple[str, str | None, str, float]]:
    """``(team, player, stat, amount)`` for everything one play credits to a defender."""
    defense = other[play["offense"]]
    text = _REVIEW_RE.split(_CLOCK_RE.sub("", play["play_text"] or ""), maxsplit=1)[0]
    held = _ball_holders(play, text, other)
    fumble = _FUMBLE_RE.search(text)
    group = _tackler_match(text)
    # a defender brought down with the recovered ball: his tackler plays offense
    stopped = group is not None and _holder_at(held, group.start()) == play["offense"]
    tacklers = [t for t in (play["tackler_1"], play["tackler_2"]) if t and stopped]

    out: list[tuple[str, str | None, str, float]] = [(defense, *c) for c in _stop_credits(play, tacklers)]
    for key, stat in (("hurrier_1", "qb_hurries"), ("hurrier_2", "qb_hurries"), ("broken_up_by", "pass_breakups")):
        if play[key]:
            out.append((defense, play[key], stat, 1))
    if fumble:
        out += _fumble_credits(play, other[_holder_at(held, fumble.start())], tacklers, text)
    return out


def cfb_ncaa_player_defense(
    pbp: pl.DataFrame,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Tackles for loss, sacks, hurries, breakups, forced fumbles and recoveries per player, from the play text.

    One row per player credited with at least one of them in a game. The credits follow the official
    scoring, and match the official team totals of 180 games from 2014 to 2019 in 92 to 99 percent of
    team-games, by statistic. Where they differ, the text usually names nobody or the box was corrected later.

    * A tackle for loss is a rush, completion or sack that lost yards. Two tacklers get an assisted one each,
      worth half in ``tfl`` and ``tfl_yards``. Sacks are shared the same way.
    * The sacker is credited with the fumble when the text of a sack names nobody else, as the official box does.
    * A recovery counts only when the ball changed hands. On kickoffs, punts and returns the credits go by the
      team that had the ball at the fumble, so kick coverage and turnover returns are included.
    * Plays wiped out by a penalty count for nothing. Credits the text gives to nobody by name, to "TEAM" or
      to the school ("(New Haven)") are on a ``TEAM`` row.

    Tackles are not counted: the text and the official box differ by a tackle or two in most games.

    Args:
        pbp: Play frame of one or more games, from
            :func:`~sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp` with its ``contest_id`` given.
        return_as_pandas: Return a ``pandas.DataFrame`` instead of ``polars``.

    Returns:
        One row per game, team and credited player, in order of the first credit. Names are as the page prints
        them. A game whose drives do not name two teams has no rows.

        |col_name          |types   |
        |:-----------------|:-------|
        |contest_id        |str     |
        |team              |str     |
        |player            |str     |
        |solo_tfl          |int     |
        |assist_tfl        |int     |
        |tfl               |float   |
        |tfl_yards         |float   |
        |sacks             |float   |
        |sack_yards        |float   |
        |qb_hurries        |int     |
        |pass_breakups     |int     |
        |forced_fumbles    |int     |
        |fumble_recoveries |int     |

    Raises:
        ValueError: ``pbp`` lacks a column the credits are read from, as release files built by an older
            version do.

    Example:
        Quick start::

            from sportsdataverse.cfb import cfb_ncaa_player_defense, parse_cfb_ncaa_pbp
            pbp = parse_cfb_ncaa_pbp(open("contest_5362535.html").read(), contest_id=5362535)
            cfb_ncaa_player_defense(pbp).sort("tfl", descending=True)

        Team totals::

            cfb_ncaa_player_defense(pbp).group_by("team").sum()

    See Also:
        * `cfbfastR`_ -- ESPN-sourced college-football play-by-play and box scores (R)

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"pbp needs the columns of parse_cfb_ncaa_pbp(); missing: {', '.join(missing)}")
    totals: dict[tuple[str | None, str, str], dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for game in pbp.partition_by("contest_id", maintain_order=True):
        teams = [t for t in game.get_column("offense").unique(maintain_order=True) if t]
        if len(teams) != 2:
            continue
        other = {teams[0]: teams[1], teams[1]: teams[0]}
        for play in game.iter_rows(named=True):
            if play["offense"] is None or play["no_play"] or play["play_type"] in _MARKER_TYPES:
                continue
            for team, player, stat, amount in _play_credits(play, other):
                name = "TEAM" if player is None or player in other or player.lower() in _TEAM_NAMES else player
                totals[play["contest_id"], team, name][stat] += amount
    rows = [
        {
            "contest_id": contest_id,
            "team": team,
            "player": player,
            **{c: stats.get(c, 0) if c in _HALVES else int(stats.get(c, 0)) for c in _COUNTS},
        }
        for (contest_id, team, player), stats in totals.items()
    ]
    df = pl.DataFrame(rows, schema=PLAYER_DEFENSE_SCHEMA)
    return _as_pandas(df) if return_as_pandas else df
