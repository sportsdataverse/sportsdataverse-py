"""Parsers for the generated ProA wrappers (BARMER 2. Basketball Bundesliga, Germany's second division).

Two halves. :func:`record_for`, :func:`packets` and :func:`check_game` are the runtime's: they turn an answer into a
record and refuse one that is not what was asked for. The public ``parse_proa_*`` turn a record into a frame, polars by
default, pandas with ``return_as_pandas=True``; an empty or missing record gives zero rows with the same columns.

**The game's history** is a list of arrays whose first element is the kind: 0 score, 1 play, 2 team totals, 3 period
mark, 4 player box line, 7 five on court at a period start, 8 a team's players or the id of
a player line taken back (both only in a few games of 2014-15), 20 end mark, ``"99"`` notice. The names of the codes below are
the ones the live page's own script prints, in English. Read from the data instead: foul codes 1 and 7, which that script
does not name (:data:`FOULS`), and a shot without a result, which a block follows every time.

**Dtypes** are pinned by column name, never sampled; every id is ``Int64``.
"""

from __future__ import annotations

import json
import math
import re
import warnings
from collections import Counter
from datetime import date, datetime, timedelta
from typing import Any, TypeAlias
from collections.abc import Callable, Sequence

import pandas as pd
import polars as pl
from bs4 import BeautifulSoup
from sportsdataverse._codegen_runtime import _as_pandas

__all__ = [
    "parse_proa_box_players",
    "parse_proa_box_teams",
    "parse_proa_game",
    "parse_proa_pbp",
    "parse_proa_periods",
    "parse_proa_player",
    "parse_proa_player_games",
    "parse_proa_roster",
    "parse_proa_schedule",
    "parse_proa_shots",
    "parse_proa_standings",
    "parse_proa_team_players",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
Row = dict[str, Any]
Spec = dict[str, Any]
INT, F, S, B, D = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date

#: History kind -> the array lengths it comes in. A player line has no rebound split (25 values) in 2014-15 and 2015-16.
#: The five on court (7) can list fewer than five. Kinds 5, 6 and 8 take back a score, a play or a player while a game is
#: live; a finished game's history has none, but for an 8 in a few games of 2014-15.
KINDS: dict[int, tuple[int, ...]] = {
    0: (6,),
    1: (18,),
    2: (21,),
    3: (7,),
    4: (25, 28),
    7: (3, 4, 5, 6, 7, 8),
    8: tuple(range(2, 24)),
    20: (1,),
}
#: End marks (kind 20) in one whole history.
END_MARKS = 7
PERIOD_MARKS = {0: "period_start", 1: "period_end", 2: "game_end"}
SHOT_TYPES = {51: "jump_shot", 52: "layup", 53: "dunk", 54: "alley_oop", 55: "tip_in"}
#: Codes 1 and 7 have no name in the site's script. The box score counts every code 1 as a turnover of the player who
#: fouled; code 7 is nearly every other foul. Code 2, the script's personal foul, was in no game checked.
FOULS = {
    1: "offensive",
    2: "personal",
    3: "technical",
    4: "unsportsmanlike",
    5: "disqualifying",
    7: "personal",
    19: "bench",
}
TURNOVERS = {
    10: "three_seconds",
    11: "ball_handling",
    12: "bad_pass",
    13: "out_of_bounds",
    14: "traveling",
    15: "backcourt",
    16: "five_seconds",
    17: "eight_seconds",
    18: "shot_clock",
}
#: Play code -> event name (shots add ``_made`` / ``_missed``, rebounds ``_defensive`` / ``_offensive``).
EVENTS = {
    0: "jump_ball_won",
    1: "jump_ball",
    2: "free_throw",
    3: "two",
    4: "three",
    5: "foul",
    6: "foul_drawn",
    7: "rebound",
    8: "rebound",
    9: "turnover",
    10: "steal",
    11: "block",
    12: "timeout",
    13: "substitution",
    14: "foul",
    15: "turnover",
}
POINTS = {2: 1, 3: 2, 4: 3}
#: Widths, in the site's units, of the two drawings shots were entered on. Each is a 15 m wide half court.
CANVASES = (280, 470)


class _NotParsed(Exception):
    """The answer is not the one asked for. ``empty``: it is the right one and holds nothing (``NoDataError``)."""

    def __init__(self, msg: str, *, empty: bool = False) -> None:
        super().__init__(msg)
        self.empty = empty


def _need(cond: Any, msg: str, *, empty: bool = False) -> None:
    if not cond:
        raise _NotParsed(msg, empty=empty)


def season_label(season: int) -> str:
    """The site's label of a season END year.

    Args:
        season: season END year (2026 = 2025-26).

    Returns:
        The label the site's season form takes, ``2025/2026``.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa.proa_parsers import season_label

            season_label(2026)
    """
    return f"{season - 1}/{season}"


# ----------------------------------------------------------------------------------- the game
def packets(body: str, game_id: int) -> list[list[Any]]:
    """The arrays of one socket.io polling answer.

    Args:
        body: the answer's text, its packets separated by the record separator (U+001E).
        game_id: the game asked for.

    Returns:
        The arrays in the order sent, end marks included; pings, standings, notices and other games' updates are left
        out. Every visitor gets the updates of a game that is being played.

    Raises:
        _NotParsed: a packet of an unknown kind or shape. The runtime raises it as ``AssetFetchError``.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa.proa_parsers import packets

            packets('42["2005820",[20]]', 2005820)
    """
    rows: list[list[Any]] = []
    for packet in body.split("\x1e"):
        if packet == "2" or packet.startswith("40"):  # a ping, the connect answer
            continue
        _need(packet.startswith("42"), f"unknown socket.io packet {packet[:20]!r}")
        event, *data = json.loads(packet[2:])
        if str(event).startswith("forecastTable"):  # the current standings, sent to every visitor
            continue
        # a live game's update, sent to every visitor, its id as text or, from 2022-23 on, as a number; any other
        # spelling of an id is refused below, and so is the number of the game asked for
        if type(event) in (str, int) and str(event) != str(game_id) and re.fullmatch(r"[1-9][0-9]*", str(event)):
            continue
        _need(event == str(game_id), f"a packet of {event!r}, not of game {game_id}")
        _need(len(data) == 1, f"a packet with {len(data)} values")
        if data[0] != "99" and not (isinstance(data[0], list) and data[0][:1] == ["99"]):
            _need(isinstance(data[0], list) and data[0], "a packet that is not a list")
            rows.append(data[0])
    return rows


def is_complete(rows: list[list[Any]]) -> bool:
    """Whether every end mark of a history has arrived.

    Args:
        rows: the arrays read so far, from :func:`packets`.

    Returns:
        True once :data:`END_MARKS` end marks are there.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa.proa_parsers import is_complete

            is_complete([[20]] * 7)
    """
    return sum(r == [20] for r in rows) >= END_MARKS


def _known(rows: list[list[Any]]) -> None:
    for r in rows:
        _need(r[0] in KINDS and len(r) in KINDS[r[0]], f"unknown history row {r[:4]} with {len(r)} values")


def first_copy(rows: list[list[Any]]) -> list[list[Any]]:
    """A history without the plays that the site sends a second time after the final whistle.

    About one game in six of 2015-16 is like that: after the whistle come the last plays, or all of them, once more under
    new ids, up to a second whistle. Only the scores of the period marks differ, and those of the second copy count when they
    add up to the box score.

    Args:
        rows: the whole history, from :func:`packets`.

    Returns:
        The rows without the plays and period marks after the first final whistle, and with the last score of each
        period; the same rows for any other game.

    Raises:
        _NotParsed: a play after the first whistle is not among those before it, or those before it do not add up to
            the box score. The runtime raises it as ``AssetFetchError``.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa.proa_parsers import first_copy

            first_copy([[3, 9, 4, 0, 2, 20, 18]])
    """
    _known(rows)
    ends = [i for i, r in enumerate(rows) if r[0] == 3 and r[4] == 2]
    if len(ends) < 2:
        return rows
    plays = [Counter(json.dumps(r[2:]) for r in part if r[0] == 1) for part in (rows[: ends[0]], rows[ends[0] :])]
    new = sum((plays[1] - plays[0]).values())
    _need(not new, f"{len(ends)} final whistles, and {new} plays after the first that are not a copy")
    box = _final({"history": rows})
    score = {r[2]: r[5:] for r in rows if r[0] == 3 and r[4] in (1, 2)}  # the last mark of a period, as in its table
    if tuple(map(sum, zip(*score.values()))) != box:
        score = {}
    rows = [r for i, r in enumerate(rows) if i <= ends[0] or r[0] not in (1, 3)]
    rows = [[*r[:5], *score.get(r[2], r[5:])] if r[0] == 3 and r[4] in (1, 2) else r for r in rows]
    made = _made(rows)
    _need(made == box, f"{len(ends)} final whistles, and {made} points up to the first, not {box}")
    return rows


def _made(rows: list[list[Any]]) -> tuple[int, int]:
    """The points of both teams in the plays."""
    made = Counter({1: 0, 2: 0})
    for r in rows:
        if r[0] == 1 and r[9] in POINTS and r[13] == 1:
            made[r[3]] += POINTS[r[9]]
    return made[1], made[2]


def _over(raw: Any) -> bool:
    """One final whistle, or, in a few old games, an end of the last period in its place, and no tie."""
    marks = _kind(raw, 3)
    if ends := sum(r[4] == 2 for r in marks):
        return ends == 1
    home, away = _final(raw)
    day = _de_date(raw["info"].get("date"))
    past = day is not None and day < date.today() - timedelta(days=1)  # it can still come, and be yesterday elsewhere
    last = max(
        [4, *(r[2] for r in _kind(raw, 1) + _kind(raw, 0))]
    )  # an end of the fourth quarter does not end an overtime
    return past and home != away and bool(marks) and marks[-1][2] >= last and marks[-1][3:5] == [0, 1]


def _kind(raw: Any, kind: int) -> list[list[Any]]:
    rows = raw.get("history") if isinstance(raw, dict) else None
    return [r for r in rows if isinstance(r, list) and r[:1] == [kind]] if isinstance(rows, list) else []


def _box_points(row: list[Any], ftm: int) -> int:
    """Points from the made free throws, twos and threes of a box line whose free throws start at ``ftm``."""
    return int(row[ftm]) + 2 * int(row[ftm + 3]) + 3 * int(row[ftm + 6])


def _final(raw: Any) -> tuple[int | None, int | None]:
    points = {r[2]: _box_points(r, 3) for r in _kind(raw, 2)}
    return points.get(1), points.get(2)


def _broken(r: list[Any]) -> list[str]:
    """Which fields of a play the site left empty or impossible: its kind, its team, or both."""
    # a few plays are of no team (mostly turnovers); a shot cannot be
    team = r[3] in (1, 2) or (r[3] in (0, None) and r[9] is not None and r[9] not in POINTS)
    return ["kind"] * (r[9] is None) + ["team"] * (not team)


def _warn_broken(g: _Game, play: list[Any], then: str) -> None:
    """Name a play that the site left broken, for the caller of a parser."""
    if lost := _broken(play):
        what = " and no valid ".join(lost)
        warnings.warn(
            f"ProA game {g.ctx['game_id']}: play {play[1]} has no valid {what} at the site; {then}", stacklevel=3
        )


def check_game(raw: dict[str, Any]) -> None:
    """Refuse a raw game that is unfinished, cut short, of another season or drifted.

    One play may lack its kind or have an impossible team, if the plays and the players still add up to the box score:
    the site has about a dozen such games. :func:`parse_proa_pbp` keeps the play, with that field null.

    Args:
        raw: the raw game, ``{"game_id", "init", "info", "history"}``.

    Returns:
        None: a game that passes is whole.

    Raises:
        _NotParsed: the game is not whole. The runtime raises it as ``AssetFetchError``, or as ``NoDataError`` for a
            game without live data.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import proa_game
            from sportsdataverse.basketball.proa.proa_parsers import check_game

            check_game(proa_game(game_id=2005820, return_parsed=False))
    """
    init, info = raw["init"], raw["info"]
    ids = [str((init.get(t) or {}).get("id")) for t in ("teamA", "teamB")]
    _need(all(i.isdigit() for i in ids) and ids[0] != ids[1], f"no two teams: {ids}")
    seasons = {str((init.get("game") or {}).get("season")), str(info.get("season"))}
    _need(len(seasons) == 1 and re.fullmatch(r"\d{4}/\d{4}", min(seasons)), f"no single season: {sorted(seasons)}")
    rows = [r for r in raw["history"] if r != [20]]
    _need(rows, "the game has no live data", empty=True)
    _known(rows)
    broken = [r for r in _kind(raw, 1) if _broken(r)]
    for r in _kind(raw, 1):
        _need(r[9] is None or r[9] in EVENTS, f"unknown play {r}")
        _need(r[3] is None or isinstance(r[3], int), f"unknown play {r}: its team is no number")
        _need(r[9] not in POINTS or r[13] in (0, 1, 2, None), f"unknown shot result {r}")
    for r in broken:  # the points of a made shot would be nobody's
        _need(len(broken) == 1 and len(_broken(r)) == 1, f"unknown play {r}, {len(broken)} broken plays in the game")
        _need(_broken(r) == ["kind"] or r[9] not in POINTS or r[13] != 1, f"unknown play {r}: a made shot of no team")
    _need(sorted((r[2] for r in _kind(raw, 2)), key=str) == [1, 2] and _kind(raw, 4), "no box score, or a team's twice")
    _need(_over(raw), "the game is not finished (no final whistle)")
    _need(all(len(r) == 2 or r[1] in (1, 2) for r in _kind(raw, 8)), "a list of players of no team")
    back = {r[1] for r in _kind(raw, 8) if len(r) == 2} & {r[1] for r in _kind(raw, 4)}
    _need(not back, f"player lines that the site took back: {sorted(back)}")
    for what, ids in (
        ("play", [r[1] for r in _kind(raw, 1)]),
        ("period mark", [r[1] for r in _kind(raw, 3)]),  # in a few games a mark has the id of a play
        ("box score player", [r[3] for r in _kind(raw, 4)]),
    ):
        twice = sorted((i for i, n in Counter(ids).items() if n > 1), key=str)
        _need(not twice, f"{what} ids that come twice: {twice}")
    strangers = {str(r[3]) for r in _kind(raw, 4)} - set(init.get("player") or {})
    _need(all(r[2] in (1, 2) for r in _kind(raw, 4)), "a box score player of no team")
    _need(not strangers, f"box score players who are not in the game's own list: {sorted(strangers)}")
    _de_date(info.get("date"))  # an impossible date is refused here, not in the parser
    scores = _kind(raw, 0)
    last = (scores[-1][4], scores[-1][5]) if scores else None
    _need(last == _final(raw), f"last score {last} is not the team box score {_final(raw)}")
    if broken:
        plays = [(r[3], _event(r)[2]) for r in _kind(raw, 1)]
        for what, got in (("plays", plays), ("players' points", [(r[2], _box_points(r, 7)) for r in _kind(raw, 4)])):
            total = tuple(sum(n for team, n in got if team == t) for t in (1, 2))
            _need(total == last, f"unknown play {broken[0]}, and the {what} add up to {total}, not to {last}")
    # Shots and free throws only: rebounds and fouls look alike while the clock stands at 600, as it does for half of a
    # few games. In sound games of 2014-15 to 2026-27 at most 1 in 50 comes twice, in two games with a second copy 1 in 3.
    shots = [json.dumps(r[2:]) for r in _kind(raw, 1) if r[9] in POINTS]
    again = len(shots) - len(set(shots))
    _need(again * 20 <= len(shots), f"{again} of {len(shots)} shots and free throws come twice under new ids")


def _id(v: Any) -> int | None:
    """An id as an integer; the site's 0 (unknown, or nobody) is null."""
    return (int(v) or None) if re.fullmatch(r"\d+", str(v)) else None


def _clock(seconds: Any) -> str | None:
    return f"{int(seconds) // 60:02d}:{int(seconds) % 60:02d}" if seconds is not None else None


def _real_date(text: str, form: str) -> date:
    """``text`` as a date; one no calendar has (31 February) is refused."""
    try:
        return datetime.strptime(text, form).date()
    except ValueError:
        raise _NotParsed(f"impossible date {text!r}") from None


def _de_date(text: Any) -> date | None:
    """``25.09.2026`` or ``25.09.26`` as a date; null for anything else (``N.N.``, a day or month of 00)."""
    m = re.fullmatch(r"(\d{2})\.(\d{2})\.(\d{4}|\d{2})", str(text or "").strip())
    if not m or "00" in m.groups()[:2]:
        return None
    return _real_date(m.group(0), "%d.%m.%Y" if len(m.group(3)) == 4 else "%d.%m.%y")


class _Game:
    """The parts of a raw game every game parser needs: id columns, team ids, names."""

    def __init__(self, raw: Any) -> None:
        ok = isinstance(raw, dict) and isinstance(raw.get("init"), dict) and isinstance(raw.get("info"), dict)
        self.init: Row = raw["init"] if ok else {}
        self.info: Row = raw["info"] if ok else {}
        season = str(self.info.get("season") or "")
        self.ctx: Row = {
            "game_id": raw.get("game_id") if ok else None,
            "season": int(season[-4:]) if season else None,
            "league": self.info.get("league"),
        }
        self.teams = {n: self.init.get(t) or {} for n, t in ((1, "teamA"), (2, "teamB"))}
        self.people: Row = self.init.get("player") or {}

    def side(self, n: Any) -> Row:
        return {**self.ctx, "side": {1: "home", 2: "away"}.get(n), "team_id": _id(self.teams.get(n, {}).get("id"))}

    def name(self, player: Any) -> str | None:
        return (self.people.get(str(player)) or {}).get("name") if _id(player) else None


def _warn(game: _Game, what: str, got: Any, box: Any) -> None:
    if got != box:
        warnings.warn(
            f"ProA game {game.ctx['game_id']}: the site's {what} add up to {got}, its team box score to {box}",
            stacklevel=3,
        )


def _frame(rows: list[Row], spec: Spec, columns: Sequence[str] | None, as_pandas: bool) -> Frame:
    """``rows`` with exactly ``spec``'s columns and dtypes; a documented column it lacks is a null string column."""
    full = {**spec, **{c: S for c in columns or () if c not in spec}}
    df = pl.DataFrame({c: [r.get(c) for r in rows] for c in full}, schema=full)
    return _as_pandas(df) if as_pandas else df


_CTX: Spec = {"game_id": INT, "season": INT, "league": S}
_SIDE: Spec = {**_CTX, "side": S, "team_id": INT}
_GAME_SPEC: Spec = {
    **_CTX,
    "round": S,
    "round_no": INT,
    "date": D,
    "time": S,
    **{
        f"{s}_{k}": t for s in ("home", "away") for k, t in (("team_id", INT), ("team", S), ("abbr", S), ("score", INT))
    },
    "periods": INT,
    **{f"{s}_{k}": t for s in ("home", "away") for k, t in (("coach_id", INT), ("coach", S))},
    "venue_id": INT,
    "venue": S,
    "city": S,
    "capacity": INT,
    "officials": S,
}


def parse_proa_game(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The header of one finished game, one row.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row: competition (``league``), round, date and German local time, both teams with their final score,
        coaches, venue and officials. Venue and officials are null before 2025-26. A two-leg final can end in a draw.
        Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_game, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            header = parse_proa_game(raw)
    """
    g = _Game(raw)
    if not g.init:
        return _frame([], _GAME_SPEC, columns, return_as_pandas)
    game = g.init.get("game") or {}
    venue = game.get("stadium") or {}
    row: Row = {
        **g.ctx,
        "round": g.info.get("round"),
        "round_no": _id(g.info.get("day")),
        "date": _de_date(g.info.get("date")),
        "time": g.info.get("time"),
        "periods": max((r[2] for r in _kind(raw, 3)), default=None),
        "venue_id": _id(venue.get("id")),
        "venue": venue.get("name"),
        "city": venue.get("city"),
        "capacity": _id(venue.get("capacity")),
    }
    for n, (side, score) in enumerate(zip(("home", "away"), _final(raw), strict=True), 1):
        team = g.teams[n]
        row |= {f"{side}_team_id": _id(team.get("id")), f"{side}_team": team.get("caption")}
        row |= {f"{side}_abbr": team.get("letter"), f"{side}_score": score}
        row |= {f"{side}_coach_id": _id(team.get("coach")), f"{side}_coach": g.name(team.get("coach"))}
    people = [r for r in game.get("referee") or [] if r]
    names = [" ".join(f"{r.get('firstname') or ''} {r.get('lastname') or ''}".split()) for r in people]
    row["officials"] = "; ".join(n for n in names if n) or None
    return _frame([row], _GAME_SPEC, columns, return_as_pandas)


_PERIOD_SPEC: Spec = {**_CTX, "period": INT, "home_points": INT, "away_points": INT}


def parse_proa_periods(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """Points each team scored in each period of one finished game.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per period: 1-4 are quarters, 5 and up overtimes, points scored in the period (not cumulative). A
        ``UserWarning`` says when they do not add up to the team box score. Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_periods, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            periods = parse_proa_periods(raw)
    """
    g = _Game(raw)
    ends = list({r[2]: r for r in _kind(raw, 3) if r[4] in (1, 2)}.values())  # of a period ended twice, the last
    if ends:
        _warn(g, "period scores", tuple(sum(r[i] for r in ends) for i in (5, 6)), _final(raw))
    rows = [{**g.ctx, "period": r[2], "home_points": r[5], "away_points": r[6]} for r in ends]
    return _frame(rows, _PERIOD_SPEC, columns, return_as_pandas)


_SHOOTING: Spec = {
    f"{shot}_{k}": t
    for shot in ("fg", "fg2", "fg3", "ft")
    for k, t in (("made", INT), ("att", INT), ("pct", F))
    if (shot, k) != ("fg", "pct")
}
_COUNTS: Spec = dict.fromkeys(
    ("reb_def", "reb_off", "reb_tot", "assists", "steals", "turnovers", "blocks", "fouls"), INT
)
_BOX_TEAM_SPEC: Spec = {**_SIDE, "team": S, "points": INT, **_SHOOTING, **_COUNTS}
_BOX_PLAYER_SPEC: Spec = {
    **_SIDE,
    "player_id": INT,
    "player_name": S,
    "jersey": INT,
    "starter": B,
    "minutes": S,
    "seconds": INT,
    "points": INT,
    **_SHOOTING,
    **_COUNTS,
}


def _shooting(row: list[Any], ftm: int) -> Row:
    """Shooting columns of a box line: made, attempted, percent of free throws, twos and threes from ``ftm`` on."""
    out: Row = {"points": _box_points(row, ftm)}
    for i, shot in enumerate(("ft", "fg2", "fg3")):
        made, att, pct = row[ftm + 3 * i : ftm + 3 * i + 3]
        out |= {f"{shot}_made": made, f"{shot}_att": att, f"{shot}_pct": float(pct) if att else None}
    return {**out, "fg_made": out["fg2_made"] + out["fg3_made"], "fg_att": out["fg2_att"] + out["fg3_att"]}


def parse_proa_box_players(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The player box score of one finished game.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per player listed for the game, home team first; a player who did not play has 0 ``seconds``.
        ``reb_def`` and ``reb_off`` are null in 2014-15 and 2015-16 (total rebounds only), ``starter`` where the site
        lists no first five for the team. A ``UserWarning`` says when the players' points do not add up to the team box
        score, or their seconds to five players for the whole game. Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_box_players, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            players = parse_proa_box_players(raw)
    """
    g = _Game(raw)
    fives: dict[int, set] = {}
    for r in _kind(raw, 7):
        if str(r[1]) == "1" and len(five := {p for p in map(_id, r[3:]) if p}) == 5:
            fives[r[2]] = five
    rows, points = [], {1: 0, 2: 0}
    for r in sorted(_kind(raw, 4), key=lambda r: r[2]):
        points[r[2]] += _box_points(r, 7)
        split = len(r) == 28
        rows.append(
            {
                **g.side(r[2]),
                "player_id": _id(r[3]),
                "player_name": g.name(r[3]),
                "jersey": r[5],
                "starter": _id(r[3]) in fives[r[2]] if r[2] in fives else None,
                "minutes": _clock(r[24]),
                "seconds": r[24],
                **_shooting(r, 7),
                "reb_def": r[26] if split else None,
                "reb_off": r[27] if split else None,
                "reb_tot": r[17],
                "assists": r[18],
                "steals": r[20],
                "turnovers": r[21],
                "blocks": r[19],
                "fouls": r[16],
            }
        )
    if rows:
        _warn(g, "players' points", (points[1], points[2]), _final(raw))
        # Off by 5 seconds in game 108932, the only one of 17 checked; so a warning, not a refusal.
        full = 12000 + 1500 * max(0, max((r[2] for r in _kind(raw, 3)), default=4) - 4)
        seconds = [sum(r["seconds"] or 0 for r in rows if r["side"] == side) for side in ("home", "away")]
        if seconds != [full, full]:
            warnings.warn(
                f"ProA game {g.ctx['game_id']}: the players' seconds add up to {seconds}, not to {full} a team",
                stacklevel=2,
            )
    return _frame(rows, _BOX_PLAYER_SPEC, columns, return_as_pandas)


def parse_proa_box_teams(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The team totals of one finished game, home then away.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        Two rows. Rebounds, turnovers and fouls include the ones charged to the team or its coach, so they can exceed
        the players' sum. ``assists`` is the players' sum (the site sends no team figure). Zero rows for an empty or
        malformed input.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_box_teams, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            teams = parse_proa_box_teams(raw)
    """
    g = _Game(raw)
    rows = [
        {
            **g.side(r[2]),
            "team": g.teams.get(r[2], {}).get("caption"),
            **_shooting(r, 3),
            "reb_def": r[13],
            "reb_off": r[14],
            "reb_tot": r[13] + r[14],
            "assists": sum(p[18] for p in _kind(raw, 4) if p[2] == r[2]),
            "steals": r[16],
            "turnovers": r[17],
            "blocks": r[15],
            "fouls": r[12],
        }
        for r in sorted(_kind(raw, 2), key=lambda r: r[2])
    ]
    return _frame(rows, _BOX_TEAM_SPEC, columns, return_as_pandas)


_PBP_SPEC: Spec = {
    **_CTX,
    "seq": INT,
    "play_id": INT,
    "period": INT,
    "clock": S,
    "seconds_left": INT,
    "home_score": INT,
    "away_score": INT,
    "side": S,
    "team_id": INT,
    "player_id": INT,
    "player_name": S,
    "event": S,
    "qualifier": S,
    "points": INT,
    "related_player_id": INT,
    "related_player_name": S,
    "free_throws_awarded": INT,
    "info1": INT,
    "info2": INT,
    "info3": INT,
}


def _event(r: list[Any]) -> tuple[str | None, str | None, int]:
    """(event, qualifier, points) of one play."""
    code, info1, info3 = r[9], r[10], r[12]
    if code is None:
        return None, None, 0
    event, qualifier, points = EVENTS[code], None, 0
    if code in POINTS:
        points = POINTS[code] if r[13] == 1 else 0
        event += "_made" if points else "_missed"
        qualifier = {8: "1st", 9: "2nd", 10: "3rd"}.get(info1) if code == 2 else SHOT_TYPES.get(info3)
    elif code in (7, 8):
        event += {0: "_defensive", 1: "_offensive"}.get(info1, "")
        qualifier = "team" if code == 8 else None
    elif code == 5:
        qualifier = FOULS.get(info1)
    elif code == 14:
        qualifier = "coach_technical"
    elif code in (9, 15):
        qualifier = TURNOVERS.get(info1)
    return event, qualifier, points


def parse_proa_pbp(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The play-by-play of one finished game, in the order the site sends it.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per play or period mark. ``event`` is one of ``two_made``, ``two_missed``, ``three_made``,
        ``three_missed``, ``free_throw_made``, ``free_throw_missed``, ``rebound_defensive``, ``rebound_offensive``,
        ``turnover``, ``steal``, ``block``, ``foul``, ``foul_drawn``, ``substitution``, ``timeout``, ``jump_ball``,
        ``jump_ball_won``, ``period_start``, ``period_end``, ``game_end`` (missing in a few old games). An assist is not
        a row of its own: ``related_player_id`` is the passer on a made field goal or free throw (count both for the
        box score's assists), the player coming in on a substitution, and at times a teammate on a jump ball won. A lineup change
        between two periods is not a play: the site only lists the five on court at a period start (kind 7 of the raw
        game's ``history``), and not in every game. ``seconds_left`` counts down from 600 (300 in overtime).
        A few plays, mostly turnovers, are of no team: ``side`` and ``team_id`` are null. About a dozen games have one play
        that the site left without a kind (``event`` is null) or without a possible team; a ``UserWarning`` names it.

        The running score is the site's, carried forward from the last made shot; the site can print a few out of order. Plays the site took back are not in its history, so
        ``play_id`` has gaps. A ``UserWarning`` says when the points of the plays do not add up to the box score.
        Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_pbp, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            plays = parse_proa_pbp(raw)
    """
    g = _Game(raw)
    rows: list[Row] = []
    score, made = (0, 0), {1: 0, 2: 0}
    for r in (raw.get("history") or []) if g.init else []:
        if r[0] not in (1, 3):
            continue
        left = r[6] if r[0] == 1 else r[3]
        row: Row = {"seq": len(rows) + 1, "play_id": r[1], "period": r[2], "clock": _clock(left), "seconds_left": left}
        if r[0] == 3:
            row |= {**g.ctx, "event": PERIOD_MARKS.get(r[4]), "points": 0}
        else:
            event, qualifier, points = _event(r)
            _warn_broken(g, r, "it is kept with that left empty")
            if points:
                made[r[3]] += points
                score = (r[14], r[15])
            row |= {**g.side(r[3]), "event": event, "qualifier": qualifier, "points": points}
            row |= {"player_id": _id(r[4]), "player_name": g.name(r[4])}
            row |= {"related_player_id": _id(r[5]), "related_player_name": g.name(r[5])}
            row |= {"free_throws_awarded": r[11] if r[9] == 5 else None, "info1": r[10], "info2": r[11], "info3": r[12]}
        rows.append({**row, "home_score": score[0], "away_score": score[1]})
    if rows:
        _warn(g, "plays", (made[1], made[2]), _final(raw))
    return _frame(rows, _PBP_SPEC, columns, return_as_pandas)


_SHOT_SPEC: Spec = {
    **_CTX,
    "play_id": INT,
    "period": INT,
    "clock": S,
    "seconds_left": INT,
    "side": S,
    "team_id": INT,
    "player_id": INT,
    "player_name": S,
    "shot_value": INT,
    "shot_type": S,
    "made": B,
    "blocked": B,
    "assist_player_id": INT,
    "assist_player_name": S,
    "x": INT,
    "y": INT,
    "canvas_width": INT,
}


def _canvas(shots: list[list[Any]]) -> int | None:
    """Which drawing the shots of a game were entered on: the width that puts the threes outside the 6.75 m arc and the
    twos inside it. Null when neither does for nine shots in ten."""

    def misplaced(width: int) -> int:
        m = 15 / width
        far = [math.hypot(r[16] * m - 7.5, r[17] * m - 1.575) for r in shots]
        return sum(d < 6.3 if r[9] == 4 else d > 7.2 for r, d in zip(shots, far, strict=True))

    best = min(CANVASES, key=misplaced)
    return best if misplaced(best) <= len(shots) / 10 else None


def parse_proa_shots(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """Every field-goal attempt of one finished game with its position, except a play the site left without a kind.

    Args:
        raw: the raw game a game wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per attempt, both teams on one half court. ``x`` runs along the baseline and ``y`` away from it, in the
        units of the drawing the shot was entered on. The site used two drawings and does not say which, so
        ``canvas_width`` is worked out from where the threes lie: ``x * 15 / canvas_width`` is meters, with the basket
        near x = 7.5, y = 1.6. ``play_id`` joins the shots of ``proa_pbp``. Zero rows for an empty or missing record.
        A ``UserWarning`` names a play without a kind, which can be a shot, and a shot without a possible team, whose
        ``side`` and ``team_id`` are null.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_shots, proa_game

            raw = proa_game(game_id=2005820, return_parsed=False)
            shots = parse_proa_shots(raw)
    """
    g = _Game(raw)
    shots = [r for r in _kind(raw, 1) if r[9] in (3, 4)]
    for r in _kind(raw, 1) if g.init else []:
        if r[9] is None:
            _warn_broken(g, r, "if it was a shot, it is missing here")
        elif r[9] in (3, 4):
            _warn_broken(g, r, "it is kept with that left empty")
    placed = [r for r in shots if r[16] or r[17]]  # 0, 0 is "no position", not a spot on the floor
    width = _canvas(placed) if placed else None
    rows = [
        {
            **g.side(r[3]),
            "play_id": r[1],
            "period": r[2],
            "clock": _clock(r[6]),
            "seconds_left": r[6],
            "player_id": _id(r[4]),
            "player_name": g.name(r[4]),
            "shot_value": POINTS[r[9]],
            "shot_type": SHOT_TYPES.get(r[12]),
            "made": r[13] == 1,
            "blocked": r[13] in (2, None),
            "assist_player_id": _id(r[5]) if r[13] == 1 else None,
            "assist_player_name": g.name(r[5]) if r[13] == 1 else None,
            "x": r[16] if r[16] or r[17] else None,
            "y": r[17] if r[16] or r[17] else None,
            "canvas_width": width,
        }
        for r in shots
    ]
    return _frame(rows, _SHOT_SPEC, columns, return_as_pandas)


# ----------------------------------------------------------------------------------- the pages
def _text(node: Any) -> str | None:
    return " ".join(node.get_text(" ").split()) or None if node is not None else None


def _num(text: Any, cast: Callable[[str], Any] = int) -> Any:
    text = str(text or "").strip().rstrip("%").replace(",", ".")
    return cast(text) if re.fullmatch(r"[+-]?\d+(\.\d+)?" if cast is float else r"[+-]?\d+", text) else None


def _link_id(node: Any, pattern: str) -> int | None:
    link = node.find("a", href=re.compile(pattern)) if node is not None else None
    found = re.search(pattern, link["href"]) if link else None
    return int(found.group(1)) if found else None


def _team_ids(tr: Any) -> list[int]:
    return [int(c[7:]) for c in tr.get("class") or [] if re.fullmatch(r"myteam-\d+", c)]


def _head(table: Any) -> list[str]:
    row = table.find("tr")
    return [_text(c) or "" for c in row.find_all(["th", "td"], recursive=False)] if row else []


def _stage(label: str) -> str:
    """regular / playoffs / cup from a round's heading; a new kind of heading is refused, not guessed."""
    for pattern, stage in (("Spieltag", "regular"), ("BBL-Pokal", "cup"), ("PO-|Gruppenphase|Finale", "playoffs")):
        if re.match(pattern, label):
            return stage
    raise _NotParsed(f"unknown kind of round {label!r}")


def _schedule(page: Any) -> Row:
    games: list[Row] = []
    for tr in page.select("tr.myteam-table"):
        cells: Row = {}
        for td in tr.find_all("td", recursive=False):
            tag = td.find("span", class_="responsive-table-tag")
            _need(tag is not None, "a schedule cell without its label")
            label = _text(tag)
            tag.extract()
            cells[str(label)] = td
        missing = {"Datum", "Uhrzeit", "Heim", "Gast", "Ergebnis"} - set(cells)
        _need(not missing, f"a schedule row without {sorted(missing)}")
        home, away = _text(cells["Heim"]), _text(cells["Gast"])
        if "spielfrei" in (home, away):  # a bye
            continue
        ids = _team_ids(tr)
        label = _text(tr.find_previous("h3", class_="slide-entry-title"))
        _need(len(ids) == 2 and label, f"a schedule row without two teams or a round: {home} - {away}")
        result = _text(cells["Ergebnis"]) or ""
        score = re.fullmatch(r"(\d+)\s*:\s*(\d+)", result)
        _need(score or result == "--:--", f"unknown result {result!r}")
        day = _de_date(_text(cells["Datum"]))
        tip = re.match(r"\d{1,2}:\d{2}", _text(cells["Uhrzeit"]) or "")
        games.append(
            {
                "game_id": _link_id(cells["Ergebnis"], r"/g/(\d+)"),
                "stage": _stage(str(label)),
                "round": label,
                "group": _text(cells.get("Gruppe")),
                "date": day.isoformat() if day else None,
                "time": tip.group(0) if tip else None,
                "home_team_id": ids[0],
                "home_team": home,
                "away_team_id": ids[1],
                "away_team": away,
                "home_score": int(score.group(1)) if score else None,
                "away_score": int(score.group(2)) if score else None,
            }
        )
    _need(games, "the schedule lists no games", empty=True)
    linked = [g["game_id"] for g in games if g["game_id"]]
    _need(len(set(linked)) == len(linked), "the schedule lists a game twice")
    _need(all(g["game_id"] for g in games if g["home_score"] is not None), "a result without its game link")
    return {"games": games}


_TABLE_HEAD = {
    "#": "rank",
    "Team": "team",
    "G": "games",
    "S": "wins",
    "N": "losses",
    "PKT": "table_points",
    "+": "points_for",
    "-": "points_against",
    "DIFF.": "point_diff",
    "HEIM": "home_record",
    "GAST": "away_record",
    "LAST 10": "last_10",
    "Serie": "streak",
    "Vergl.": "",
}
_TABLE_TEXT = ("team", "home_record", "away_record", "last_10")


def _standings(page: Any) -> Row:
    rows: list[Row] = []
    for table in page.select("table.ligatable"):
        head = _head(table)
        _need(not set(head) - set(_TABLE_HEAD) and {"#", "Team", "G"} <= set(head), f"unknown standings columns {head}")
        name = _text(table.find_previous("h3", class_="av-special-heading-tag"))
        for tr in table.select("tr.myteam-table"):  # the head-to-head tables nested between them have no such rows
            cells = [_text(td) for td in tr.find_all("td", recursive=False)]
            _need(len(cells) == len(head) and len(_team_ids(tr)) == 1, f"a standings row with {len(cells)} cells")
            row = {
                _TABLE_HEAD[h]: c if _TABLE_HEAD[h] in _TABLE_TEXT else _num(c)
                for h, c in zip(head, cells, strict=True)
            }
            row.pop("", None)
            team = str(row["team"] or "")
            rows.append(
                {**row, "table": name, "team_id": _team_ids(tr)[0], "team": team.rstrip("* "), "marked": "*" in team}
            )
    _need(rows, "no standings table", empty=True)
    return {"rows": rows}


_STATS = {"pts": "points", "ass": "assists", "fls": "fouls", "bl": "blocks", "st": "steals", "to": "turnovers"}
_STATS |= {"eff": "efficiency", "pm": "plus_minus"}


def _stat_cells(tr: Any) -> Row:
    """The season totals (or one game's figures) of a stats row, by the cells' own classes."""
    out: Row = {}
    # In a season table a cell holds "total<br>average"; the first line is the total.
    first = {
        c[3:]: (list(td.stripped_strings) or [""])[0]
        for td in tr.find_all("td", recursive=False)
        for c in td.get("class") or []
        if c.startswith("td-") and not (c == "td-pts" and re.search(r"\d:\d", td.get_text()))
    }
    needed = {"min", "2p", "3p", "fg", "ft", "reb", *_STATS}
    _need(needed <= set(first), f"a stats row without {sorted(needed - set(first))}")
    out["minutes"] = first["min"] or None
    for cell, key in (("fg", "fg"), ("2p", "fg2"), ("3p", "fg3"), ("ft", "ft")):
        made_att = re.match(r"(\d+) - (\d+)", first[cell])
        _need(made_att, f"unknown shooting cell {first[cell]!r}")
        assert made_att is not None
        out[f"{key}_made"], out[f"{key}_att"] = int(made_att.group(1)), int(made_att.group(2))
    rebounds = [_num(x) for x in re.split(r"\s*-\s*", first["reb"])]  # 2014-15 leaves the split blank
    _need(len(rebounds) == 3, f"unknown rebound cell {first['reb']!r}")
    out["reb_off"], out["reb_def"], out["reb_tot"] = rebounds
    return {**out, **{key: _num(first[cell]) for cell, key in _STATS.items()}}


def _birth(td: Any) -> str | None:
    """The cell's birth date as ISO text; null without one (blank, or a year, month or day of zeros)."""
    raw = str(td.get("data-birthdate") or "") if td is not None else ""
    given = re.fullmatch(r"[12]\d{7}", raw) and "00" not in (raw[4:6], raw[6:])
    return _real_date(raw, "%Y%m%d").isoformat() if given else None


def _unlinked(tr: Any) -> bool:
    """The site's own link to nobody: it leads to the players, without an id."""
    return tr.find("a", href="/teams/kader/spieler/") is not None


def _team(page: Any, season: int, team_id: int) -> Row:
    """Roster, staff and season stats. The page also prints the club's contacts: nothing here reads them."""
    folder = f"pics2/{season - 1}_{season}/"
    people: list[Row] = []
    for table_id, role in (("kader", "player"), ("trainer", "staff")):
        table = page.find("table", id=table_id)
        if table is None:
            _need(role != "player", "the team has no roster in this season", empty=True)
            continue
        head = _head(table)
        _need({"Vorname", "Nachname", "Geb", "Pos", "Nat", "Letzter Verein"} <= set(head), f"unknown roster {head}")
        rows, before = table.select("tbody tr"), len(people)
        for tr in rows:
            td = dict(zip(head, tr.find_all("td", recursive=False), strict=False))
            flag = td["Nat"].find("span")
            code = re.search(r"flag-icon-(\w\w)\b", " ".join(flag.get("class") or [])) if flag else None
            height = re.match(r"([12]),(\d\d)", _text(td.get("m")) or "")
            last = _text(td["Nachname"]) or ""
            person = {
                "role": role,
                "player_id": _link_id(tr, r"/teams/kader/spieler/(\d+)"),
                "jersey": _num(_text(td.get("#"))),
                "first_name": _text(td["Vorname"]),
                "last_name": last.rstrip("* ") or None,
                "marked": "*" in last,
                "birth_date": _birth(td["Geb"]),
                "height_cm": int(height.group(1) + height.group(2)) if height else None,
                "position": _text(td["Pos"]),
                "nationality": flag.get("title") if flag else None,
                "nationality_code": code.group(1).upper() if code else None,
                "last_club": _text(td["Letzter Verein"]),
            }
            if _unlinked(tr) and not (person["first_name"] or person["last_name"]):
                continue  # an empty line of the site's
            _need(person["player_id"], "a roster row without its player link")
            people.append(person)
        _need(len(people) > before or not rows, "a roster of empty lines only")
    _need(people, "the team has no roster in this season", empty=True)
    _need(page.find("img", src=re.compile(rf"{folder}\w+/{team_id}$")), f"not the page of team {team_id}")
    stats: list[Row] = []
    table = page.find("table", id="stats")
    for tr in table.select("tr") if table is not None else []:
        name = tr.find("td", class_="td-player")
        if name is None or "tr-summary" in (tr.get("class") or []):
            continue
        who = re.fullmatch(r"(?:#(\d*)(?: |$))?(.*)", _text(name) or "")
        player_id = _link_id(tr, r"/teams/kader/spieler/(\d+)")
        # the site writes such a row as "#" or "# First Last", never with a number
        nobody = who and who.group(1) == "" and _unlinked(tr)
        _need(nobody or (who and who.group() and player_id), "a stats row without its player")
        assert who is not None
        games = _num(_text(tr.find("td", class_="td-games")))
        lead = {
            "player_id": player_id,
            "player_name": who.group(2) or None,
            "jersey": _num(who.group(1)),
            "games": games,
        }
        stats.append({**lead, **_stat_cells(tr)})
    _need(not stats or any(row["player_id"] for row in stats), "season totals without a link to any player")
    select = table.find_previous("select", attrs={"name": "round"}) if table is not None else None
    chosen = select.find("option", selected=True) if select is not None else None
    return {"people": people, "stats": stats, "stats_round": chosen.get("value") if chosen else None}


def _player(page: Any, player_id: int) -> Row:
    label = page.find("b", string=re.compile(r"^\s*Vorname:"))
    _need(label is not None, "the page has no player", empty=True)  # first: such a page need not have a portrait
    _need(page.find("img", src=re.compile(rf"/{player_id}$")), f"not the page of player {player_id}")
    fields: dict[str, list[str]] = {}
    key = ""
    for node in label.parent.stripped_strings:
        if re.fullmatch(r"[^\d:]+:", node):
            key = node[:-1]
            fields[key] = []
        elif key:
            fields[key].append(" ".join(node.split()))
    one = {k: v[0] if v else None for k, v in fields.items()}
    height = re.match(r"([12]),(\d\d)", one.get("Größe") or "")
    flag = label.parent.find("span", class_="flag-icon")
    code = re.search(r"flag-icon-(\w\w)\b", " ".join(flag.get("class") or [])) if flag else None
    birth, joined = _de_date(one.get("Geburtstag")), _de_date(one.get("Im Verein seit"))
    bio = {
        "first_name": one.get("Vorname"),
        "last_name": (one.get("Nachname") or "").rstrip("* ") or None,
        "team": one.get("Team"),
        "position": one.get("Position"),
        "jersey": _num(one.get("Nummer")),
        "birth_date": birth.isoformat() if birth else None,
        "height_cm": int(height.group(1) + height.group(2)) if height else None,
        "nationality": one.get("Nationalität"),
        "nationality_code": code.group(1).upper() if code else None,
        "at_club_since": joined.isoformat() if joined else None,
        "career": "; ".join(fields.get("Stationen") or []) or None,
    }
    games: list[Row] = []
    for tr in page.select("tr"):
        cells = tr.find_all("td", recursive=False)
        when = (
            re.fullmatch(r"\((\d+)\) (\d\d\.\d\d\.\d\d) \(([HA])\)", _text(cells[1]) or "") if len(cells) > 2 else None
        )
        if when is None:
            continue
        result = re.fullmatch(r"(.+) (\d+):(\d+)", _text(cells[2]) or "")
        _need(result, f"unknown result {_text(cells[2])!r} in the game log")
        assert result is not None
        day = _de_date(when.group(2))
        game = {
            "round_code": _text(cells[0]),
            "round_no": int(when.group(1)),
            "date": day.isoformat() if day else None,
            "side": {"H": "home", "A": "away"}[when.group(3)],
            "opponent_abbr": result.group(1),
            "home_score": int(result.group(2)),
            "away_score": int(result.group(3)),
        }
        games.append({**game, **_stat_cells(tr)})
    return {"bio": bio, "games": games}


_PAGES: dict[str, Callable[..., Row]] = {
    "schedule": _schedule,
    "standings": _standings,
    "team": _team,
    "player": _player,
}


def record_for(kind: str, html: str, *, season: int, **ids: int) -> Row:
    """The record of one page.

    Args:
        kind: ``schedule``, ``standings``, ``team`` or ``player``.
        html: the page.
        season: the season END year asked for.
        **ids: the ``team_id`` or ``player_id`` asked for, for those two kinds.

    Returns:
        The season, the ids and the page's rows as text and numbers, dates as ISO text.

    Raises:
        _NotParsed: not the page asked for, or a layout it does not know. The runtime raises it as
            ``AssetFetchError``, or as ``NoDataError`` for a season, roster or player the site does not have.

    Example:
        Quick start::

            from pathlib import Path

            from sportsdataverse.basketball.proa.proa_parsers import record_for

            record_for("schedule", Path("spielplan.html").read_text(encoding="utf-8"), season=2027)
    """
    page = BeautifulSoup(html, "lxml")
    select = page.find("select", attrs={"name": "season"})
    _need(select is not None, "no season selector")
    offered = {o.get("value"): o.has_attr("selected") for o in select.find_all("option")}
    label = season_label(season)
    _need(label in offered, f"the site has no season {label}", empty=True)
    _need(offered[label], f"the page shows {[k for k, v in offered.items() if v]}, not {label}")
    asked = {"season": season, **ids} if kind == "team" else ids  # the team page checks the season
    return {"season": season, **ids, **_PAGES[kind](page, **asked)}


def _page_rows(raw: Any, key: str, *ids: str) -> list[Row]:
    """``raw[key]``'s rows with the season and the page's ids laid on, ISO dates as dates."""
    rows = raw.get(key) if isinstance(raw, dict) else None
    if isinstance(rows, dict):
        rows = [rows]
    out = []
    for row in rows if isinstance(rows, list) else []:
        dates = {k: date.fromisoformat(v) for k, v in row.items() if k in _DATES and isinstance(v, str)}
        out.append({"season": raw.get("season"), **{i: raw.get(i) for i in ids}, **row, **dates})
    return out


_DATES = {"date", "birth_date", "at_club_since"}
_SCHEDULE_SPEC: Spec = {
    "game_id": INT,
    "season": INT,
    "stage": S,
    "round": S,
    "group": S,
    "date": D,
    "time": S,
    "home_team_id": INT,
    "home_team": S,
    "home_score": INT,
    "away_team_id": INT,
    "away_team": S,
    "away_score": INT,
}


def parse_proa_schedule(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The games the site lists for one ProA season: regular season, playoffs and BBL-Pokal games.

    Args:
        raw: the record ``proa_schedule`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per game in page order; byes are left out. A game that was awarded or never played can be missing:
        the page leaves out seven of 2020-21, one of them awarded 20:0 and counted in the standings. ``game_id``
        and the score are null for a game without a result (to be played, or canceled), ``date`` when none is set.
        ``stage`` is ``regular``, ``playoffs`` or ``cup``. Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_schedule, proa_schedule

            raw = proa_schedule(season=2025, return_parsed=False)
            games = parse_proa_schedule(raw)
    """
    return _frame(_page_rows(raw, "games"), _SCHEDULE_SPEC, columns, return_as_pandas)


_STANDINGS_SPEC: Spec = {
    "season": INT,
    "table": S,
    "rank": INT,
    "team_id": INT,
    "team": S,
    "marked": B,
    **dict.fromkeys(("games", "wins", "losses", "table_points", "points_for", "points_against", "point_diff"), INT),
    "home_record": S,
    "away_record": S,
    "last_10": S,
    "streak": INT,
}


def parse_proa_standings(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The standings of one ProA season; 2020-21 adds its playoff groups and final.

    Args:
        raw: the record ``proa_standings`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per team and ``table``. ``games`` is the site's own figure and can differ from wins plus losses: in
        2020-21 it is 30 for every team. ``marked`` is the site's ``*`` after a team's name. Zero rows for an empty or
        malformed input.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_standings, proa_standings

            raw = proa_standings(season=2025, return_parsed=False)
            table = parse_proa_standings(raw)
    """
    return _frame(_page_rows(raw, "rows"), _STANDINGS_SPEC, columns, return_as_pandas)


_BIO: Spec = {
    "jersey": INT,
    "first_name": S,
    "last_name": S,
    "position": S,
    "birth_date": D,
    "height_cm": INT,
    "nationality": S,
    "nationality_code": S,
}
_ROSTER_SPEC: Spec = {"season": INT, "team_id": INT, "role": S, "player_id": INT, **_BIO, "marked": B, "last_club": S}


def parse_proa_roster(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The players and coaches of one team in one season.

    Args:
        raw: the record ``proa_roster`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per person, players first (``role`` is ``player`` or ``staff``). ``marked`` is the site's ``*`` after a
        name. Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_roster, proa_roster

            raw = proa_roster(team_id=421, season=2027, return_parsed=False)
            roster = parse_proa_roster(raw)
    """
    return _frame(_page_rows(raw, "people", "team_id"), _ROSTER_SPEC, columns, return_as_pandas)


_LINE: Spec = {
    "minutes": S,
    "points": INT,
    **{k: t for k, t in _SHOOTING.items() if not k.endswith("_pct")},
    **_COUNTS,
    "efficiency": INT,
    "plus_minus": INT,
}
_TEAM_PLAYER_SPEC: Spec = {
    "season": INT,
    "team_id": INT,
    "round": S,
    "player_id": INT,
    "player_name": S,
    "jersey": INT,
    "games": INT,
    **_LINE,
}


def parse_proa_team_players(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """The season totals of one team's players.

    Args:
        raw: the record ``proa_team_players`` (or ``proa_roster``: the same page) returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per line of the site, usually one per player, with totals, not averages, over the games named in
        ``round`` (``Hauptrunde``, the regular season). Where the site does not link the player, ``player_id`` and
        ``jersey`` are null, and in some of these rows the name too. Zero rows for an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_team_players, proa_team_players

            raw = proa_team_players(team_id=421, season=2027, return_parsed=False)
            totals = parse_proa_team_players(raw)
    """
    chosen = raw.get("stats_round") if isinstance(raw, dict) else None
    rows = [{**r, "round": chosen} for r in _page_rows(raw, "stats", "team_id")]
    return _frame(rows, _TEAM_PLAYER_SPEC, columns, return_as_pandas)


_PLAYER_SPEC: Spec = {"season": INT, "player_id": INT, "team": S, **_BIO, "at_club_since": D, "career": S}


def parse_proa_player(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """One player's profile, one row.

    Args:
        raw: the record ``proa_player`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row: team, position, birth date, height, nationality and the clubs of the career. Zero rows for an empty or
        malformed input.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_player, proa_player

            raw = proa_player(player_id=57676, season=2026, return_parsed=False)
            profile = parse_proa_player(raw)
    """
    return _frame(_page_rows(raw, "bio", "player_id"), _PLAYER_SPEC, columns, return_as_pandas)


_PLAYER_GAME_SPEC: Spec = {
    "season": INT,
    "player_id": INT,
    "round_code": S,
    "round_no": INT,
    "date": D,
    "side": S,
    "opponent_abbr": S,
    "home_score": INT,
    "away_score": INT,
    **_LINE,
}


def parse_proa_player_games(raw: Any, *, return_as_pandas: bool = False, columns: Sequence[str] | None = None) -> Frame:
    """One player's game log for one season, playoffs and cup included.

    Args:
        raw: the record ``proa_player_games`` (or ``proa_player``: the same page) returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per game. The page links no game, so a row joins the schedule on ``date`` and the player's team. Zero rows
        for a player without a game, or an empty or missing record.

    Raises:
        An empty or missing record does not raise: it gives a zero-row frame typed from the returns schema.

    Example:
        Quick start::

            from sportsdataverse.basketball.proa import parse_proa_player_games, proa_player_games

            raw = proa_player_games(player_id=57676, season=2026, return_parsed=False)
            log = parse_proa_player_games(raw)
    """
    return _frame(_page_rows(raw, "games", "player_id"), _PLAYER_GAME_SPEC, columns, return_as_pandas)


#: Each parser's column dtypes, keyed by wrapper short, for the generator and the tests.
SPECS: dict[str, Spec] = {
    "game": _GAME_SPEC,
    "periods": _PERIOD_SPEC,
    "box_players": _BOX_PLAYER_SPEC,
    "box_teams": _BOX_TEAM_SPEC,
    "pbp": _PBP_SPEC,
    "shots": _SHOT_SPEC,
    "schedule": _SCHEDULE_SPEC,
    "standings": _STANDINGS_SPEC,
    "roster": _ROSTER_SPEC,
    "team_players": _TEAM_PLAYER_SPEC,
    "player": _PLAYER_SPEC,
    "player_games": _PLAYER_GAME_SPEC,
}
