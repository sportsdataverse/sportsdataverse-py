"""Parsers for the generated ``lnp`` wrappers (Italy's Serie A2 men, www.legapallacanestro.com).

Two layers live here. The page readers (:func:`_match_page`, :func:`_archive_page`, ...) turn a site page into plain
records with the stdlib :mod:`html.parser`; the runtime calls them and a refusal is :class:`_NotParsed`. Each public
``parse_lnp_*`` takes the dict a wrapper returns with ``return_parsed=False`` (``{"rows": ..., "_request": {...}}``)
and follows the package parser contract: a polars frame by default, pandas with ``return_as_pandas=True``, snake_case
columns, and a zero-row frame with the documented columns and dtypes, never an exception, for an empty or unrecognized
input.

**Season** is the END year (2026 = 2025-26). The site writes it as ``x2526``.

**Keys.** A game is (``season``, ``competition``, ``game_id``): the site numbers games anew every season. ``game_id``
(``"ita2_4"``) and ``competition`` (``"ita2"``) are the site's own text. ``team_id`` is an integer, one per club across
seasons. ``player_id`` is the site's text key (``"A53578"``), one per person across seasons.

**Plays.** The site prints the game time that has gone by, not the time left, and the period is read from that clock.
A play at the buzzer belongs to the period that ended, whichever period the page files it under. Two things can open the
next period at that same second, if the page files them there: a substitution, and points that the page's own period
line counts there, with the plays that follow them. Where the page's rows are not in that order (2020-21 overtime games
file the overtime under period 1, some 2017-18 rows sit in a later period, some buzzer plays follow the end-of-period
row), they are put in game order, ``is_reordered`` is true and the running score is counted again from the plays. Plays
that do not add up to the final score are refused. A ``UserWarning`` says when a printed running score is not what the
plays add up to, and when the plays do not give the page's own period line.

**Period line.** A few games print all overtimes as one row, or none of them. ``overtimes`` then comes from
the minutes both teams played, the periods of the plays come from the clock as always, and ``lnp_periods`` keeps the
line as printed. A line with a blank fourth quarter is left out.

**A finished game.** Plays must reach the end of the last period. Three kinds of games need the box score page as proof,
with the exact minutes for both teams, and a day that is over (in UTC), so a game under way is refused: overtimes that the
period line merges or leaves out, a line with a blank fourth quarter, and plays that stop in the last minute without the
row that ends the game. The last kind also needs the game's entry in the schedule feed, finished at the same score. A
box score page with a blank fourth quarter needs the same minutes and day.
"""

from __future__ import annotations

import json
import re
import warnings
from collections import Counter
from datetime import date, datetime, timezone
from typing import Any, TypeAlias
from collections.abc import Callable

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.basketball.aba.aba_parsers import _Builder, _Node, _NotParsed
from sportsdataverse.errors import _data_only

__all__ = [
    "parse_lnp_box_players",
    "parse_lnp_box_teams",
    "parse_lnp_game",
    "parse_lnp_pbp",
    "parse_lnp_periods",
    "parse_lnp_player",
    "parse_lnp_player_seasons",
    "parse_lnp_roster",
    "parse_lnp_schedule",
    "parse_lnp_standings",
]

Frame: TypeAlias = pl.DataFrame | pd.DataFrame
Row = dict[str, Any]
INT, F, S, B, D, LOCAL = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date, pl.Datetime("us")

_KEYS = {"season": INT, "competition": S, "game_id": S}
_SIDE = {"team_id": INT, "team": S, "opponent_id": INT, "opponent": S, "is_home": B}
#: The 23 stat columns of a box score, in page order; the three percentages are dropped (None).
_BOX_ORDER = (
    ("points", INT),
    ("minutes", INT),
    ("fouls", INT),
    ("fouls_drawn", INT),
    ("two_points_made", INT),
    ("two_points_attempted", INT),
    (None, F),
    ("three_points_made", INT),
    ("three_points_attempted", INT),
    (None, F),
    ("free_throws_made", INT),
    ("free_throws_attempted", INT),
    (None, F),
    ("offensive_rebounds", INT),
    ("defensive_rebounds", INT),
    ("rebounds", INT),
    ("blocks", INT),
    ("blocks_received", INT),
    ("turnovers", INT),
    ("steals", INT),
    ("assists", INT),
    ("valuation", INT),
    ("offensive_efficiency", F),
)
_BOX = {name: dtype for name, dtype in _BOX_ORDER if name}
_BOX_HEAD = [
    "Pun",
    "Min",
    "C",
    "S",
    "R",
    "T",
    "%",
    "R",
    "T",
    "%",
    "R",
    "T",
    "%",
    "O",
    "D",
    "T",
    "D",
    "S",
    "P",
    "R",
    "Ass",
    "Lega",
    "OER",
]
#: The career table: the box columns without the efficiency, with games after points.
_CAREER_HEAD = ["", "Pun", "G", *_BOX_HEAD[1:-2], "Val"]
_CAREER = {"games": INT, **{c: d for c, d in _BOX.items() if c != "offensive_efficiency"}}

#: ``{short: {column: dtype}}``: the documented schema of each frame.
SCHEMAS: dict[str, dict[str, Any]] = {
    "schedule": {
        **_KEYS,
        "stage": S,
        "round": S,
        "round_name": S,
        "group": S,
        "game_date": D,
        "tipoff_local": LOCAL,
        "is_finished": B,
        "home_team_id": INT,
        "home_team": S,
        "away_team_id": INT,
        "away_team": S,
        "home_score": INT,
        "away_score": INT,
        "arena": S,
    },
    "standings": {
        "season": INT,
        "competition": S,
        "position": INT,
        "team_id": INT,
        "team": S,
        "points": INT,
        "games": INT,
        "wins": INT,
        "losses": INT,
        "win_percentage": F,
        "points_for": INT,
        "points_against": INT,
        "home_wins": INT,
        "home_losses": INT,
        "away_wins": INT,
        "away_losses": INT,
        "last_five": S,
    },
    "game": {
        **_KEYS,
        "game_date": D,
        "tipoff_local": LOCAL,
        "home_team_id": INT,
        "home_team": S,
        "away_team_id": INT,
        "away_team": S,
        "home_score": INT,
        "away_score": INT,
        "overtimes": INT,
        "periods_match_final": B,
    },
    "periods": {**_KEYS, "period": INT, "home_score": INT, "away_score": INT},
    "box_players": {**_KEYS, **_SIDE, "player_id": S, "player_name": S, "jersey_number": S, "is_starter": B, **_BOX},
    "box_teams": {**_KEYS, **_SIDE, **_BOX},
    "pbp": {
        **_KEYS,
        "event_index": INT,
        "period": INT,
        "clock": S,
        "seconds_remaining": INT,
        "seconds_elapsed": INT,
        **_SIDE,
        "player_id": S,
        "player_name": S,
        "event_type": S,
        "event_text": S,
        "shot_value": INT,
        "shot_made": B,
        "shot_zone": S,
        "points": INT,
        "home_score": INT,
        "away_score": INT,
        "is_reordered": B,
    },
    "roster": {
        "season": INT,
        "team_id": INT,
        "team": S,
        "player_id": S,
        "player_name": S,
        "jersey_number": S,
        "position": S,
        "birth_date": D,
        "height_cm": INT,
        "weight_kg": INT,
        "nationality": S,
    },
    "player": {
        "player_id": S,
        "player_name": S,
        "jersey_number": S,
        "position": S,
        "birth_date": D,
        "height_cm": INT,
        "weight_kg": INT,
        "nationality": S,
        "team_id": INT,
        "team": S,
    },
    "player_seasons": {
        "player_id": S,
        "season": INT,
        "competition": S,
        "competition_name": S,
        "team_id": INT,
        "team": S,
        **_CAREER,
    },
}


# -------------------------------------------------------------------------------------------- page reading
class _Page(_Builder):
    """The shared DOM builder, with HTML's rule that a stray row or cell end tag cannot close anything outside its
    own table: the box score nests tables and closes one header row too many."""

    def handle_endtag(self, tag: str) -> None:
        node: _Node | None = self.cur
        if tag in ("tr", "td", "th", "tbody", "thead"):
            while node is not None and node.tag not in (tag, "table"):
                node = node.parent
            if node is None or node.tag == "table":
                return
        super().handle_endtag(tag)


def _dom(html: str) -> _Node:
    page = _Page()
    page.feed(html)
    page.close()
    return page.root


def _number(v: Any) -> float | None:
    try:
        return None if isinstance(v, bool) else float(v)
    except (TypeError, ValueError):
        return None


def _int(v: Any) -> int | None:
    number = _number(v)
    return int(number) if number is not None and number.is_integer() else None


def _when(kind: Any) -> Callable[[Any], Any]:
    def read(v: Any) -> Any:
        try:
            return kind.fromisoformat(v)
        except (TypeError, ValueError):
            return None

    return read


_COERCE: dict[Any, Callable[[Any], Any]] = {
    INT: _int,
    F: _number,
    S: lambda v: (" ".join(str(v).split()) or None) if isinstance(v, (str, int)) else None,
    B: lambda v: v if isinstance(v, bool) else None,
    D: _when(date),
    LOCAL: _when(datetime),
}


def _need(ok: Any, message: str) -> None:
    if not ok:
        raise _NotParsed(message)


def _day(text: Any) -> tuple[str | None, str | None]:
    """``"22/05/2026 20:30"`` -> (``"2026-05-22"``, ``"2026-05-22T20:30"``); a missing part is null."""
    m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{4})(?:\s+(\d{1,2}):(\d{2}))?", str(text or "").strip())
    if not m:
        return None, None
    day = f"{m[3]}-{int(m[2]):02d}-{int(m[1]):02d}"
    return day, f"{day}T{int(m[4]):02d}:{m[5]}" if m[4] else None


def season_code(season: int) -> str:
    """The site's text for a season's END year: 2026 -> ``"x2526"``."""
    return f"x{(season - 1) % 100:02d}{season % 100:02d}"


def _end_year(code: str) -> int:
    return 2000 + int(code[-2:])


def _in_season(day: str | None, season: int) -> bool:
    """Whether a date lies between July before the season and the July it ends in; an unset date passes."""
    return day is None or f"{season - 1}-07-01" <= day <= f"{season}-07-31"


def _player_id(node: _Node | None) -> str | None:
    """The id in a player link. The site links some players in the plays to a placeholder (``SPIv-4``): null."""
    m = re.search(r"/giocatore/wp/(A\d+)$", (node.attrs.get("href") or "") if node else "")
    return m[1] if m else None


def _logo_id(node: _Node | None) -> int | None:
    """The team id in the name of a team's logo file."""
    for img in node.findall("img") if node else ():
        m = re.search(r"/team_logo/(\d+)\.", img.attrs.get("src") or "")
        if m:
            return int(m[1])
    return None


def _rows_of(table: _Node) -> list[list[_Node]]:
    return [tr.kids("td", "th") for tr in table.findall("tr")]


def _texts(cells: list[_Node]) -> list[str]:
    return [c.text() for c in cells]


def _selected(select: _Node | None) -> str | None:
    options = select.findall("option") if select else ()
    return next((o.attrs.get("value") for o in options if "selected" in o.attrs), None)


# ---------------------------------------------------------------------------------------- match pages
def _match_head(root: _Node, form_id: str, path: str) -> Row:
    """Date, final score, period line and logo ids of a match page; the page must be the one asked for."""
    title = root.find("h1")
    _need(title is not None, "no page title")
    name = title.text() if title else ""
    if name in ("VS", ""):
        raise _NotParsed("the site has no such game", empty=True)
    form = root.find("form", id=form_id)
    if form is None:
        waiting = any("non sono ancora disponibili" in n.text() for n in root.findall("div", "block-content"))
        _need(not waiting, f"{name}: the game is not finished")
        raise _NotParsed(f"{name}: no game data on the page")
    _need(form.attrs.get("action") == path, f"the page is for {form.attrs.get('action')}, not {path}")
    main = root.find("div", id="match-main")
    _need(main is not None, "no game header")
    assert main is not None
    score = [_int(n.text()) for n in main.findall("span", "score")]
    _need(len(score) == 2 and None not in score, f"unreadable final score {score}")
    _need(score[0] != score[1], "the score is level, so the game is not finished")
    # The line's own header reads "Ospite | Casa" (away, home), but its cells are home, away: they add up that way.
    line = main.find("div", "match-result-periods")
    texts = [_texts(r) for r in (_rows_of(line) if line else []) if r and r[0].tag == "td"]
    cells = [[_int(t) for t in r] for r in texts if any(r)]  # a 2001-02 page has one blank row
    _need(all(len(p) == 2 and None not in p for p in cells), "unreadable period scores")
    if cells == [score]:  # some 2014-15 pages print the final score there and no periods
        cells = []
    # Three rows and a blank fourth: a game under way, or a line that lost a quarter (ita2_a_132 of 2017-18: 15-18,
    # 18-9, 32-20, 14-17 is printed as 8-9, 32-20, 14-17). Such a line is not used, and both match pages then ask for
    # proof that the game is over.
    incomplete = len(texts) == 4 and len(cells) == 3 and not any(texts[3])
    if incomplete:
        cells = []
    _need(not cells or len(cells) >= 4, f"{len(cells)} periods played: the game is not finished")
    when = main.find("div", "match-date-value")
    day, tipoff = _day(when.text() if when else None)
    # Four level quarters and another final score: a finished game with its overtimes left out, or one in overtime.
    if day and cells and [sum(p[side] or 0 for p in cells) for side in (0, 1)] != score:
        _need(_day_is_over(day), "the period line is not the final score today: the game is not finished")
    return {
        "game_date": day,
        "tipoff_local": tipoff,
        "score": score,
        "periods": cells,
        "line_is_incomplete": incomplete,
        "team_ids": [_logo_id(main.find("div", f"match-team--{side}")) for side in ("home", "away")],
    }


def _no_proof() -> Row | None:
    """No other page to look at: a game that needs one is refused."""
    return None


#: Asks for another page about the same game.
_Proof: TypeAlias = Callable[[], "Row | None"]


def _day_is_over(day: str | None) -> bool:
    """True once the game's day has ended in UTC, and so in Italy: no game of that day is still under way."""
    return day is not None and day < datetime.now(timezone.utc).date().isoformat()


def _periods_by_minutes(sides: list[Row]) -> int | None:
    """The periods both teams' minutes give to the minute: 200 for four quarters, 25 more an overtime. Else None."""
    minutes = {_int(side["totals"]["minutes"]) for side in sides}
    played = minutes.pop() if len(minutes) == 1 else None
    return 4 + (played - 200) // 25 if played and played % 25 == 0 else None


def _periods_played(head: Row, sides: list[Row]) -> int:
    """The periods a finished game had.

    A few lines print all overtimes as one row, or none of them. The minutes then give the number, if the
    line is level after four quarters and both teams' minutes are exact. Otherwise it is the number of rows.
    """
    line = head["periods"]
    level = len(line) in (4, 5) and sum(home - away for home, away in line[:4]) == 0
    return max(4, len(line), (_periods_by_minutes(sides) or 0) if level else 0)


def _repeated_line(lefts: list[_Node], rights: list[_Node]) -> list[str] | None:
    """The stat line of one player that both teams' tables print again, without a name, right above the totals.

    Seen in four playoff games of 2001-02. None unless the line has points, is the same in both tables and is exactly
    one named player's: any other line without a name stays what it is, and ``_box_side`` refuses it if it has points.
    """
    named: list[list[str]] = []
    last: list[list[str]] = []
    for left, right in zip(lefts, rights, strict=True):
        rows = [(_texts(who), _texts(line)) for who, line in zip(_rows_of(left)[2:], _rows_of(right)[2:])]
        if [who for who, _line in rows[-2:]] != [["", "", ""], ["", "", "Totali"]]:
            return None
        named += [line for who, line in rows if who[2:] not in ([], [""], ["Squadra"], ["Totali"])]
        last.append(rows[-2][1])
    line = last[0]
    scored = bool(_int("".join(line[:1])))  # a line without a name and without points was never refused
    return line if scored and last[1:] == [line] and named.count(line) == 1 else None


def _box_side(left: _Node, right: _Node, repeated: list[str] | None = None) -> Row:
    """One team's table pair: the names on the left, the 23 stat columns on the right.

    ``repeated`` is the ``_repeated_line`` of the page. It is left out, and the totals, which count it, are then the
    sums of the other rows; they must differ from the site's by that line in every counting column.
    """
    heads = [_texts(r) for r in _rows_of(left)][:2]
    _need(len(heads) == 2 and heads[1][:2] == ["Num", "Q"] and len(heads[1]) == 4, "the box score's layout changed")
    names, stats = (list(t.findall("tbody")) for t in (left, right))
    _need(len(names) == len(stats) == 1, "the box score's layout changed")
    _need([_texts(r) for r in _rows_of(right)][1] == _BOX_HEAD, "the box score's columns changed")
    people, lines = _rows_of(names[0]), _rows_of(stats[0])
    _need(len(people) == len(lines) >= 2, "the box score's two tables differ in length")
    players: list[Row] = []
    team_line: Row = {}
    if repeated:
        people, lines = people[:-2] + people[-1:], lines[:-2] + lines[-1:]
    for who, line in zip(people, lines, strict=True):
        _need(len(who) == 3 and len(line) == len(_BOX_HEAD), "a box score row of the wrong width")
        stat = {c: v for (c, _d), v in zip(_BOX_ORDER, _texts(line), strict=True) if c}
        number, starter, name = _texts(who)
        _need(name or not _int(stat["points"]), f"{heads[1][2]}: a box score row with points and no name")
        if name == "Totali":
            team_line = stat
        elif name not in ("", "Squadra"):
            link = who[2].find("a")
            row = {"player_id": _player_id(link), "player_name": name, "jersey_number": number}
            players.append({**row, "is_starter": starter == "*", **stat})
        else:
            players.append({**stat, "player_name": None})  # rebounds, turnovers and fouls no player is charged with
    _need(team_line and any(p["player_name"] for p in players), "the box score names no players or no totals")
    if repeated:
        extra = {c: v for (c, _d), v in zip(_BOX_ORDER, repeated, strict=True) if c}
        for c in [c for c in team_line if c != "offensive_efficiency"]:
            own = sum(_int(p[c]) or 0 for p in players)
            fits = _int(team_line[c]) == own + (_int(extra[c]) or 0)
            _need(fits, f"{heads[1][2]}: a player's line stands twice and the totals of {c} don't fit it")
            team_line[c] = str(own)
        team_line["offensive_efficiency"] = ""  # no sum, and the site's counts the line twice
    credited = sum(_int(p["points"]) or 0 for p in players)
    _need(credited == _int(team_line["points"]), f"{heads[1][2]}: the players' points add up to {credited}")
    return {"team": heads[1][2], "totals": team_line, "players": [p for p in players if p["player_name"]]}


_BLANK_QUARTER = "the period line has a blank fourth quarter: the game is not finished"


def _match_page(html: str, path: str) -> Row:
    """The box score page of a finished game: ``{game, sides}``."""
    root = _dom(html)
    head = _match_head(root, "lnp-boxscore-form", path)
    lefts, rights = list(root.findall("td", "table-left")), list(root.findall("td", "table-right"))
    if not lefts:
        _need(not head["line_is_incomplete"], _BLANK_QUARTER)
        raise _NotParsed("the site has no box score for this game", empty=True)
    _need(len(lefts) == len(rights) == 2, "the box score's layout changed")
    repeated = _repeated_line(lefts, rights)
    sides = [_box_side(a, b, repeated) for a, b in zip(lefts, rights, strict=True)]
    minutes = 200 + 25 * max(0, len(head["periods"]) - 4)  # five players for 40 minutes, and 5 more an overtime
    for side, score in zip(sides, head["score"], strict=True):
        _need(_int(side["totals"]["points"]) == score, f"{side['team']}: the box score and the final score differ")
        played = _int(side["totals"]["minutes"])
        if played is None:  # an old page may lack them; in the seasons of the feed every finished game has them
            _need(_end_year(path) < 2017, f"{side['team']}: the box score has no minutes total")
            continue
        _need(played >= minutes - 1, f"{played} of {minutes} minutes played: the game is not finished")
    if head["line_is_incomplete"]:  # the players' points already add up to the final score
        over = _periods_by_minutes(sides) == 4 and _day_is_over(head["game_date"])
        _need(over, _BLANK_QUARTER)
    return {"game": head, "sides": sides}


#: Text of a play -> (event_type, shot value, made, zone).
_EVENTS: dict[str, tuple[str, int | None, bool | None, str | None]] = {
    "Tiro realizzato dall'area": ("shot", 2, True, "area"),
    "Tiro realizzato da 2 punti da fuori area": ("shot", 2, True, "outside_area"),
    "Schiacciata": ("shot", 2, True, "dunk"),
    "Tiro realizzato da 3 punti": ("shot", 3, True, "three"),
    "Tiro sbagliato dall'area": ("shot", 2, False, "area"),
    "Tiro sbagliato da fuori area": ("shot", 2, False, "outside_area"),
    "Schiacciata sbagliata": ("shot", 2, False, "dunk"),
    "Tiro sbagliato da 3 punti": ("shot", 3, False, "three"),
    "Tiro libero segnato": ("free_throw", 1, True, None),
    "Tiro libero sbagliato": ("free_throw", 1, False, None),
    "Rimbalzo offensivo": ("offensive_rebound", None, None, None),
    "Rimbalzo difensivo": ("defensive_rebound", None, None, None),
    "Assist": ("assist", None, None, None),
    "Palla persa": ("turnover", None, None, None),
    "Palla recuperata": ("steal", None, None, None),
    "Stoppata": ("block", None, None, None),
    "Stoppata Subita": ("block_received", None, None, None),
    "Fallo commesso": ("foul", None, None, None),
    "Fallo tecnico": ("technical_foul", None, None, None),
    "Fallo subito": ("foul_drawn", None, None, None),
    "Cambio": ("substitution_in", None, None, None),
    "Timeout": ("timeout", None, None, None),
}


def _period_end(period: int) -> int:
    """Seconds played when a period ends: 10 minutes a quarter, 5 an overtime."""
    return 600 * period if period <= 4 else 2400 + 300 * (period - 4)


def _period_at(elapsed: int) -> int:
    """The period a game time lies in; the last second of a period belongs to it."""
    return max(1, -(-elapsed // 600)) if elapsed <= 2400 else 4 - (2400 - elapsed) // 300


def _by_period(plays: list[Row], last: int) -> list[list[int]]:
    """Points of both teams in each period, counted from the plays."""
    points = [[0, 0] for _ in range(last)]
    for play in plays:
        if play["side"] is not None:
            points[play["period"] - 1][play["side"]] += _points(play)
    return points


def _after(by_period: list[list[int]]) -> list[list[int]]:
    """The score after each period."""
    return [[sum(p[side] for p in by_period[:n]) for side in (0, 1)] for n in range(1, len(by_period) + 1)]


def _files_later(label: int, period: int, inside: Counter[tuple[int, int]]) -> bool:
    """True when the page's period ``label`` covers the period after ``period``: a real share of its rows lie there.

    One label can cover two overtimes, and single rows are misfiled. A label without other rows goes by its number.
    """
    here, after = inside[label, period], inside[label, period + 1]
    return 4 * after > here or (not after and not here and label > period)


def _last_period(head: Row, end: int, box: _Proof, listed: _Proof) -> int:
    """The number of the game's last period, for plays that stop ``end`` seconds into the game.

    Plays that stop where the page's own, whole period line ends need no more proof. Otherwise the box score page (``box``)
    must show the same game with exactly the minutes of the period the plays stop in, which is how overtimes that the
    line merges or leaves out are told from plays that do not belong there. Plays that stop within the last minute,
    without the row that ends the game, also need its entry in the schedule (``listed``) to be finished at the same
    score on the same day. Most files up to 2021 have no status, only the score, so in every case the game's day
    must be over too: a game under way is refused.
    """
    line, period = head["periods"], _period_at(end)
    last = max(4, len(line) or period)
    if end == _period_end(last) and not head["line_is_incomplete"]:
        return last
    early = "the plays stop before the end: the game is not finished"
    why = early if period <= last else "plays in a period the game did not have"
    _need(period >= last and end >= _period_end(period) - 60, why)
    _need(_day_is_over(head["game_date"]), f"{why} (its day is not over, so it can be a game that is not finished)")
    page = box() or {}
    _need(page.get("game") == head, why)
    _need(_periods_by_minutes(page["sides"]) == _periods_played(head, page["sides"]) == period, why)
    if end < _period_end(period):
        game = listed() or {"is_finished": False}
        same = game["is_finished"] and game["game_date"] == head["game_date"]
        _need(same and [game["home_score"], game["away_score"]] == head["score"], early)
    return period


def _put_in_order(plays: list[Row], line: list[list[int]], last: int) -> list[Row]:
    """The timed plays in game order, with the period read from the clock. ``line`` is the page's points by period.

    At the very moment a period ends, a play belongs to that period, unless :func:`_opens_next` says otherwise.
    """
    # The page's period labels are not always the real periods: count which periods the rows of a label lie in.
    inside: Counter[tuple[int, int]] = Counter()
    rows: list[Row] = []
    at_end: dict[int, list[Row]] = {}
    for play in plays:
        label, period = play["period"], _period_at(play["elapsed"])
        play["period"] = period
        if play["elapsed"] != _period_end(period):
            inside[label, period] += 1
        elif play["text"]:
            at_end.setdefault(period, []).append({"play": play, "label": label})
        elif any(not r["text"] and r["elapsed"] == play["elapsed"] for r in rows):
            continue  # some seasons print the last end-of-period row twice
        rows.append(play)
    for period, found in at_end.items():
        if period < last:
            later = [f["play"] for f in found if _files_later(f["label"], period, inside)]
            for play in _opens_next(rows, later, period, line):
                play["period"] = period + 1

    def key(play: Row) -> tuple[int, int, bool]:
        return play["period"], play["elapsed"], not play["text"] and play["elapsed"] == _period_end(play["period"])

    return sorted(rows, key=key)


def _opens_next(rows: list[Row], later: list[Row], period: int, line: list[list[int]]) -> list[Row]:
    """Which of the plays at the end of ``period`` that the page files under the next one do open the next one.

    Substitutions do. So does everything from a basket or free throw on, when only that makes the score at the end of
    the period right; the fouls and the missed free throws right before such a free throw go with it. Right is what
    ``line`` says, and for an overtime that it merges or leaves out a level score: only the last one ends otherwise.
    """
    subs = [p for p in later if p["text"] == "Cambio"]
    others = [p for p in later if p["text"] != "Cambio"]
    target = [sum(points[side] for points in line[:period]) for side in (0, 1)]
    score = [sum(_points(p) for p in rows if p["side"] == side and p["period"] <= period) for side in (0, 1)]
    if not line:
        return subs

    def right() -> bool:
        return score == target if period <= len(line) else score[0] == score[1]

    if right():
        return subs
    for at in range(len(others) - 1, -1, -1):
        if not _points(others[at]):
            continue
        score[others[at]["side"]] -= _points(others[at])
        if right():
            if _event(others[at]["text"])[0] == "free_throw":
                trip = ("free_throw", "foul", "foul_drawn", "technical_foul")
                while at and not _points(others[at - 1]) and _event(others[at - 1]["text"])[0] in trip:
                    at -= 1
            return subs + others[at:]
    return subs


def _play(tr: _Node) -> Row:
    """One row of the play-by-play; its text can be empty, as on the mark that ends a period."""
    cells = tr.kids("td")
    _need(len(cells) == 5, "a play-by-play row of the wrong width")
    clock, home, score, _margin, away = _texts(cells)
    time, total = re.fullmatch(r"(\d+):(\d\d)", clock), re.fullmatch(r"(\d+)-(\d+)", score)
    _need(time and total and not (home and away), f"unreadable play {_texts(cells)}")
    assert time is not None and total is not None
    cell = cells[1] if home else cells[4]
    link = cell.find("a")
    text, name = cell.text(), link.text() if link else None
    if name:
        rest = re.fullmatch(r"\s*,\s*(.+)", text.removeprefix(name))
        _need(rest, f"unreadable play {text!r}")
        text = rest[1] if rest else ""
    return {
        "period": _int(tr.attrs["data-period"]) or 0,
        "elapsed": 60 * int(time[1]) + int(time[2]),
        "side": 0 if home else 1 if away else None,
        "player_id": _player_id(link),
        "player_name": name,
        "text": text,
        "score": [int(total[1]), int(total[2])],
    }


def _plays_page(html: str, path: str, box: _Proof = _no_proof, listed: _Proof = _no_proof) -> Row:
    """The play-by-play page of a finished game: ``{game, teams, plays}``. :func:`_last_period` calls the proofs."""
    root = _dom(html)
    head = _match_head(root, "lnp-play-by-play-form", path)
    form = root.find("form", id="lnp-play-by-play-form")
    assert form is not None
    lines = [tr for tr in form.findall("tr") if "data-period" in tr.attrs]
    if not lines:
        _need(not head["line_is_incomplete"], _BLANK_QUARTER)
        raise _NotParsed("the site has no play-by-play for this game", empty=True)
    columns = [_texts(r) for r in _rows_of(form) if r[0].tag == "th"]
    _need(len(columns) == 1 and len(columns[0]) == 5, "the play-by-play's layout changed")
    labels = columns[0]
    _need([labels[i] for i in (0, 2, 3)] == ["Minuto", "Punti", "Margine"], "the play-by-play's columns changed")
    plays = [_play(tr) for tr in lines]
    score, line = head["score"], head["periods"]
    counted = [sum(_points(p) for p in plays if p["side"] == side) for side in (0, 1)]
    _need(counted == score, f"the plays add up to {counted}, not to the final score {score}")
    differ = sum(a != p["score"] for a, p in zip(_running(plays), plays, strict=True))
    timed = any(p["elapsed"] for p in plays)
    page, last = plays, len(line)
    if timed or head["line_is_incomplete"]:
        last = _last_period(head, max(p["elapsed"] for p in plays), box, listed)
        plays = _put_in_order(page, line if last == len(line) else line[:4], last)
    kept = {id(p) for p in plays}
    reordered = [id(p) for p in plays] != [id(p) for p in page if id(p) in kept]
    if reordered:
        for play, running in zip(plays, _running(plays), strict=True):
            play["score"] = running
    _need(plays[-1]["score"] == score, f"the running score ends at {plays[-1]['score']}, not at {score}")
    if line:
        _need(all(1 <= p["period"] <= last for p in plays), "plays in a period the game did not have")
        by_period = _by_period(plays, last)
        after = _after(by_period)[3:-1]
        if any(home != away for home, away in after):
            warnings.warn(f"{path}: overtimes were played, but the plays give {after} before them", stacklevel=2)
        if len(line) == 5:  # the one row for all overtimes
            by_period[4:] = [[sum(p[i] for p in by_period[4:]) for i in (0, 1)]]
        if by_period[: len(line)] != line:
            warnings.warn(f"{path}: the plays give {by_period} by period, the page's own line {line}", stacklevel=2)
    if differ:
        warnings.warn(f"{path}: {differ} printed running scores are not what the plays add up to", stacklevel=2)
    return {"game": head, "teams": [labels[1], labels[4]], "plays": plays, "timed": timed, "reordered": reordered}


def _running(plays: list[Row]) -> list[list[int]]:
    """The score after each play, counted from the plays."""
    score, out = [0, 0], []
    for play in plays:
        if play["side"] is not None:
            score[play["side"]] += _points(play)
        out.append(list(score))
    return out


def _points(play: Row) -> int:
    _type, value, made, _zone = _event(play["text"])
    return (value or 0) if made else 0


def _event(text: str) -> tuple[str, int | None, bool | None, str | None]:
    known = _EVENTS.get(text.removesuffix(" di squadra"))
    return known or ("other" if text else "unlabeled", None, None, None)


# --------------------------------------------------------------------------- archive, calendar, postseason
def _settings(html: str) -> Row:
    """The page's own ``Drupal.settings`` object."""
    at = html.find("Drupal.settings, {")
    _need(at >= 0, "the page carries no settings")
    try:
        found = json.JSONDecoder().raw_decode(html, at + len("Drupal.settings, "))[0]
    except ValueError:
        raise _NotParsed("the page settings are not readable") from None
    return found if isinstance(found, dict) else {}


def _archive_page(html: str) -> Row:
    """An archive page (results or standings): menu, chosen season and round, form key, table rows, postseason links."""
    # Else it could pass for a round without games. The site's cache adds a comment behind the tag.
    _need("</html>" in html, "the page is cut off")
    root = _dom(html)
    menu, rounds = root.find("select", id="edit-competizione"), root.find("select", id="edit-round")
    _need(menu is not None and rounds is not None, "the archive's form changed")
    assert menu is not None and rounds is not None
    form = menu.parent
    while form is not None and form.tag != "form":
        form = form.parent
    _need(form is not None, "the archive's form changed")
    assert form is not None
    hidden = {n.attrs.get("name"): n.attrs.get("value") for n in form.findall("input")}
    links = {n.attrs.get("href") or "" for n in root.findall("a")}
    return {
        "form": {k: hidden[k] for k in ("form_build_id", "form_id") if hidden.get(k)},
        "menu": {o.attrs.get("value") or "": o.text() for o in menu.findall("option")},
        "chosen": _selected(menu),
        "rounds": {o.attrs.get("value") or "": o.text() for o in rounds.findall("option")},
        "round": _selected(rounds),
        "refused": any("scelta non valida" in n.text() for n in root.findall("div", "alert-danger")),
        "table": [r for table in form.findall("table") for r in _rows_of(table)],
        "postseason": sorted(h for h in links if re.fullmatch(r"/serie/1/playoff-playout/\d{4}/\w+", h)),
    }


#: Ending of a competition code -> stage.
_STAGES = (
    (r"_ply$", "playoff"),
    (r"_pli$", "play_in"),
    (r"_plo$", "playout"),
    (r"_clock$", "clock_round"),
    (r"_2ph|_ph2$", "second_phase"),
)


def _stage(competition: str) -> str:
    return next((stage for pattern, stage in _STAGES if re.search(pattern, competition)), "regular")


def _archive_games(page: Row, season: int, competition: str, round_: str) -> list[Row]:
    """The games an archive page lists; a link to another season or competition is refused."""
    table = page["table"]
    _need(
        table and _texts(table[0]) == ["Data", "Casa", "Ospite", "Risultato", "Tabellino", "Impianto"],
        "the table changed",
    )
    out = []
    for cells in table[1:]:
        _need(len(cells) == 6, "an archive row of the wrong width")
        when, home, away, score, _sheet, arena = _texts(cells)
        link = cells[3].find("a")
        at = re.fullmatch(r"/wp/match/([\w-]+)/(\w+)/(x\d{4})", (link.attrs.get("href") or "") if link else "")
        _need(at and at.groups()[1:] == (competition, season_code(season)), f"{home} - {away}: the link is not ours")
        points = re.fullmatch(r"(\d+) - (\d+)", score)
        _need(at and points, f"{home} - {away}: unreadable score {score!r}")
        assert at is not None and points is not None
        done = {points[1], points[2]} != {"0"}  # as in the feed: 0-0 is a game that was not played
        day, tipoff = _day(when)
        _need(day and _in_season(day, season), f"{home} - {away}: {when!r} is not in season {season}")
        out.append(
            {
                "season": season,
                "competition": competition,
                "game_id": at[1],
                "stage": _stage(competition),
                "round": round_,
                "round_name": page["rounds"].get(round_) if round_ != "all" else None,
                "game_date": day,
                "tipoff_local": tipoff,
                "is_finished": done,
                "home_team": home,
                "away_team": away,
                "home_score": points[1] if done else None,
                "away_score": points[2] if done else None,
                "arena": arena if arena != "-" else None,
            }
        )
    return out


def _feed_games(rows: Any, season: int, competition: str, round_: str | None) -> list[Row]:
    """The games of one file of the site's schedule feed. ``round_`` is None for a postseason file."""
    _need(isinstance(rows, list) and rows and all(isinstance(r, dict) for r in rows), "the feed lists no games")
    out = []
    for g in rows:
        day, tipoff = _day(f"{g.get('date')} {g.get('time')}")
        _need(isinstance(g.get("gameid"), str) and "teamid_home" in g, "the feed's layout changed")
        _need(_in_season(day, season), f"{g['gameid']}: {day} is not in season {season}")
        _need(
            round_ is None or g.get("round") in (None, round_), f"{g['gameid']}: round {g.get('round')}, not {round_}"
        )
        scores = [_int(g.get("score_home")), _int(g.get("score_away"))]
        # Older files carry no status: a score means played. A forfeit is 20-0.
        done = g["game_status"] == "finished" if g.get("game_status") else None not in scores and scores != [0, 0]
        _need(not done or None not in scores, f"{g['gameid']}: finished, but without a score")
        out.append(
            {
                "season": season,
                "competition": competition,
                "game_id": g["gameid"],
                "stage": _stage(competition),
                "round": g.get("round") or round_,
                "round_name": None if round_ else g.get("group"),
                "group": g.get("group") if round_ else None,
                "game_date": day,
                "tipoff_local": tipoff,
                "is_finished": done,
                "home_team_id": g.get("teamid_home"),
                "home_team": g.get("teamname_home"),
                "away_team_id": g.get("teamid_away"),
                "away_team": g.get("teamname_away"),
                "home_score": scores[0] if done else None,
                "away_score": scores[1] if done else None,
                "arena": g.get("arena"),
            }
        )
    return out


_ARCHIVE_STANDINGS = [
    "",
    *["Pti", "G", "V", "P", "%", "PF", "PS", "Diff", "VC", "PC", "VF", "PF", "STRISCIA"],
    "ULTIME 5",
]


def _archive_standings(page: Row) -> list[Row]:
    table = [_texts(r) for r in page["table"]]
    _need(table and table[0] == _ARCHIVE_STANDINGS, "the standings table changed")
    keys = [
        "team",
        "points",
        "games",
        "wins",
        "losses",
        "win_percentage",
        "points_for",
        "points_against",
        "_",
        "home_wins",
        "home_losses",
    ]
    keys += ["away_wins", "away_losses", "_", "last_five"]
    _need(all(len(r) == len(keys) for r in table), "a standings row of the wrong width")
    return [{**dict(zip(keys, r, strict=True)), "position": i} for i, r in enumerate(table[1:], 1)]


def _feed_standings(rows: Any) -> list[Row]:
    lines = list(rows.values()) if isinstance(rows, dict) else rows
    _need(isinstance(lines, list) and lines and all(isinstance(r, dict) for r in lines), "the feed lists no teams")
    names = {
        "team_id": "teamid",
        "team": "teamname",
        "wins": "win",
        "losses": "loss",
        "win_percentage": "winpercent",
        "points_for": "score",
        "points_against": "against",
        "home_wins": "winhome",
        "home_losses": "losshome",
        "away_wins": "winaway",
        "away_losses": "lossaway",
        "last_five": "last5",
    }
    names |= {c: c for c in ("position", "points", "games")}
    _need(all(set(names.values()) <= set(r) for r in lines), "the feed's layout changed")
    return [_pick(r, names) for r in lines]


def _pick(row: Row, names: dict[str, str]) -> Row:
    return {new: row.get(old) for new, old in names.items()}


# ------------------------------------------------------------------------------------ team and player pages
_ROSTER_HEAD = ["N°", "Atleta", "Ruolo", "Anno Nasc.", "Alt. (cm)", "Peso (kg)", "Naz. Sport"]


def _roster_page(html: str, team_id: int) -> list[Row]:
    """The roster on a team page. The page's address and staff are not read."""
    root = _dom(html)
    title, wrapper = root.find("h1"), root.find("div", id="roster-wrapper")
    logo = _logo_id(root.find("div", "group-left") or root)
    _need(logo in (None, team_id), f"the page is for team {logo}, not {team_id}")
    table = wrapper.find("table") if wrapper else None
    if table is None:
        raise _NotParsed("the site lists no roster for this team", empty=True)
    rows = _rows_of(table)
    _need(_texts(rows[0]) == _ROSTER_HEAD, "the roster's columns changed")
    out = []
    for cells in rows[1:]:
        _need(len(cells) == len(_ROSTER_HEAD), "a roster row of the wrong width")
        number, name, role, born, height, weight, country = _texts(cells)
        photo = cells[1].find("img")
        key = re.search(r"/player/(x\d{4})/(A\d+)\.", (photo.attrs.get("src") or "") if photo else "")
        out.append(
            {
                "season": _end_year(key[1]) if key else None,
                "team_id": team_id,
                "team": title.text() if title else None,
                "player_id": key[2] if key else None,
                "player_name": name,
                "jersey_number": number,
                "position": role,
                "birth_date": _day(born)[0],
                "height_cm": height,
                "weight_kg": weight,
                "nationality": country,
            }
        )
    if not out:
        raise _NotParsed("the site lists no roster for this team", empty=True)
    return out


def _player_page(html: str, player_id: str) -> Row:
    """A player page: ``{player, seasons}``."""
    root = _dom(html)
    box = root.find("div", "player-info-wrapper")
    _need(box is not None, "no player profile on the page")
    assert box is not None
    photo = re.search(r"/player/x\d{4}/(A\d+)\.", " ".join(i.attrs.get("src") or "" for i in box.findall("img")))
    _need(photo is None or photo[1] == player_id, f"the page is for player {photo and photo[1]}, not {player_id}")

    def text(cls: str) -> str | None:
        node = box.find("div", cls)
        return node.text() if node else None

    spec = {}
    for li in box.findall("li"):
        label, value = li.find("span", "spec-label"), li.find("span", "spec-value")
        if label and value:
            spec[label.text().rstrip(":")] = value.text()
    player = {
        "player_id": player_id,
        "player_name": text("player-name"),
        "jersey_number": text("num-maglia"),
        "position": text("ruolo"),
        "birth_date": _day(spec.get("Data di nascita"))[0],
        "height_cm": (spec.get("Altezza") or "").removesuffix(" cm"),
        "weight_kg": (spec.get("Peso") or "").removesuffix(" kg"),
        "nationality": spec.get("Nazionalità"),
        "team_id": _logo_id(box),
        "team": spec.get("Società"),
    }
    _need(player["player_name"], "no player name on the page")
    return {"player": player, "seasons": _career(root, player_id)}


def _career(root: _Node, player_id: str) -> list[Row]:
    """The career totals, one row per competition and club. The season, competition and team id come from the menu."""
    title = next((h for h in root.findall("h4", "table-title") if h.text() == "Totali"), None)
    table = title.parent.find("table") if title and title.parent else None
    if table is None:
        return []
    menu = root.find("select", id="edit-campionato")
    keys = [(o.text(), o.attrs.get("value") or "") for o in menu.findall("option")] if menu else []
    rows = [_texts(r) for r in _rows_of(table)][1:]
    _need(rows and rows[0] == _CAREER_HEAD, "the career table's columns changed")
    _need([r[0] for r in rows[1:]] == [label for label, _v in keys], "the career table and its menu differ")
    names = ["points", "games", *[c for c, _d in _BOX_ORDER[1:-1]]]
    out = []
    for (label, value), cells in zip(keys, rows[1:], strict=True):
        at = re.fullmatch(r"(\w+)_(x\d{4})_(\d+)", value)
        _need(at and len(cells) == len(_CAREER_HEAD), f"{label}: an unreadable career row")
        assert at is not None
        name, _, team = label.partition(": ")
        out.append(
            {
                "player_id": player_id,
                "season": _end_year(at[2]),
                "competition": at[1],
                "competition_name": re.sub(r" \d\d/\d\d$", "", name),
                "team_id": at[3],
                "team": team,
                **{c: v for c, v in zip(names, cells[1:], strict=True) if c},
            }
        )
    return out


# ------------------------------------------------------------------------------------------ public parsers
def _frame(short: str, rows: list[Row], return_as_pandas: bool) -> Frame:
    schema = SCHEMAS[short]
    data = {col: [_COERCE[dtype](r.get(col)) for r in rows] for col, dtype in schema.items()}
    df = pl.DataFrame(data, schema=schema)
    return _as_pandas(df) if return_as_pandas else df


def _body(raw: Any) -> tuple[Any, Row]:
    """The rows of a raw record and the request that asked for them."""
    if not isinstance(raw, dict):
        return raw, {}
    asked = raw.get("_request")
    return raw.get("rows"), asked if isinstance(asked, dict) else {}


def _records(body: Any) -> list[Row]:
    return [r for r in body if isinstance(r, dict)] if isinstance(body, list) else []


def _flat(short: str, raw: Any, return_as_pandas: bool) -> Frame:
    body, asked = _body(raw)
    return _frame(short, [{**asked, **r} for r in _records(body)], return_as_pandas)


class _Game:
    """A match page's record with the lookups its parsers share."""

    def __init__(self, raw: Any) -> None:
        body, asked = _body(raw)
        body = body if isinstance(body, dict) else {}
        self.keys = {k: asked.get(k) for k in _KEYS}
        self.head: Row = body["game"] if isinstance(body.get("game"), dict) else {}
        self.sides = _records(body.get("sides"))
        self.plays = _records(body.get("plays"))
        self.timed, self.reordered = body.get("timed") is True, body.get("reordered") is True
        self.teams = body["teams"] if isinstance(body.get("teams"), list) else [s.get("team") for s in self.sides]
        if not self.head or len(self.teams) != 2:
            self.head, self.sides, self.plays = {}, [], []

    def side(self, side: int | None) -> Row:
        if side is None:
            return {}
        ids, other = self.head["team_ids"], 1 - side
        return {
            "team_id": ids[side],
            "team": self.teams[side],
            "opponent_id": ids[other],
            "opponent": self.teams[other],
            "is_home": side == 0,
        }


@_data_only
def parse_lnp_schedule(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a season's schedule.

    Args:
        raw: the wrapper's raw record (``return_parsed=False``): ``{"rows": [game, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per game of every stage. Team ids are null before 2016-17 and in the clock rounds (``ita2_clock``),
        where the site lists names only. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_schedule
            lnp_schedule(season=2026).filter(pl.col("stage") == "playoff")
    """
    return _flat("schedule", raw, return_as_pandas)


@_data_only
def parse_lnp_standings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a competition's standings.

    Args:
        raw: the wrapper's raw record: ``{"rows": [team, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team in table order. Team ids are null where the site's archive serves the table. A typed zero-row
        frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_standings
            lnp_standings(season=2026, competition="ita2").select("position", "team", "wins")
    """
    return _flat("standings", raw, return_as_pandas)


@_data_only
def parse_lnp_game(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's header.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": ..., "sides": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_game
            lnp_game(season=2026, competition="ita2", game_id="ita2_4")
    """
    g = _Game(raw)
    if not g.sides:
        return _frame("game", [], return_as_pandas)
    home, away = g.side(0), g.side(1)
    periods = g.head["periods"]
    minutes = _int(g.sides[0]["totals"]["minutes"]) or 200
    row = {
        **g.keys,
        **g.head,
        "home_team_id": home["team_id"],
        "home_team": home["team"],
        "away_team_id": away["team_id"],
        "away_team": away["team"],
        "home_score": g.head["score"][0],
        "away_score": g.head["score"][1],
        "overtimes": _periods_played(g.head, g.sides) - 4 if periods else round((minutes - 200) / 25),
        "periods_match_final": [sum(p[i] for p in periods) for i in (0, 1)] == g.head["score"] if periods else None,
    }
    return _frame("game", [row], return_as_pandas)


@_data_only
def parse_lnp_periods(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's points by period.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": ..., "sides": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per period, overtimes after 4, as the site prints them: a few games have all overtimes in one row, or
        none. Zero rows for a game whose page has no period line (2001-02) or one that lost a quarter, and a typed
        zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_periods
            lnp_periods(season=2026, competition="ita2_ply", game_id="ita2_ply_76")
    """
    g = _Game(raw)
    line = enumerate(g.head.get("periods") or [], 1)
    rows = [{**g.keys, "period": n, "home_score": home, "away_score": away} for n, (home, away) in line]
    return _frame("periods", rows, return_as_pandas)


@_data_only
def parse_lnp_box_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's player box score.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": ..., "sides": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player, home team first. Player ids and shirt numbers are null in old games, which print names
        only. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_box_players
            lnp_box_players(season=2026, competition="ita2", game_id="ita2_4").sort("points", descending=True)
    """
    g = _Game(raw)
    rows = [{**g.keys, **g.side(i), **p} for i, side in enumerate(g.sides) for p in side["players"]]
    return _frame("box_players", rows, return_as_pandas)


@_data_only
def parse_lnp_box_teams(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's team box score.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": ..., "sides": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per team, home team first. The totals include the rebounds, turnovers and fouls the site charges to
        the team and to no player; the 2012-13 pages charge none. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_box_teams
            lnp_box_teams(season=2026, competition="ita2", game_id="ita2_4").select("team", "points", "rebounds")
    """
    g = _Game(raw)
    rows = [{**g.keys, **g.side(i), **side["totals"]} for i, side in enumerate(g.sides)]
    return _frame("box_teams", rows, return_as_pandas)


@_data_only
def parse_lnp_pbp(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a game's play-by-play.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"game": ..., "teams": [...], "plays": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per event, in game order. The site has no shot positions: ``shot_zone`` is its wording (in the area,
        outside it, three, dunk). A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_pbp
            lnp_pbp(season=2026, competition="ita2", game_id="ita2_4").filter(pl.col("event_type") == "shot")
    """
    g = _Game(raw)
    rows = []
    for index, play in enumerate(g.plays, 1):
        kind, value, made, zone = _event(play["text"])
        period, elapsed = play["period"], play["elapsed"] if g.timed else None
        left = _period_end(period) - elapsed if elapsed is not None else None
        if kind == "unlabeled" and left == 0:
            kind = "period_end"
        if kind == "block" and not g.timed:
            kind = "block_or_received"  # 2012-13 prints "Stoppata" for both teams, the blocker's and the shooter's
        rows.append(
            {
                **g.keys,
                **g.side(play["side"]),
                "event_index": index,
                "period": period,
                "clock": f"{left // 60:02d}:{left % 60:02d}" if left is not None else None,
                "seconds_remaining": left,
                "seconds_elapsed": elapsed,
                "player_id": play["player_id"],
                "player_name": play["player_name"],
                "event_type": kind,
                "event_text": play["text"],
                "shot_value": value,
                "shot_made": made,
                "shot_zone": zone,
                "points": (value if made else 0) if value else 0,
                "home_score": play["score"][0],
                "away_score": play["score"][1],
                "is_reordered": g.reordered,
            }
        )
    return _frame("pbp", rows, return_as_pandas)


@_data_only
def parse_lnp_roster(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a team's current roster.

    Args:
        raw: the wrapper's raw record: ``{"rows": [player, ...], "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per player. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_roster
            lnp_roster(team_id=13088).select("jersey_number", "player_name", "position")
    """
    return _flat("roster", raw, return_as_pandas)


@_data_only
def parse_lnp_player(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a player's profile.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"player": {...}, "seasons": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row. A typed zero-row frame for empty or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_player
            lnp_player(player_id="A53578")
    """
    body = _body(raw)[0]
    player = body.get("player") if isinstance(body, dict) else None
    return _frame("player", [player] if isinstance(player, dict) and player else [], return_as_pandas)


@_data_only
def parse_lnp_player_seasons(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """Parse a player's career totals.

    Args:
        raw: the wrapper's raw record: ``{"rows": {"player": {...}, "seasons": [...]}, "_request": {...}}``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        One row per competition and club, newest first; cups and Serie B count too. A typed zero-row frame for empty
        or malformed input.

    Example:
        Quick start::

            from sportsdataverse.basketball.lnp import lnp_player_seasons
            lnp_player_seasons(player_id="A53578").select("season", "competition_name", "team", "points")
    """
    body = _body(raw)[0]
    return _frame("player_seasons", _records(body.get("seasons") if isinstance(body, dict) else None), return_as_pandas)
