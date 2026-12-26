"""Parsers for the generated ``hunbasket`` wrappers (Hungary's NB I/A, men ``hun`` and women ``whun``).

The data comes from the Hungarian federation's league site, ``hunbasket.hu``: server-rendered HTML pages plus one
JSON helper (the shot chart). Two layers live here:

* :func:`record_for` turns a page into a plain record (dicts and lists, JSON-safe) and refuses anything that is not
  the page asked for: another season, stage or game, header drift, an unfinished game, totals that do not add up. A
  refusal is :class:`_NotParsed`; ``hunbasket_runtime`` raises it in the package's error vocabulary.
* Each public ``parse_hunbasket_*`` takes that record (what a wrapper returns with ``return_parsed=False``) and
  returns a polars frame, or pandas with ``return_as_pandas=True``. An empty or missing record gives a zero-row
  frame with the documented columns and dtypes.

**Season** is the END year (2026 = 2025-26); the site's own key is ``x2526``.

**Stages.** The site keeps each part of a season under its own code: ``hun`` / ``whun`` is the regular season,
``hun_ply`` the playoffs, ``hun_plo`` or ``whun_plya`` the relegation round, ``hun_2phu`` a second phase.

**Id key spaces.**

* ``game_code`` (text, ``hun_ply_134707``) is the site's game key; ``game_no`` is its number. In older seasons the
  number restarts in every season and stage, so a game's key is (``season``, ``game_code``).
* ``team_id`` (``Int64``) is the club, the same in every season. Club names change with the sponsor.
* ``player_id`` is text by design: the site's ids carry a letter (``A53266`` men, ``B12522`` women).
"""

from __future__ import annotations

import re
import unicodedata
import warnings
from datetime import date, datetime, timezone
from itertools import combinations
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

import lxml.html
import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas

__all__ = [
    "parse_hunbasket_box_players",
    "parse_hunbasket_box_teams",
    "parse_hunbasket_game",
    "parse_hunbasket_pbp",
    "parse_hunbasket_periods",
    "parse_hunbasket_player",
    "parse_hunbasket_player_career",
    "parse_hunbasket_roster",
    "parse_hunbasket_schedule",
    "parse_hunbasket_shots",
    "parse_hunbasket_stages",
    "parse_hunbasket_standings",
]

Frame = Union[pl.DataFrame, pd.DataFrame]
Spec = Dict[str, Any]
Row = Dict[str, Any]

INT, F, S, B, D = pl.Int64, pl.Float64, pl.Utf8, pl.Boolean, pl.Date

#: Stage suffixes the site lists beside the league's stages that are other competitions: the Hungarian Cup and the
#: Hungarian-Slovak final four. ``wmel`` (the women's Central European League) has a prefix of its own.
_NOT_LEAGUE = frozenset({"cup", "svk"})
_GAME_CODE = re.compile(r"(w?hun(?:_[a-z0-9]+)*?)_(\d+)")
_NO_DATA = "Nincs Megjeleníthető adat"


class _NotParsed(Exception):
    """The page is not the data asked for. ``empty`` marks the right page with nothing on it (``NoDataError``)."""

    def __init__(self, msg: str, *, empty: bool = False) -> None:
        super().__init__(msg)
        self.empty = empty


class _NoGames(_NotParsed):
    """The schedule page asked for, with no game on it."""


class _NeedsMatch(_NotParsed):
    """The plays page cannot stand alone; parse it again with the game's match record as ``want["match"]``."""


# ------------------------------------------------------------------------------------ helpers
def _need(cond: Any, msg: str, *, empty: bool = False) -> None:
    if not cond:
        raise _NotParsed(msg, empty=empty)


def _dom(html: str) -> Any:
    return lxml.html.document_fromstring(html)


def _text(node: Any) -> str:
    return " ".join(node.text_content().split())


def _by_class(node: Any, cls: str, tag: str = "*") -> List[Any]:
    """Descendants of ``node`` that carry the class ``cls`` (a whole class name, not a substring)."""
    found = node.xpath(f".//{tag}[contains(concat(' ', normalize-space(@class), ' '), ' {cls} ')]")
    return list(found)


def _one(node: Any, cls: str, what: str) -> Any:
    found = _by_class(node, cls)
    _need(found, f"no {what} (.{cls}) on the page")
    return found[0]


def _int(text: Optional[str]) -> Optional[int]:
    text = (text or "").strip()
    return int(text) if re.fullmatch(r"-?\d+", text) else None


def _num(text: Optional[str]) -> Optional[float]:
    text = (text or "").strip()
    return float(text) if re.fullmatch(r"-?\d+(?:\.\d+)?", text) else None


def _date(text: str) -> Optional[str]:
    """``'2025. 09. 27.'`` -> ``'2025-09-27'``; None when there is no date."""
    m = re.search(r"(\d{4})\. ?(\d{2})\. ?(\d{2})", text)
    try:
        return date(int(m[1]), int(m[2]), int(m[3])).isoformat() if m else None
    except ValueError:
        return None


def _cell(text: Optional[str], read: Callable[[str], Any], what: str) -> Any:
    """A cell as a value: blank is None, and anything else that ``read`` cannot read is refused."""
    text = (text or "").strip()
    value = None if text in ("", "-") else read(text)
    _need(value is not None or text in ("", "-"), f"{what} is {text!r}")
    return value


def _today() -> str:
    return datetime.now(timezone.utc).date().isoformat()


def _time(text: str) -> Optional[str]:
    m = re.search(r"\b(\d{2}:\d{2})\b", text)
    return m[1] if m else None


def _team_id(node: Any) -> int:
    """The club id of the first team link or team logo in ``node``; a club without one is refused."""
    for url in node.xpath("(.//@href | .//@src | ./@href | ./@src)"):
        m = re.search(r"/csapat/x\d{4}/\w+/(\d+)/|/logo/x\d{4}-(\d+)\.", url)
        if m:
            return int(m[1] or m[2])
    raise _NotParsed(f"no club id for {_text(node)[:60]!r}")


def _player_id(node: Any) -> Optional[str]:
    """The player id of the first player link or portrait in ``node``."""
    for url in node.xpath("(.//@href | .//@src)"):
        m = re.search(r"/jatekos/x\d{4}/\w+/([\w-]+)/|/profile/([\w-]+)\.png", url)
        if m and (m[1] or m[2]) != "0":  # 0 is the site's "nobody"
            return m[1] or m[2]
    return None


def site_season(season: int) -> str:
    """The site's key of a season END year.

    Args:
        season: the season END year (2026 = 2025-26).

    Returns:
        ``x`` and the two-digit start and end years (``x2526``).

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket.hunbasket_parsers import site_season

            site_season(2026)  # "x2526"
    """
    return f"x{(season - 1) % 100:02d}{season % 100:02d}"


def _label(season: int) -> str:
    return f"{season - 1}/{season}"


def _need_season(text: str, season: int) -> None:
    """The site answers an unknown season with the current one, so the printed season must be the one asked for."""
    m = re.search(r"\d{4}/\d{4}", text)
    _need(m, f"no season in the page title {text!r}")
    assert m is not None
    _need(m[0] == _label(season), f"the site has no {_label(season)} page (it answered {m[0]})", empty=True)


def split_game_code(game_code: str) -> Tuple[str, int]:
    """Split the site's game code into its stage and number.

    Args:
        game_code: the site's game key, e.g. ``"hun_ply_134707"``.

    Returns:
        ``(stage, game_no)``, e.g. ``("hun_ply", 134707)``.

    Raises:
        ValueError: ``game_code`` is not a code of the men's (``hun``) or women's (``whun``) league.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket.hunbasket_parsers import split_game_code

            split_game_code("hun_ply_134707")  # ("hun_ply", 134707)
    """
    m = _GAME_CODE.fullmatch(game_code) if isinstance(game_code, str) else None
    if not m:
        raise ValueError(f"game_code must look like 'hun_123069' or 'whun_ply_12'; got {game_code!r}")
    return m[1], int(m[2])


def _season_ctx(want: Row) -> Row:
    return {"season": want["season"], "league": want["league"]}


def _game_ctx(want: Row) -> Row:
    stage, game_no = split_game_code(want["game_code"])
    return {**_season_ctx(want), "stage": stage, "game_code": want["game_code"], "game_no": game_no}


# ------------------------------------------------------------------------- stages and schedule
def _stages_record(html: str, want: Row) -> Dict[str, Any]:
    root = _dom(html)
    _need_season(_text(_one(root, "top-articles-title", "title")), want["season"])
    rows: Dict[str, Row] = {}
    for option in root.xpath("//select[@id='phaseselector']/option"):
        stage = option.get("value") or ""
        league = stage.split("_")[0] == want["league"] and stage.split("_")[-1] not in _NOT_LEAGUE
        row = {**_season_ctx(want), "stage": stage, "stage_name": _text(option), "is_league": league, "groups": 0}
        rows.setdefault(stage, row)["groups"] += 1  # one women's season lists its regular season twice
    _need(want["league"] in rows, "the stage list does not hold the regular season")
    return {"stages": list(rows.values())}


def _people(text: str) -> Optional[str]:
    names = [n for n in (" ".join(p.split()) for p in text.split(",")) if n]
    return "; ".join(names) or None


def _after(text: str, label: str) -> Optional[str]:
    return " ".join(text.split(label, 1)[1].split()) or None if label in text else None


def _schedule_record(html: str, want: Row) -> Dict[str, Any]:
    root = _dom(html)
    _need_season(_text(_one(root, "top-articles-title", "title")), want["season"])
    key = f"{site_season(want['season'])}/{want['stage']}"
    rows: List[Row] = []
    for tr in root.xpath("//table[@class='desktop-only']/tbody/tr[.//div[contains(@class, 'game-cell')]]"):
        cell = _one(tr, "game-cell", "score cell")
        href = (cell.xpath(".//a/@href") or [""])[0]
        m = re.search(rf"/{key}/({want['stage']}_(\d+))$", href)
        _need(m, f"a schedule row of another season or stage: {href!r}")
        assert m is not None
        home, away = _one(tr, "home-team-cell", "home club"), _one(tr, "away-team-cell", "away club")
        score = re.fullmatch(r"(\d+)\s*[–-]\s*(\d+)", _text(cell))
        when = _text(_one(tr, "game-date", "date"))
        day = _cell(when, _date, "date")
        status = {"Előzetes": "scheduled"}.get(_text(cell), _text(cell))
        if score:  # the page does not mark a game that is still played
            status = "in_progress" if int(score[1]) == int(score[2]) or (day or "") >= _today() else "final"
        # the next row holds the arena and the officials
        extra = tr.getnext()
        staff = _by_class(extra, "data-group-staff-overview") if extra is not None else []
        lines = [_text(d) for d in staff[0].xpath(".//div[not(*)]")] if staff else []
        rows.append(
            {
                **_season_ctx(want),
                "stage": want["stage"],
                "game_code": m[1],
                "game_no": int(m[2]),
                "round": next((_text(d).rstrip(".") for d in _by_class(tr, "men-lea")), None) or None,
                "date": day,
                "time": _time(when),
                "status": status,
                "home_team_id": _team_id(home),
                "home_team": _text(home) or None,
                "home_score": int(score[1]) if score else None,
                "away_team_id": _team_id(away),
                "away_team": _text(away) or None,
                "away_score": int(score[2]) if score else None,
                "venue": (_text(_by_class(extra, "arena-name")[0]) or None) if staff else None,
                "referees": next((_people(x.split(":", 1)[1]) for x in lines if x.startswith("Játékvezetők:")), None),
                "commissioner": next((_after(x, "Ellenőr:") for x in lines if x.startswith("Ellenőr:")), None),
            }
        )
    linked = set(re.findall(rf"/{key}/({want['stage']}_\d+)['\"]", html))
    _need(rows or not linked, "the schedule table was not found")
    if not rows:
        raise _NoGames(f"the site lists no games for {key}", empty=True)
    got = {r["game_code"] for r in rows}
    _need(got == linked and len(got) == len(rows), f"{len(rows)} schedule rows for {len(linked)} linked games")
    return {"schedule": rows}


# ---------------------------------------------------------------------------------- standings
_STANDINGS_HEAD = ["H.", "M", "%", "PT", "GY", "V", "DOB", "KAP", "SOR", "HA", "VE", "UT.5"]


def _standings_record(html: str, want: Row) -> Dict[str, Any]:
    root = _dom(html)
    _need_season(_text(_one(root, "top-articles-title", "title")), want["season"])
    heads = _by_class(root, "desktop-table-head", "thead")
    _need(heads, f"the site has no table for stage {want['stage']!r}", empty=True)
    chosen = root.xpath("//select[@id='phaseselector']/option[@selected]/@value")
    _need(chosen == [want["stage"]], f"the table is of stage {chosen}, not {want['stage']!r}")
    rows: List[Row] = []
    for head in heads:
        labels = [_text(th) for th in head.xpath("./tr/th")]
        _need([labels[0], *labels[2:]] == _STANDINGS_HEAD, f"standings header changed: {labels}")
        for tr in _by_class(head.getparent(), "desktop-table-body", "tbody")[0].xpath("./tr"):
            c = [_text(td) for td in tr.xpath("./td")]
            _need(len(c) == len(labels), f"a standings row has {len(c)} cells, not {len(labels)}")
            rows.append(
                {
                    **_season_ctx(want),
                    "stage": want["stage"],
                    "rank": _cell(c[0].rstrip("."), _int, "rank"),
                    "team_id": _team_id(tr),
                    "team": c[1],
                    "games": _cell(c[2], _int, "games"),
                    "points_pct": _cell(c[3], _num, "points_pct"),
                    "table_points": _cell(c[4], _int, "table_points"),
                    "wins": _cell(c[5], _int, "wins"),
                    "losses": _cell(c[6], _int, "losses"),
                    "points_for": _cell(c[7], _int, "points_for"),
                    "points_against": _cell(c[8], _int, "points_against"),
                    # GY = win, V = loss
                    "streak": re.sub("^V", "L", re.sub("^GY", "W", c[9])) or None,
                    "home_record": c[10] or None,
                    "away_record": c[11] or None,
                    "last_five": c[12] or None,
                }
            )
    _need(rows, "the standings table is empty", empty=True)
    return {"standings": rows}


# ---------------------------------------------------------------------------- game header, box
#: The box score's label row; the stat columns below follow it one to one.
_BOX_HEAD = "#|Játékos|K.|P.|Idő|S|K|%|S|K|%|S|K|%|S|K|%|V|T|Ö|SZ|EL|SA|KI||SA|KA||O.RTG|D.RTG|TS%|ES%".split("|")
#: The row above it, which tells one ``S K %`` from the next.
_BOX_GROUPS = "|Közeli|Középtávoli|Távoli|Büntető|Lepattanó|Labda|Fault|GP|Blokk|VAL|Fejlett statisztika".split("|")
_SHOOTING: Spec = {
    "close_made": INT,
    "close_att": INT,
    "close_pct": F,
    "mid_made": INT,
    "mid_att": INT,
    "mid_pct": F,
    "fg3_made": INT,
    "fg3_att": INT,
    "fg3_pct": F,
    "ft_made": INT,
    "ft_att": INT,
    "ft_pct": F,
}
_COUNTING: Spec = {
    "reb_def": INT,
    "reb_off": INT,
    "reb_tot": INT,
    "steals": INT,
    "turnovers": INT,
    "fouls": INT,
    "fouls_drawn": INT,
    "assists": INT,
    "blocks": INT,
    "blocks_against": INT,
    "valuation": INT,
}
_BOX_STATS: Spec = {
    "points": INT,
    "minutes": INT,
    **_SHOOTING,
    **_COUNTING,
    "off_rtg": F,
    "def_rtg": F,
    "ts_pct": F,
    "efg_pct": F,
}


def _stat_row(cells: Sequence[str], spec: Spec, what: str) -> Row:
    """``cells`` as the stat columns of ``spec``: blank is null, anything that is not a number is refused."""
    _need(len(cells) == len(spec), f"{what}: {len(cells)} stat cells, not {len(spec)}")
    out: Row = {}
    for (name, kind), cell in zip(spec.items(), cells):
        out[name] = _cell(cell, _int if kind is INT else _num, f"{what}: {name}")
    return out


def _box(table: Any, ctx: Row, side: str, team: Row) -> Tuple[List[Row], Row]:
    trs = table.xpath(".//tr")
    _need(len(trs) > 4 and _team_id(trs[0]) == team["team_id"], f"the {side} box score is another club's")
    groups, labels = ([_text(c) for c in tr.xpath("./td | ./th")] for tr in trs[1:3])
    _need((groups, labels) == (_BOX_GROUPS, _BOX_HEAD), f"box score header changed: {groups} {labels}")
    who = {**ctx, "side": side, **team}
    players: List[Row] = []
    total: Optional[Row] = None
    for tr in trs[3:]:
        cells = tr.xpath("./td | ./th")
        texts = [_text(c) for c in cells]
        what = f"{side} box row {texts[:2]}"
        _need(len(texts) == len(_BOX_HEAD) and total is None, f"{what}: unexpected row")
        stats = _stat_row(texts[3:], _BOX_STATS, what)
        player_id = _player_id(tr)
        is_team = texts[1] == "Csapat"  # rebounds, turnovers and fouls charged to the team
        if not player_id and not is_team:
            _need(texts[1] == "", f"{what}: a player without an id")
            total = {**who, **stats}
            continue
        name = cells[1].xpath(".//span[contains(@class, 'player-link-name')]/@title")
        players.append(
            {
                **who,
                "player_id": player_id,
                "player_name": None if is_team else (" ".join(name[0].split()) if name else texts[1]),
                "jersey": texts[0] or None,
                "is_team": is_team,
                "starter": texts[2] == "*",
                **stats,
            }
        )
    _need(total is not None and players, f"the {side} box score has no total row or no players")
    assert total is not None
    return players, total


def _match_record(html: str, want: Row) -> Dict[str, Any]:
    root, ctx = _dom(html), _game_ctx(want)
    title = _text(_one(root, "top-articles-title", "title"))
    _need_season(title, want["season"])
    chart = root.xpath("//canvas[@id='shootingChart']")
    echo = [(c.get("data-gamecode"), c.get("data-nat")) for c in chart]
    _need(echo == [(want["game_code"], ctx["stage"])], f"the page is of game {echo}, not {want['game_code']}")
    when = _text(_one(root, "schedule-main-info-date", "date"))
    clubs = _by_class(root, "main-info-team", "a")
    # an unknown game renders an empty page dated 1970-01-01
    _need(not when.startswith("1970") and len(clubs) == 2, f"the site has no game {want['game_code']}", empty=True)
    teams = [{"team_id": _team_id(a), "team": _text(_one(a, "main-info-team-name", "club name"))} for a in clubs]
    score = re.fullmatch(r"(\d+)\s*-\s*(\d+)", _text(_one(root, "main-info-res", "result")))
    quarters = _by_class(root, "main-info-quarters")
    periods = [(int(h), int(a)) for h, a in re.findall(r"(\d+)\s*-\s*(\d+)", _text(quarters[0]) if quarters else "")]
    final = (int(score[1]), int(score[2])) if score else (0, 0)
    _need(final[0] != final[1] and len(periods) >= 4, f"game {want['game_code']} is not finished")
    added = (sum(p[0] for p in periods), sum(p[1] for p in periods))
    info = [_text(p) for p in _by_class(root, "main-info-col")]

    tables = [t for t in root.xpath("//table") if [_text(c) for c in t.xpath("(.//tr)[3]/th")][:2] == _BOX_HEAD[:2]]
    _need(len(tables) == 2, f"{len(tables)} box score tables, not 2")
    players: List[Row] = []
    totals: List[Row] = []
    for i, side in enumerate(("home", "away")):
        rows, total = _box(tables[i], ctx, side, teams[i])
        points = sum(r["points"] or 0 for r in rows)
        _need(
            points == total["points"] == final[i],
            f"{side} players score {points}, the team row {total['points']}, the final score is {final[i]}",
        )
        # a live game shows its score so far; a finished one has 200 player-minutes, plus 25 an overtime
        full = 200 + 25 * (len(periods) - 4)
        _need((total["minutes"] or 0) >= full, f"{side} has {total['minutes']} of {full} minutes: not finished")
        players += rows
        totals.append(total)
    game = {
        **ctx,
        "competition": re.sub(r"\s*-\s*\d{4}/\d{4}$", "", title) or None,
        "round": next((_text(p).replace(". forduló", "") for p in _by_class(root, "schedule-main-info-round")), None),
        "date": _cell(when, _date, "date"),
        "time": _time(when),
        "home_team_id": teams[0]["team_id"],
        "home_team": teams[0]["team"],
        "home_score": final[0],
        "away_team_id": teams[1]["team_id"],
        "away_team": teams[1]["team"],
        "away_score": final[1],
        "overtimes": len(periods) - 4,
        "venue": next((_after(x, "Helyszín:") for x in info if x.startswith("Helyszín:")), None),
        "referees": next((_people(x.split(":", 1)[1]) for x in info if x.startswith("Játékvezetők:")), None),
        "commissioner": next((_after(x, "Ellenőr:") for x in info if x.startswith("Ellenőr:")), None),
    }
    gap = added != final  # the players and the club totals agree with the final score, so the period scores are wrong
    points = [(None, None)] * len(periods) if gap else periods
    return {
        "game": [game],
        "periods": [{**ctx, "period": i, "home_points": h, "away_points": a} for i, (h, a) in enumerate(points, 1)],
        "box_players": players,
        "box_teams": totals,
        "period_scores_gap": gap,
        "starters": [sum(p["starter"] for p in players if p["side"] == s) for s in ("home", "away")],
    }


# --------------------------------------------------------------------------------------- plays
#: The site's play labels -> (event_type, shot_type, made, points).
_SHOT_WORDS = {
    "közeli": ("two", 2),
    "középtávoli": ("mid_range", 2),
    "zsákolás": ("dunk", 2),
    "hárompontos": ("three", 3),
}
_PLAYS: Dict[str, Tuple[str, Optional[str], Optional[bool], int]] = {
    **{f"sikeres {w}": (f"made_{v}pt", kind, True, v) for w, (kind, v) in _SHOT_WORDS.items()},
    **{f"sikertelen {w}": (f"missed_{v}pt", kind, False, 0) for w, (kind, v) in _SHOT_WORDS.items()},
    "sikeres büntető": ("made_ft", "free_throw", True, 1),
    "sikertelen büntető": ("missed_ft", "free_throw", False, 0),
    "védőlepattanó": ("rebound_def", None, None, 0),
    "támadólepattanó": ("rebound_off", None, None, 0),
    "gólpassz": ("assist", None, None, 0),
    "eladott labda": ("turnover", None, None, 0),
    "labdaszerzés": ("steal", None, None, 0),
    "blokk": ("block", None, None, 0),
    "kapott blokk": ("blocked", None, None, 0),
    "kiharcolt foult": ("foul_drawn", None, None, 0),
    "időkérés": ("timeout", None, None, 0),
}
_SUB = re.compile(r"(.*?)\s*- csere -\s*(.*)")


#: The id the site gives a player it does not know: the side and a number of that one game (``SPIh3``, ``SPIv-4``).
_STAND_IN = re.compile(r"SPI[hv]-?\d+")


def _clock(text: str) -> Tuple[int, int]:
    """``'Q1 / 00:22'`` -> (1, 22): the site's clock counts up from the start of the period."""
    m = re.fullmatch(r"Q(\d+)\s*/\s*(\d+):(\d{2})", text)
    _need(m, f"unreadable play clock {text!r}")
    assert m is not None
    return int(m[1]), int(m[2]) * 60 + int(m[3])


def _start(period: int) -> int:
    """The second of the game at which a period starts: 10-minute quarters, 5-minute overtimes."""
    return 600 * (period - 1) if period <= 5 else 2400 + 300 * (period - 5)


def _period_at(second: int) -> int:
    """The period a second of the game is in; the second between two periods is the end of the first."""
    period = 1
    while second > _start(period + 1):
        period += 1
    return period


def _by_period(plays: Sequence[Row]) -> Dict[Tuple[Any, str], int]:
    points: Dict[Tuple[Any, str], int] = {}
    for p in plays:
        if p["points"]:
            points[p["period"], p["side"]] = points.get((p["period"], p["side"]), 0) + p["points"]
    return points


def _set_time(plays: List[Row], quarters: Sequence[Tuple[int, int]]) -> List[int]:
    """Set ``period`` and the clock of every play; return the periods whose points are not the page's own.

    Two things go wrong with the printed clock. When the scorer's table misses the end of a period the clock runs on,
    and every later period is printed one too low: ``Q2 / 14:00`` is the fourth minute of the third quarter. And a play
    typed in late can carry a clock near the full hour (``Q3 / 44:21``), counted back from the start of the period in
    most games (minute 5 of the first quarter), but not in all: its period is set only when the period scores tell.
    """
    clocks = [(p["site_period"], p.pop("site_clock")) for p in plays]

    def put(p: Row, period: Optional[int], second: Optional[int]) -> None:
        gone = second - _start(period) if second is not None and period else None
        p["period"], p["seconds_elapsed"] = period, gone
        p["clock"] = f"{gone // 60:02d}:{gone % 60:02d}" if gone is not None else None
        p["seconds_left"] = _start(period + 1) - _start(period) - gone if gone is not None and period else None

    late: List[Tuple[Row, int, int]] = []
    opened = False
    for i, (p, (printed, gone)) in enumerate(zip(plays, clocks)):
        second = _start(printed) + gone
        if gone > 1200:
            late.append((p, printed, second - 3600))
            put(p, None, None)
            continue
        period = _period_at(second) if gone else printed
        # at 10:00 of a clock that runs on, the substitutions are the start of the next period
        ahead = next(((q, g) for q, g in clocks[i + 1 :] if q != printed or gone != g <= 1200), (0, 0))
        runs_on = second == _start(period + 1) and ahead[0] == printed and ahead[1] > gone
        opened = runs_on and (opened or p["event_type"] == "substitution")
        put(p, period + opened, second)

    want = {(n, side): v for n, q in enumerate(quarters, 1) for side, v in zip(("home", "away"), q) if v}
    if late:
        fits = []
        for back in (True, False):
            for p, printed, second in late:
                p["period"] = (_period_at(second) if second >= 0 else None) if back else printed
            fits.append(_by_period(plays) == want)
        for p, printed, second in late:
            if fits == [True, False] and second >= 0:
                put(p, _period_at(second), second)
            else:  # no true clock, and a period only when the scores settle it
                put(p, printed if fits == [False, True] else None, None)
    got = _by_period(plays)
    return sorted({k[0] for k in {*got, *want} if got.get(k) != want.get(k) and k[0]})


def _words(name: Optional[str]) -> frozenset:
    plain = "".join(c for c in unicodedata.normalize("NFKD", name or "") if not unicodedata.combining(c))
    return frozenset(re.findall(r"\w+", plain.casefold()))


def _own_ids(plays: Sequence[Row], box: Sequence[Row]) -> None:
    """Give a player the plays name by another id the id of the box score: same club and shirt number, or same name."""
    seen: Dict[Tuple[str, str], Tuple[set, set]] = {}
    for p in plays:
        if p["player_id"]:
            jerseys, names = seen.setdefault((p["side"], p["player_id"]), (set(), set()))
            jerseys.add(p["jersey"])
            names.update(_words(p["player_name"]))
    own: Dict[Tuple[str, str], Optional[str]] = {}
    for (side, player_id), (jerseys, names) in seen.items():
        club = [(b["player_id"], b["jersey"], _words(b["player_name"])) for b in box if b["side"] == side]
        if any(player_id == b[0] for b in club):
            continue
        fit = [b[0] for b in club if b[0] and b[1] and b[1] in jerseys and b[2] & names]
        if len(fit) != 1:
            fit = [b[0] for b in club if b[0] and names and b[2] and (names <= b[2] or b[2] <= names)]
        own[side, player_id] = fit[0] if len(fit) == 1 else None if _STAND_IN.fullmatch(player_id) else player_id
    for p in plays:
        p["player_id"] = own.get((p["side"], p["player_id"]), p["player_id"])


def _pbp_record(html: str, want: Row) -> Dict[str, Any]:
    root, ctx = _dom(html), _game_ctx(want)
    _need_season(_text(_one(root, "page-title", "title")), want["season"])
    menu = " ".join(root.xpath("//select/@onchange"))
    _need(f"/{ctx['stage']}/{want['game_code']}/" in menu, f"the play-by-play is not of game {want['game_code']}")
    clubs = [_team_id(i) for i in _by_class(root, "game-header-team-logo", "img")]
    _need(len(clubs) == 2, f"{len(clubs)} clubs in the play-by-play header")
    ids = dict(zip(("home", "away"), clubs))
    plays: List[Row] = []
    closed = False
    for div in _by_class(_one(root, "game-events", "play list"), "game-event-row", "div"):
        if "game-event-header" in div.get("class").split():
            closed = _text(div).endswith(" vége")  # "Q4 - Negyed vége" or "Mérkőzés vége"
            continue
        closed = False
        columns = div.xpath("./div")
        items = _by_class(div, "game-event-item")
        _need(len(columns) == 5 and len(items) == 1, f"a play with {len(columns)} columns and {len(items)} events")
        side = {1: "home", 3: "away"}.get(columns.index(items[0].getparent()), "")
        _need(side and _team_id(div) == ids[side], "a play of a club that is not in this game")
        printed = re.fullmatch(r"(\d+) - (\d+)", _text(_one(div, "game-event-result", "running score")))
        _need(printed, "unreadable running score")
        assert printed is not None
        site_period, site_clock = _clock(_text(_one(div, "game-event-subresult", "play clock")))
        titles, labels = _by_class(items[0], "game-event-item-title"), _by_class(items[0], "game-event-item-subtitle")
        # a team play or a substitution has no title, and its whole text is in the meta block
        text = _text(labels[0] if titles and labels else _one(items[0], "game-event-item-meta", "event"))
        jersey = _text(titles[0].xpath("./span")[0]) if titles else ""
        name = " ".join(_text(n) for n in titles[0].xpath("./strong | ./span[2]")).strip() if titles else ""
        sub = _SUB.fullmatch(text)  # "IN - csere - OUT"; the portrait is the player coming in
        if sub:
            name = sub[1]
        player_id = _player_id(items[0])
        kind, shot, made, points = _PLAYS.get(text, ("substitution" if sub else "other", None, None, 0))
        row = {
            **ctx,
            "site_period": site_period,
            "site_clock": site_clock,
            "home_score": int(printed[1]),
            "away_score": int(printed[2]),
            "side": side,
            "team_id": ids[side],
            "player_id": player_id,
            "site_player_id": player_id,
            "player_name": name or None,
            "jersey": jersey or None,
            "event_type": kind,
            "shot_type": shot,
            "made": made,
            "points": points,
            "event_text": text,
        }
        if sub:
            row["player_out_name"] = sub[2] or None
        plays.append(row)
    _need(plays, f"the site has no plays for game {want['game_code']}", empty=True)

    printed_final = re.fullmatch(r"(\d+) - (\d+)", _text(_one(root, "game-header-times-result", "final score")))
    _need(printed_final, "no final score on the play-by-play page")
    assert printed_final is not None
    final = (int(printed_final[1]), int(printed_final[2]))
    score = (plays[-1]["home_score"], plays[-1]["away_score"])
    made_up = tuple(sum(p["points"] for p in plays if p["side"] == s) for s in ("home", "away"))
    header = _by_class(root, "game-header-times-subresult")
    quarters = [(int(h), int(a)) for h, a in re.findall(r"(\d+)\s*-\s*(\d+)", _text(header[0]) if header else "")]
    unsure = _set_time(plays, quarters)
    last = max((p["period"] or 0 for p in plays), default=0)

    match = want.get("match")
    finished = closed and last >= 4 and score[0] != score[1]
    stand_ins = any(_STAND_IN.fullmatch(p["player_id"] or "") for p in plays)
    if match:
        game = match["game"][0]
        official = (game["home_score"], game["away_score"])
        _need(final == official, f"the plays page has the score {final}, the match page {official}")
        _own_ids(plays, match["box_players"])
    elif not finished:
        raise _NeedsMatch(f"game {want['game_code']} is not finished, or its plays lack the end mark")
    elif stand_ins:
        raise _NeedsMatch(f"the plays of game {want['game_code']} name a player by a stand-in id")
    _need(final in (score, made_up), f"the plays end at {score} and add up to {made_up}, the final score is {final}")

    names = {
        (p["side"], p["player_name"].casefold()): p["player_id"] for p in plays if p["player_name"] and p["player_id"]
    }
    rows: List[Row] = []
    period = 1

    def mark(kind: str) -> None:
        # the site's own marks go wrong in a second overtime, so an end is set where the plays change period
        end = {"period": period, "seconds_left": 0, "event_type": kind, "points": 0}
        rows.append({**ctx, **end, **{k: rows[-1][k] for k in ("home_score", "away_score")}})

    for p in plays:
        if (p["period"] or 0) > period:  # a play typed in late is listed after its period
            if rows:
                mark("period_end")
            period = p["period"]
        rows.append(p)
    mark("period_end")
    mark("game_end")
    for i, r in enumerate(rows, 1):
        r["play_no"] = i
        if r["event_type"] == "substitution":
            r["player_out_id"] = names.get((r["side"], (r["player_out_name"] or "").casefold()))
        if r["period"] in unsure:
            r["period"] = r["clock"] = r["seconds_elapsed"] = r["seconds_left"] = None
    gap = score != final or made_up != final
    return {"pbp": rows, "final": list(final), "score_gap": gap, "unsure_periods": unsure}


# --------------------------------------------------------------------------------------- shots
def _same_period(play: Row, shot: Row) -> bool:
    """The chart files a shot under the printed period, or the next one at the buzzer, and every overtime under 5."""
    ok = {play["site_period"], play["period"] or play["site_period"]}
    if not play["seconds_elapsed"]:  # at 00:00, typed in late with an impossible clock, or in a period that is unsure
        ok.add(play["site_period"] - 1)
    if play["period"] is None:
        ok.add(play["site_period"] + 1)
    if play["seconds_left"] == 0 or play["seconds_elapsed"] == 600:
        ok |= {n + 1 for n in ok}
    return str(shot.get("period")) in {str(min(n, 5)) for n in ok}


def _lay(plays: Sequence[Row], shots: Sequence[Row]) -> List[Dict[int, Row]]:
    """Every way to lay ``shots`` on ``plays`` in order (``play_no`` -> shot) that leaves out nothing but dunks."""
    dunks = [p["play_no"] for p in plays if p["shot_type"] == "dunk"]
    spare = len(plays) - len(shots)
    ways = []
    for out in combinations(dunks, spare) if 0 <= spare <= len(dunks) else ():
        kept = [p for p in plays if p["play_no"] not in out]
        if all(_same_period(p, shot) for p, shot in zip(kept, shots)):
            ways.append({p["play_no"]: shot for p, shot in zip(kept, shots)})
    return ways


def _place(tries: Sequence[Row], chart: Sequence[Row]) -> Optional[Dict[int, Row]]:
    """``play_no`` -> the chart's shot, or None when the chart is not of these attempts.

    Shots are matched player by player, made and missed apart. A chart id the plays do not know stands for the one
    player of the club who has no chart shots yet and whose attempts it fits.
    """
    spots: Dict[int, Row] = {}
    for side, site_side in (("home", "1"), ("away", "0")):
        plays: Dict[Any, Tuple[List[Row], List[Row]]] = {}
        shots: Dict[Any, Tuple[List[Row], List[Row]]] = {}
        for p in tries:
            if p["side"] == side:
                plays.setdefault(p["site_player_id"], ([], []))[p["made"]].append(p)
        for shot in chart:
            if str(shot.get("side")) == site_side:
                shots.setdefault(shot.get("playercode"), ([], []))[bool(shot.get("is_successfull"))].append(shot)
        free = [who for who in plays if who not in shots]
        used = set()
        for who, theirs in shots.items():
            fit = [who] if who in plays else [f for f in free if all(map(_lay, plays[f], theirs))]
            if len(fit) != 1 or fit[0] in used:
                return None
            used.add(fit[0])
            for mine, their in zip(plays[fit[0]], theirs):
                ways = _lay(mine, their)
                if not ways:
                    return None
                # a chart with some of a player's dunks can fit in two ways; only what all ways share is placed
                spots.update({n: shot for n, shot in ways[0].items() if all(w.get(n) is shot for w in ways)})
        if any(p["shot_type"] != "dunk" for who in plays if who not in used for part in plays[who] for p in part):
            return None
    return spots if all(str(shot.get("side")) in ("0", "1") for shot in chart) else None


def shots_record(body: Any, plays: Dict[str, Any], want: Row) -> Dict[str, Any]:
    """Join a game's shot chart to its field-goal attempts.

    The chart names neither the game nor the clock, so it is only trusted when all its shots match the plays, player
    by player (club, made or missed, period, in game order), and only dunks are left over. It leaves out dunks in most
    games; those keep null coordinates.

    Args:
        body: the decoded ``getShootchart`` answer, a list of shots.
        plays: the same game's play-by-play record (:func:`record_for` with ``"pbp"``).
        want: the request: ``season``, ``league`` and ``game_code``.

    Returns:
        ``{"shots": [...]}``, one row per field-goal attempt, with the ``unsure_periods`` of the plays.

    Raises:
        _NotParsed: the chart is empty (``empty``), is not a list of shots, or does not match the plays.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket.hunbasket_parsers import shots_record

            record = shots_record(chart, plays, {"season": 2026, "league": "hun", "game_code": "hun_123069"})
    """
    _need(isinstance(body, list) and all(isinstance(r, dict) for r in body), "the shot chart is not a list of shots")
    _need(body, f"the site has no shot chart for game {want['game_code']}", empty=True)
    tries = [p for p in plays["pbp"] if re.fullmatch(r"(made|missed)_[23]pt", p["event_type"])]
    body = [r for i, r in enumerate(body) if r not in body[:i]]  # some charts list every shot up to four times
    spots = _place(tries, body)
    dunks = sum(p["shot_type"] == "dunk" for p in tries)
    _need(
        spots is not None,
        f"the shot chart ({len(body)} shots) does not match the plays ({len(tries)} attempts, {dunks} of them dunks, "
        "which a chart may leave out)",
    )
    assert spots is not None
    rows = []
    for i, p in enumerate(tries, 1):
        r = spots.get(p["play_no"], {})
        spot = [r.get(k, "missing") if r else None for k in ("x", "y")]
        x, y = (_cell("" if v is None else str(v), _num, "a chart coordinate") for v in spot)
        value = 3 if p["shot_type"] == "three" else 2
        rows.append({**p, "shot_no": i, "shot_value": value, "x": x, "y": y, "chart_player_id": r.get("playercode")})
    return {"shots": rows, "unsure_periods": plays["unsure_periods"]}


# -------------------------------------------------------------------------- rosters and players
_ROSTER_HEAD = ["#", "Játékos", "Nemzetiség", "Születési év", "Poszt", "Magasság", "Súly"]


def _country(node: Any) -> Optional[str]:
    flags = node.xpath(".//img[contains(@class, 'nationality-flag')]/@alt")
    return (flags[0].strip() or None) if flags else None


def _need_own_page(root: Any, path: str) -> None:
    """The season menu of a club or player page marks the page it is on."""
    chosen = root.xpath("//select[contains(@onchange, 'location.href')]/option[@selected]/@value")
    _need(any(path in c for c in chosen), f"the site has no page {path} (it answered {chosen})", empty=True)


def _site_key(want: Row) -> str:
    return f"{site_season(want['season'])}/{want['league']}"


def _roster_record(html: str, want: Row) -> Dict[str, Any]:
    root = _dom(html)
    _need_own_page(root, f"/csapat/{_site_key(want)}/{want['team_id']}/")
    title = _text(_one(root, "top-articles-title", "title"))
    _need_season(title, want["season"])
    tables = [t for t in root.xpath("//table") if [_text(c) for c in t.xpath("(.//tr)[1]/th")] == _ROSTER_HEAD]
    _need(tables, "the roster table was not found")
    team = re.sub(r"\s*-\s*\d{4}/\d{4}$", "", title).split(" - ", 1)[-1]
    rows = []
    for tr in tables[0].xpath(".//tr")[1:]:
        c = [_text(td) for td in tr.xpath("./td")]
        if _NO_DATA in c:
            continue
        _need(len(c) == len(_ROSTER_HEAD) and _player_id(tr), f"unexpected roster row {c}")
        name = tr.xpath(".//a/@title")
        rows.append(
            {
                **_season_ctx(want),
                "team_id": want["team_id"],
                "team": team,
                "player_id": _player_id(tr),
                "player_name": " ".join((name[0] if name else c[1]).split()),
                "jersey": c[0] or None,
                "nationality": _country(tr),
                "birth_year": _cell(c[3], _int, "birth_year"),
                "position": c[4] if c[4] not in ("", "-") else None,
                "height_cm": _cell(c[5].replace("cm", ""), _int, "height"),
            }
        )
    _need(rows, "the roster is empty", empty=True)
    return {"roster": rows}


_CAREER_TABS = {"tab-regular": "regular", "tab-2ph": "second_phase", "tab-playoff": "playoff", "tab-cup": "cup"}
_CAREER_STATS: Spec = {"games": INT, "starts": INT, "points": INT, "minutes": INT, **_SHOOTING, **_COUNTING}
# the career table has one two-point group, not the box score's close and mid-range pair
for _k in ("mid_made", "mid_att", "mid_pct"):
    del _CAREER_STATS[_k]
_CAREER_STATS = {k.replace("close_", "fg2_"): v for k, v in _CAREER_STATS.items()}
_CAREER_HEAD = "Szezon||Csapat|Liga|M.|K.|P.|Idő|S|K|%|S|K|%|S|K|%|V|T|Ö|SZ|EL|SA|KI||SA|KA|".split("|")

_CAREER_GROUPS = "||2 pontos|3 pontos|Büntető|Lepattanó|Labda|Fault|GP|Blokk|Val".split("|")


def _career(root: Any, ctx: Row) -> List[Row]:
    rows: List[Row] = []
    tabs = set(root.xpath("//*[starts-with(@id, 'tab-')]/@id"))
    _need(
        "tab-summary" in tabs and len(tabs) > 1 and tabs <= {*_CAREER_TABS, "tab-summary"},
        f"the career tabs changed: {sorted(tabs)}",
    )
    for tab, part in _CAREER_TABS.items():
        tables = root.xpath(f"//*[@id='{tab}']//table")
        _need(tables or tab not in tabs, f"the career tab {tab} has no table")
        for table in tables:
            trs = table.xpath(".//tr")
            head = [[_text(c) for c in tr.xpath("./td | ./th")] for tr in trs[1:3]]
            _need(head == [_CAREER_GROUPS, _CAREER_HEAD], f"career table header changed: {head}")
            for tr in trs[3:]:
                tds = tr.xpath("./td")
                label = re.fullmatch(r"\d{4}/(\d{4})", _text(tds[0])) if tds else None
                if not label:  # the club and career sums
                    continue
                # a cell holds the average and the sum; the sum is the exact one
                sums = [_text((td.xpath("./span[@class='mode-sum']") or [td])[0]) for td in tds[4:]]
                rows.append(
                    {
                        **ctx,
                        "season": int(label[1]),
                        "part": part,
                        "competition": _text(tds[3]) or None,
                        "team_id": _team_id(tr),
                        "team": _text(tds[2]) or None,
                        **_stat_row(sums, _CAREER_STATS, f"career row {label[0]}"),
                    }
                )
    return rows


def _player_record(html: str, want: Row) -> Dict[str, Any]:
    root = _dom(html)
    _need_own_page(root, f"/jatekos/{_site_key(want)}/{want['player_id']}/")
    head = _one(root, "player-header-name", "player header")
    parts = [_text(d) for d in head.xpath("./div")]
    meta = {
        _text(m.xpath("./span")[0]): _text(m.xpath("./strong")[0]) for m in _by_class(root, "player-header-meta-item")
    }
    club = _by_class(root, "player-header-team")
    ids = {"player_id": want["player_id"], "player_name": parts[0]}
    bio = {
        **_season_ctx(want),
        **ids,
        "jersey": parts[1] or None if len(parts) > 1 else None,
        "team_id": _team_id(club[0]) if club and club[0].xpath(".//a") else None,
        "team": next(iter(club[0].xpath(".//a/@title")), None) if club else None,
        "nationality": _country(head),
        "birth_year": _cell(meta.get("Születési év"), _int, "birth_year"),
        "position": meta.get("Poszt") if meta.get("Poszt") not in ("", "-") else None,
        "height_cm": _cell((meta.get("Magasság") or "").replace("cm", ""), _int, "height"),
    }
    return {"player": [bio], "player_career": _career(root, {"league": want["league"], **ids})}


_RECORDS = {
    "stages": _stages_record,
    "schedule": _schedule_record,
    "standings": _standings_record,
    "match": _match_record,
    "pbp": _pbp_record,
    "roster": _roster_record,
    "player": _player_record,
}


def record_for(kind: str, html: str, want: Row) -> Dict[str, Any]:
    """Parse one page into its record, or refuse it.

    Args:
        kind: ``stages``, ``schedule``, ``standings``, ``match``, ``pbp``, ``roster`` or ``player``.
        html: the page.
        want: the request: ``season`` (END year) and ``league``, plus the page's own key (``stage``, ``game_code``,
            ``team_id`` or ``player_id``).

    Returns:
        A JSON-safe record, one list of rows per frame the page feeds.

    Raises:
        _NotParsed: the page is not the one asked for, or holds nothing (``empty``).

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket.hunbasket_parsers import record_for

            record = record_for("match", html, {"season": 2026, "league": "hun", "game_code": "hun_123069"})
    """
    return _RECORDS[kind](html, want)


# -------------------------------------------------------------------------------------- frames
_SEASON_SPEC: Spec = {"season": INT, "league": S}
_GAME_KEYS: Spec = {**_SEASON_SPEC, "stage": S, "game_code": S, "game_no": INT}
_CLUBS: Spec = {f"{s}_{k}": t for s in ("home", "away") for k, t in (("team_id", INT), ("team", S), ("score", INT))}
_STAFF: Spec = {"venue": S, "referees": S, "commissioner": S}
_PLAY: Spec = {
    "period": INT,
    "clock": S,
    "seconds_elapsed": INT,
    "seconds_left": INT,
    "home_score": INT,
    "away_score": INT,
    "side": S,
    "team_id": INT,
    "player_id": S,
    "player_name": S,
    "jersey": S,
}

#: Frame name -> its columns and dtypes, in order.
SPECS: Dict[str, Spec] = {
    "stages": {**_SEASON_SPEC, "stage": S, "stage_name": S, "is_league": B, "groups": INT},
    "schedule": {**_GAME_KEYS, "round": S, "date": D, "time": S, "status": S, **_CLUBS, **_STAFF},
    "standings": {
        **_SEASON_SPEC,
        "stage": S,
        "rank": INT,
        "team_id": INT,
        "team": S,
        "games": INT,
        "wins": INT,
        "losses": INT,
        "table_points": INT,
        "points_pct": F,
        "points_for": INT,
        "points_against": INT,
        "streak": S,
        "home_record": S,
        "away_record": S,
        "last_five": S,
    },
    "game": {**_GAME_KEYS, "competition": S, "round": S, "date": D, "time": S, **_CLUBS, "overtimes": INT, **_STAFF},
    "periods": {**_GAME_KEYS, "period": INT, "home_points": INT, "away_points": INT},
    "box_players": {
        **_GAME_KEYS,
        "side": S,
        "team_id": INT,
        "team": S,
        "player_id": S,
        "player_name": S,
        "jersey": S,
        "is_team": B,
        "starter": B,
        **_BOX_STATS,
    },
    "box_teams": {**_GAME_KEYS, "side": S, "team_id": INT, "team": S, **_BOX_STATS},
    "pbp": {
        **_GAME_KEYS,
        "play_no": INT,
        **_PLAY,
        "event_type": S,
        "shot_type": S,
        "made": B,
        "points": INT,
        "player_out_id": S,
        "player_out_name": S,
        "event_text": S,
    },
    "shots": {
        **_GAME_KEYS,
        "shot_no": INT,
        "play_no": INT,
        **_PLAY,
        "shot_type": S,
        "shot_value": INT,
        "made": B,
        "points": INT,
        "x": F,
        "y": F,
        "chart_player_id": S,
    },
    "roster": {
        **_SEASON_SPEC,
        "team_id": INT,
        "team": S,
        "player_id": S,
        "player_name": S,
        "jersey": S,
        "position": S,
        "height_cm": INT,
        "birth_year": INT,
        "nationality": S,
    },
    "player": {
        **_SEASON_SPEC,
        "player_id": S,
        "player_name": S,
        "jersey": S,
        "team_id": INT,
        "team": S,
        "position": S,
        "height_cm": INT,
        "birth_year": INT,
        "nationality": S,
    },
    "player_career": {
        "league": S,
        "player_id": S,
        "player_name": S,
        "season": INT,
        "part": S,
        "competition": S,
        "team_id": INT,
        "team": S,
        **_CAREER_STATS,
    },
}


def _frame(raw: Any, name: str, columns: Optional[Sequence[str]], as_pandas: bool) -> Frame:
    """The rows under ``name`` with exactly the columns and dtypes of :data:`SPECS`; zero rows when there are none."""
    spec = dict(SPECS[name])
    for c in columns or ():
        spec.setdefault(c, S)
    rows = raw.get(name) if isinstance(raw, dict) else None
    rows = [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []

    def cell(row: Row, col: str) -> Any:
        v = row.get(col)
        return date.fromisoformat(v) if spec[col] is D and v else v

    df = pl.DataFrame({c: [cell(r, c) for r in rows] for c in spec}, schema=spec)
    return _as_pandas(df) if as_pandas else df


def parse_hunbasket_stages(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The stages the site lists for one season of one league.

    Args:
        raw: the record ``hunbasket_stages`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per stage code. ``is_league`` is false for the other competitions in the list (the Hungarian Cup,
        the Hungarian-Slovak final four, the women's Central European League). ``groups`` is how often the site lists
        the code; above 1 it holds more than one group, and the site serves the games of only one.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_stages, parse_hunbasket_stages

            stages = parse_hunbasket_stages(hunbasket_stages(season=2026, return_parsed=False))
    """
    return _frame(raw, "stages", columns, return_as_pandas)


def parse_hunbasket_schedule(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The games of one season, played and unplayed, one row each.

    Args:
        raw: the record ``hunbasket_schedule`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per game in the site's order, keyed by (``season``, ``game_code``). ``status`` is ``final``,
        ``scheduled`` or, for anything else, the site's own words; only a game with a score has scores.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_schedule, parse_hunbasket_schedule

            games = parse_hunbasket_schedule(hunbasket_schedule(season=2026, return_parsed=False))
    """
    return _frame(raw, "schedule", columns, return_as_pandas)


def parse_hunbasket_standings(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The standings table of one stage.

    Args:
        raw: the record ``hunbasket_standings`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per club in table order.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_standings, parse_hunbasket_standings

            table = parse_hunbasket_standings(hunbasket_standings(season=2026, return_parsed=False))
    """
    return _frame(raw, "standings", columns, return_as_pandas)


def parse_hunbasket_game(raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None) -> Frame:
    """The header of one finished game, one row.

    Args:
        raw: the record a match-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row: round, date, local tip-off time, both clubs with the final score, overtimes, arena and officials.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_game, parse_hunbasket_game

            raw = hunbasket_game(season=2026, game_code="hun_123069", return_parsed=False)
            header = parse_hunbasket_game(raw)
    """
    return _frame(raw, "game", columns, return_as_pandas)


def parse_hunbasket_periods(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The points of each quarter and overtime of one finished game.

    Args:
        raw: the record a match-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per period (5 is the first overtime); the points add up to the final score. When the site's own
        period scores do not, they are null and a ``UserWarning`` says so.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_game, parse_hunbasket_periods

            raw = hunbasket_game(season=2026, game_code="hun_123069", return_parsed=False)
            periods = parse_hunbasket_periods(raw)
    """
    if isinstance(raw, dict) and raw.get("period_scores_gap"):
        warnings.warn(
            f"hunbasket: the period scores of game {(raw.get('_request') or {}).get('game_code')} do not add up to the "
            "final score, so they are null",
            stacklevel=2,
        )
    return _frame(raw, "periods", columns, return_as_pandas)


def parse_hunbasket_box_players(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The player box score of one finished game, home club first.

    Args:
        raw: the record a match-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per listed player, plus the site's team row (``is_team``, null ``player_id``) where it has one: the
        rebounds, turnovers and fouls charged to no player. The rows add up to ``hunbasket_box_teams``.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_game, parse_hunbasket_box_players

            raw = hunbasket_game(season=2026, game_code="hun_123069", return_parsed=False)
            box = parse_hunbasket_box_players(raw)
    """
    if isinstance(raw, dict) and raw.get("starters", [5, 5]) != [5, 5]:
        warnings.warn(
            f"hunbasket: game {(raw.get('_request') or {}).get('game_code')} marks {raw['starters']} starters (home, away), "
            "not five each",
            stacklevel=2,
        )
    return _frame(raw, "box_players", columns, return_as_pandas)


def parse_hunbasket_box_teams(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The team totals of one finished game, home then away.

    Args:
        raw: the record a match-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        Two rows with the same stat columns as the player box score.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_game, parse_hunbasket_box_teams

            raw = hunbasket_game(season=2026, game_code="hun_123069", return_parsed=False)
            teams = parse_hunbasket_box_teams(raw)
    """
    return _frame(raw, "box_teams", columns, return_as_pandas)


def _warn_unsure(raw: Any) -> None:
    if isinstance(raw, dict) and raw.get("unsure_periods"):
        warnings.warn(
            f"hunbasket: the plays of game {(raw.get('_request') or {}).get('game_code')} do not give the page's points "
            f"in period(s) {raw['unsure_periods']}, so ``period`` is null there",
            stacklevel=3,
        )


def parse_hunbasket_pbp(raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None) -> Frame:
    """The play-by-play of one finished game, in game order.

    Args:
        raw: the record ``hunbasket_pbp`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per play, plus a ``period_end`` row after each period and a closing ``game_end`` row, in the site's
        order: a play typed in late is listed after its own period. A substitution carries the player coming in
        (``player_id``) and going out (``player_out_id``, found by name among the club's other plays of the game).
        The site logs fouls as drawn, never who committed them, and blocked shots (``blocked``) only in some games. A
        label this parser does not know is ``other``, as are the site's rows that say only ``2020``, ``9011`` or ``0``.
        The score on a ``period_end`` row is the running one at that place in the list, so it can lack a free throw that
        was typed in late and is listed further down.

        ``period`` and the clock are the play's real ones: the site prints them wrong when its clock ran on past the end
        of a period. ``period`` is null, with a ``UserWarning``, in a period whose plays do not add up to the page's own
        period score, and on a play typed in late whose clock is impossible and whose period the scores do not tell.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.
        It warns (``UserWarning``) when the last running score or the points of the plays miss the final score.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_pbp, parse_hunbasket_pbp

            raw = hunbasket_pbp(season=2026, game_code="hun_123069", return_parsed=False)
            plays = parse_hunbasket_pbp(raw)
    """
    if isinstance(raw, dict) and raw.get("score_gap"):
        warnings.warn(
            f"hunbasket: the plays of game {(raw.get('_request') or {}).get('game_code')} do not add up to the final "
            f"score {raw.get('final')}",
            stacklevel=2,
        )
    _warn_unsure(raw)
    return _frame(raw, "pbp", columns, return_as_pandas)


def parse_hunbasket_shots(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The field-goal attempts of one finished game with their court positions.

    Args:
        raw: the record ``hunbasket_shots`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per attempt in game order. ``x`` / ``y`` are percentages of a full court, home shooting at the left
        basket and away at the right one in every period; they are null on dunks the site's chart leaves out and where
        the chart gives no place, or none that belongs to one shot only.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_shots, parse_hunbasket_shots

            raw = hunbasket_shots(season=2026, game_code="hun_123069", return_parsed=False)
            shots = parse_hunbasket_shots(raw)
    """
    _warn_unsure(raw)
    return _frame(raw, "shots", columns, return_as_pandas)


def parse_hunbasket_roster(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """The roster of one club in one season.

    Args:
        raw: the record ``hunbasket_roster`` returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per player: jersey, position, height, birth year and nationality (older seasons leave some blank).

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_roster, parse_hunbasket_roster

            roster = parse_hunbasket_roster(hunbasket_roster(season=2027, team_id=9003, return_parsed=False))
    """
    return _frame(raw, "roster", columns, return_as_pandas)


def parse_hunbasket_player(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """One player's profile, one row.

    Args:
        raw: the record a player-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row: name, club and jersey in the season asked for, position, height, birth year and nationality.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_player, parse_hunbasket_player

            raw = hunbasket_player(season=2027, player_id="A441088", return_parsed=False)
            profile = parse_hunbasket_player(raw)
    """
    return _frame(raw, "player", columns, return_as_pandas)


def parse_hunbasket_player_career(
    raw: Any, *, return_as_pandas: bool = False, columns: Optional[Sequence[str]] = None
) -> Frame:
    """One player's season-by-season totals.

    Args:
        raw: the record a player-page wrapper returns with ``return_parsed=False``.
        return_as_pandas: return a pandas frame instead of polars.
        columns: documented columns to guarantee (added as nulls when missing).

    Returns:
        One row per season, club and part of the season (``regular``, ``second_phase``, ``playoff``, ``cup``), as
        season totals; divide by ``games`` for the averages the site prints beside them.

    Raises:
        Nothing for an empty or missing record, which gives a zero-row frame; polars' own error for a damaged one.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket import hunbasket_player, parse_hunbasket_player_career

            raw = hunbasket_player(season=2027, player_id="A441088", return_parsed=False)
            career = parse_hunbasket_player_career(raw)
    """
    return _frame(raw, "player_career", columns, return_as_pandas)
