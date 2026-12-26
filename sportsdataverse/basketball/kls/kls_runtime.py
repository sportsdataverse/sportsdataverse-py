"""Runtime for the generated ``kls`` wrappers (``kss-live.com``, the statistics site of Serbia's men's league, KLS).

Every request goes through :data:`SESSION`, a shared polite session (at least one second between requests to the
host; a 403 is never retried) that names itself ``sportsdataverse-py`` and follows no redirect: the site sends some
addresses of one season to another season. A 404 is ``NoDataError``, a 400 or 422 ``ValueError``; any other answer but a 200, a dead connection or
an unreadable page is ``AssetFetchError``.

The pages are HTML and are read here, so a wrapper's raw record holds plain rows and no HTML.

Measured against the live site (2026-12-26): one folder per season (``s2526`` is 2025-26), the first is ``s2324``.
Phase 1 (the page's ``lg``) is the regular season and phase 2 the playoffs. Every id (game, team, player) starts again
at 1 in each season and in each phase. An unknown phase opens the regular season's page, so each page is checked
against the ids asked for. A team's or a player's page does not hold its own id: there only the phase can be checked.
"""

from __future__ import annotations

import re
import warnings
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit

from lxml import etree
from lxml import html as lxml_html

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball import basketball_runtime as _bb
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://kss-live.com"

#: Key the request is stamped under.
REQUEST_KEY = "_request"

#: The site's ``lg`` of each phase.
REGULAR, PLAYOFFS = 1, 2

#: The pooled session every kss-live.com request goes through.
SESSION = _bb.NoRedirectSession()
SESSION.headers["User-Agent"] = "sportsdataverse-py"

_SEASON = r"(?P<season>20\d\d)"
_GAME = rf"^/(?P<game_id>{_SEASON}-(?P<phase>[12])-(?P<game_number>[1-9]\d*))"
_ROUTES = {
    "schedule": re.compile(rf"^/{_SEASON}/rezultati\.php$"),
    "standings": re.compile(rf"^/{_SEASON}/tabela\.php$"),
    "box": re.compile(rf"{_GAME}/box\.php$"),
    "plays": re.compile(rf"{_GAME}/play_by_play\.php$"),
    "team": re.compile(rf"^/{_SEASON}/(?P<phase>[12])/(?P<team_id>[1-9]\d*)/tim_podaci\.php$"),
    "player": re.compile(rf"^/{_SEASON}/(?P<phase>[12])/(?P<player_id>[1-9]\d*)/igrac_stat\.php$"),
}

#: The statistics columns of every table, as the site heads them. Drift in them is an error.
_SHOOTING = ("Ind.", "Po.", "1P", "1P%", "2P", "2P%", "3P", "3P%", "23P", "23P%")
LINE = (*_SHOOTING, "Skok.(N/O)", "Lop.(O/I)", "As.", "Blok.(n/na)", "LG(n/na)")
_STANDINGS = ("Ut.", "P/I", "KD:KP", "KR", "Bod.")

_TEAM_LINK = re.compile(r"/tim/\?(?:lg=(\d+)&)?id=(\d+)")
_GAME_LINK = re.compile(r"/utakmica/\?(?:lg=(\d+)&)?id=(\d+)")
_PLAYER_LINK = re.compile(r"/igrac/\?(?:lg=(\d+)&)?igrac=(\d+)")
_PAIR = re.compile(r"(\d+)\s*:\s*(\d+)")
_PLAYER_CELL = re.compile(r"(\S+) (\*?)(\S.*)")
_OFFICIALS = re.compile(r"Sudije:(.*?)Delegat:(.*?),?\s*Gledalaca:\s*(\d*)")
_MINUTE = re.compile(r"(\d+)'")
#: The page of a game the season does not have: the site's own script stops there.
_NO_GAME = ("Undefined variable: liga", "sql exec failed. klubovi")
_UNREADABLE = (AttributeError, IndexError, KeyError, TypeError, ValueError, etree.ParserError)

#: The site's words for a play, after the player's shirt number and name -> event type.
_ACTIONS: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(pattern), event)
    for pattern, event in (
        (r"starter", "starter"),
        (r"ušao umesto (?P<teammate>.+)", "substitution"),
        (r"pogodio za (?P<value>[23]) poena(?: \(poz\. (?P<zone>\d+)\))?", "field_goal_made"),
        (r"promašio za (?P<value>[23]) poena(?: \(poz\. (?P<zone>\d+)\))?", "field_goal_missed"),
        (r"pogodio slobodno bacanje", "free_throw_made"),
        (r"promašio slobodno bacanje", "free_throw_missed"),
        (r"(?:timski )?skok u napadu", "offensive_rebound"),
        (r"(?:timski )?skok u odbrani", "defensive_rebound"),
        (r"asistencija", "assist"),
        (r"osvojena lopta", "steal"),
        (r"izgubljena lopta(?: \((?P<detail>.+)\))?", "turnover"),
        (r"blokada nad (?P<opponent>.+)", "block"),
        (r"faul nad (?P<opponent>.+)", "foul"),
        (r"tehnička greška", "technical_foul"),
        (r"tehnička greška treneru \(klupi\)", "bench_technical_foul"),
        (r"tajm aut", "timeout"),
    )
)
_START = "početak utakmice"
_END = "kraj utakmice"
_PERIOD_END = re.compile(r"kraj (\d+)\. (četvrtine|produžetka)")
#: What the calendar page shows for a postponed game in place of its date.
_POSTPONED = "odloženo"
_SEPARATOR = re.compile(r"minut: \d+")


def folder(season: Any) -> str:
    """The site's folder of a season's END year: 2026 is ``s2526``."""
    return f"s{(int(season) - 1) % 100:02d}{int(season) % 100:02d}"


def game_id(season: Any, phase: Any, number: Any) -> str:
    """The key of a game over all seasons: END year, phase and the site's number, e.g. ``"2026-2-10"``."""
    return f"{season}-{phase}-{number}"


def _text(node: Any) -> str:
    return " ".join(node.text_content().split())


def _cells(row: Any) -> list[str]:
    return [_text(cell) for cell in row.xpath("./td")]


def _by_id(doc: Any, name: str) -> str:
    found = doc.xpath(f"//*[@id='{name}']")
    return _text(found[0]) if found else ""


def _link(pattern: re.Pattern[str], node: Any, phase: Any) -> str | None:
    """The id in a node's link. A link without ``lg`` is the regular season's; one of another phase is an error."""
    for href in node.xpath(".//a/@href"):
        if m := pattern.search(href):
            if int(m[1] or REGULAR) != int(phase):
                raise ValueError("a link leads to another phase")
            return m[2]
    return None


def _lines(table: Any, head: tuple[str, ...]) -> list[tuple[Any, dict[str, str]]]:
    """The rows of a statistics table below its header, each as (row, ``{heading: cell}``)."""
    first, *rows = table.xpath(".//tr")
    heads = _cells(first)
    if heads[0] or tuple(heads[1:]) != head:
        raise ValueError("the table's columns are not the known ones")
    out = []
    for tr in rows:
        cells = _cells(tr)
        if len(cells) != len(heads):
            raise ValueError("a row is not as wide as its table")
        out.append((tr, dict(zip(heads[1:], cells[1:], strict=True))))
    return out


def _side(doc: Any, which: str, phase: str) -> dict[str, Any]:
    """One team's box score: ``{"players": [...], "totals": {...}}``."""
    *players, (last, totals) = _lines(doc.xpath(f"//*[@id='s{which}']//table")[0], (*LINE, "Min."))
    if _cells(last)[0] != "Total":
        raise ValueError("the box score has no total")
    rows = []
    for tr, line in players:
        name = _PLAYER_CELL.fullmatch(_cells(tr)[0])
        player = _link(_PLAYER_LINK, tr, phase)
        if name is None or player is None:
            raise ValueError("a box score row names no player")
        who = {"player_id": player, "jersey_number": name[1], "player_name": name[3], "is_starter": bool(name[2])}
        rows.append({**who, **line})
    return {"players": rows, "totals": totals}


def _periods(doc: Any) -> list[dict[str, Any]]:
    """The points by period; the site has one column for overtime."""
    rows = []
    for number in range(1, 6):
        home, away = _by_id(doc, f"q{number}h"), _by_id(doc, f"q{number}a")
        if home or away:
            rows.append({"period": number, "home_score": home, "away_score": away})
    return rows


def _header(doc: Any, asked: dict[str, Any], where: str) -> dict[str, Any]:
    """The head both pages of a game share.

    Raises:
        AssetFetchError: the page is another game's.
    """
    links = [_GAME_LINK.search(a) for a in doc.xpath("//nav//a/@href")]
    found = next(((m[1] or str(REGULAR), m[2]) for m in links if m), None)
    if found != (asked["phase"], asked["game_number"]):
        raise AssetFetchError(f"{where}: the page is not the game asked for")
    people = _OFFICIALS.search(_by_id(doc, "sgamedata"))
    if people is None:
        raise ValueError("the officials' line is missing")
    return {
        **asked,
        "home_team": _by_id(doc, "nhome"),
        "away_team": _by_id(doc, "naway"),
        "home_score": str(int(_by_id(doc, "rhome"))),
        "away_score": str(int(_by_id(doc, "raway"))),
        "officials": [name.strip() for name in people[1].split(",") if name.strip()],
        "delegate": people[2].strip(" ,"),
        "attendance": people[3],
    }


def _page(text: str, where: str) -> Any:
    """The page as a document.

    Raises:
        NoDataError: the season has no such game.
        AssetFetchError: the site's script failed in another way.
    """
    doc = lxml_html.fromstring(text)
    words = _text(doc)
    if all(mark in words for mark in _NO_GAME):
        raise NoDataError(f"{where}: the season has no such game")
    if "sql exec failed" in words:
        raise AssetFetchError(f"{where}: the site's database did not answer")
    return doc


def _unreadable(where: str, exc: Exception) -> AssetFetchError:
    return AssetFetchError(f"{where}: the page is not readable: {type(exc).__name__}: {exc}")


def box_page(text: str, asked: dict[str, Any], where: str = "box score page") -> dict[str, Any]:
    """The game, periods and box score a box score page holds, whether the game is played or not.

    Args:
        text: the page's HTML.
        asked: ``game_id``, ``season``, ``phase`` and ``game_number`` of the game asked for, as text.
        where: name of the page for error messages.

    Returns:
        ``{"game": {...}, "periods": [...], "box": [home, away], "plays": []}``. ``game["status"]`` is ``"final"``,
        ``"live"`` (the players' minutes are not a whole game's, or the score is level), ``"awarded"`` (a score without a box score) or
        ``"scheduled"``; ``periods`` and ``box`` are empty for the last two.

    Raises:
        NoDataError: the season has no such game.
        AssetFetchError: the page is another game's, or it is not readable.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls.kls_runtime import box_page

            asked = {"game_id": "2026-2-10", "season": "2026", "phase": "2", "game_number": "10"}
            box_page(open("box.html", encoding="utf-8").read(), asked)["game"]["home_team"]
    """
    try:
        doc = _page(text, where)
        game = _header(doc, asked, where)
        sides = ("home", "away")
        box, periods = [_side(doc, which, asked["phase"]) for which in sides], _periods(doc)
        for which in sides:
            game[f"{which}_team_id"] = _link(_TEAM_LINK, doc.xpath(f"//*[@id='nt{which}']")[0], asked["phase"])
            if not game[f"{which}_team_id"] or not game[f"{which}_team"]:
                raise ValueError("a team is missing")
        minutes = [int(side["totals"]["Min."]) for side in box]
        if any(side["players"] for side in box):
            # 200 minutes a team and 25 more an overtime: the page has no other sign that a game has ended
            whole = minutes[0] == minutes[1] >= 200 and minutes[0] % 25 == 0
            game["status"] = "final" if whole and game["home_score"] != game["away_score"] else "live"
        else:
            game["status"] = "scheduled" if game["home_score"] == game["away_score"] == "0" else "awarded"
            box, periods = [], []
    except _UNREADABLE as exc:
        raise _unreadable(where, exc) from None
    return {"game": game, "periods": periods, "box": box, "plays": []}


def _person(text: str, side: dict[str, Any], prefix: str) -> dict[str, Any]:
    """The player a play names as ``10 Mijailovic Uros``, found in a team's box score."""
    for p in side["players"]:
        if text == f"{p['jersey_number']} {p['player_name']}":
            return {f"{prefix}{key}": p[key] for key in ("player_id", "player_name", "jersey_number")}
    raise ValueError(f"a play names a player who is not in the box score: {text}")


def _play(text: str, sides: list[dict[str, Any]], is_home: bool) -> dict[str, Any]:
    """One play's event, players and value. A play in words the reader does not know is an error."""
    team, other = sides if is_home else sides[::-1]
    names = [f"{p['jersey_number']} {p['player_name']}" for p in team["players"]]
    who = max((n for n in names if text.startswith(f"{n} ")), key=len, default="")
    action = text[len(who) :].strip()
    event, found = next(((e, m.groupdict()) for rx, e in _ACTIONS if (m := rx.fullmatch(action))), ("", {}))
    if not event:
        raise ValueError(f"unknown play: {text}")
    row: dict[str, Any] = {"event_type": event, **(_person(who, team, "") if who else {})}
    if found.get("teammate"):
        row.update(_person(found["teammate"], team, "other_"))
    if found.get("opponent"):
        row.update(_person(found["opponent"], other, "other_"))
    row["turnover_type"], row["shot_zone"] = found.get("detail"), found.get("zone")
    if event.startswith(("field_goal", "free_throw")):
        value, made = int(found.get("value") or 1), event.endswith("_made")
        row.update(shot_value=value, shot_made=made, points=value if made else 0)
    return row


def _pbp_row(tr: Any, period: int, box: Any) -> dict[str, Any] | None:
    """One row of the play list in ``period``; None for a row that only counts the minutes."""
    minute, score, words = _cells(tr)
    side = tr.xpath("./td")[2].get("class")
    row: dict[str, Any] = {"period": period, "is_home": None, "description": words}
    if side is not None:
        at, points = _MINUTE.fullmatch(minute), _PAIR.fullmatch(score)
        if at is None or points is None:
            raise ValueError("a play has no minute or score")
        row.update(minute=at[1], home_score=points[1], away_score=points[2])
        row["is_home"] = {"t1": True, "t2": False}[side]
        row.update(_play(words, box, row["is_home"]))
    elif _SEPARATOR.fullmatch(words):
        return None
    elif words == _START:
        row["event_type"] = "game_start"
    elif words == _END:
        row.update(event_type="game_end", period=period - 1)
    elif ended := _PERIOD_END.fullmatch(words):
        if int(ended[1]) + (4 if ended[2] == "produžetka" else 0) != period:
            raise ValueError("the periods are out of order")
        row["event_type"] = "period_end"
    else:
        raise ValueError(f"unknown play: {words}")
    return row


def plays_page(text: str, game: dict[str, Any], where: str = "play-by-play page") -> list[dict[str, Any]]:
    """The plays of a finished game, oldest first.

    Args:
        text: the page's HTML.
        game: the same game's :func:`box_page`: the plays name players by shirt number and name only.
        where: name of the page for error messages.

    Returns:
        One dict per play. The rows that only count the minutes (``minut: 12``) are left out.

    Raises:
        NoDataError: the page lists no plays.
        AssetFetchError: the page is another game's, the game has not ended, a play is in unknown words or names a
            player outside the box score, or the page is not readable.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls.kls_runtime import box_page, plays_page

            asked = {"game_id": "2026-2-10", "season": "2026", "phase": "2", "game_number": "10"}
            game = box_page(open("box.html", encoding="utf-8").read(), asked)
            plays_page(open("plays.html", encoding="utf-8").read(), game)[0]
    """
    known = game["game"]
    try:
        doc = _page(text, where)
        head = _header(doc, {key: known[key] for key in ("game_id", "season", "phase", "game_number")}, where)
        if any(head[key] != known[key] for key in ("home_team", "away_team", "home_score", "away_score")):
            raise AssetFetchError(f"{where}: the plays and the box score are not the same game's")
        first, *found = doc.xpath("//*[@id='pbp_div']//tr")
        if _cells(first) != ["Minut", "Rezultat", "Akcija"]:
            raise ValueError("the table's columns are not the known ones")
        if not found:
            raise NoDataError(f"{where}: the site has no plays for the game")
        if _cells(found[0])[2] != _END:
            raise AssetFetchError(f"{where}: the game has not ended")
        rows: list[dict[str, Any]] = []
        period = 1
        for tr in reversed(found):
            row = _pbp_row(tr, period, game["box"])
            if row is None:
                continue
            if row.get("event_type") == "period_end":
                period += 1
            rows.append(row)
    except _UNREADABLE as exc:
        raise _unreadable(where, exc) from None
    return rows


def _rounds(text: str) -> list[tuple[Any, ...]]:
    """The games of a results or calendar page: ``(round, home id, home, away id, away, score or date, number)``."""
    rows: list[tuple[Any, ...]] = []
    current = None
    for tr in lxml_html.fromstring(text).xpath("//table//tr"):
        cells = tr.xpath("./td")
        teams = [(m[2], _text(a)) for a in cells[0].xpath("./a") if (m := _TEAM_LINK.search(a.get("href") or ""))]
        if teams:
            (home, home_name), (away, away_name) = teams
            rows.append((current, home, home_name, away, away_name, _text(cells[1]), _link(_GAME_LINK, tr, REGULAR)))
            continue
        title = re.fullmatch(r"(\d+)\. kolo", _text(cells[0]))
        if title is None:
            raise ValueError("a row is neither a round nor a game")
        current = title[1]
    if not rows:
        raise ValueError("the page lists no games")
    return rows


def regular_season(results: str, calendar: str, season: str, where: str = "results page") -> list[dict[str, Any]]:
    """The regular season's games, from the results page (scores, numbers) and the calendar page (dates).

    Args:
        results: the HTML of ``rezultati.php``.
        calendar: the HTML of ``kalendar.php``.
        season: the season's END year, as text.
        where: name of the page for error messages.

    Returns:
        One dict per game, in the site's order. The results page numbers a game only once it is played; every number
        is the game's place in the list, which is checked, so the other games are numbered by their place.

    Raises:
        AssetFetchError: the two pages do not list the same games, a date is of another season, or a page is not
            readable.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls.kls_runtime import regular_season

            pages = [open(f"{name}.html", encoding="utf-8").read() for name in ("rezultati", "kalendar")]
            len(regular_season(*pages, season="2026"))
    """
    try:
        played, dated = _rounds(results), _rounds(calendar)
        if [r[:5] for r in played] != [r[:5] for r in dated]:
            raise ValueError("the results and the calendar do not list the same games")
        rows = []
        for place, (game, when) in enumerate(zip(played, dated, strict=True), start=1):
            if game[6] is not None and int(game[6]) != place:
                raise ValueError("a game's number is not its place in the list")
            score = _PAIR.fullmatch(game[5])
            if game[5] and not score:
                raise ValueError("a score is not readable")
            postponed = when[5] == _POSTPONED
            day, _, clock = ("" if postponed else when[5]).partition(" ")
            date = datetime.strptime(f"{day} {clock or '00:00'}", "%d.%m.%Y. %H:%M") if day else None
            if date and date.year + (date.month >= 8) != int(season):
                raise ValueError("a date is of another season")
            rows.append(
                {
                    "game_id": game_id(season, REGULAR, place),
                    "season": season,
                    "phase": str(REGULAR),
                    "game_number": str(place),
                    "round": game[0],
                    "game_date": date.date().isoformat() if date else None,
                    "is_postponed": postponed,
                    "tipoff_local": date.isoformat() if date and clock else None,
                    "home_team_id": game[1],
                    "home_team": game[2],
                    "away_team_id": game[3],
                    "away_team": game[4],
                    "home_score": score[1] if score else None,
                    "away_score": score[2] if score else None,
                }
            )
    except _UNREADABLE as exc:
        raise _unreadable(where, exc) from None
    return rows


def standings_page(text: str, results: str, where: str = "standings page") -> list[dict[str, Any]]:
    """The rows of a season's table, checked against the teams of the same season's results.

    Args:
        text: the HTML of ``tabela.php``.
        results: the HTML of the same folder's ``rezultati.php``. A past season's folder can hold the next season's
            table (2025-26 does), and only the teams tell.
        where: name of the page for error messages.

    Returns:
        One dict per team, in table order, the figures keyed by the site's headings.

    Raises:
        NoDataError: no team has played.
        AssetFetchError: the table is another season's, or it is not readable.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls.kls_runtime import standings_page

            pages = [open(f"{name}.html", encoding="utf-8").read() for name in ("tabela", "rezultati")]
            standings_page(*pages)[0]["team"]
    """
    try:
        rows = []
        for tr, line in _lines(lxml_html.fromstring(text).xpath("//table")[0], _STANDINGS):
            place = re.fullmatch(r"(\d+)\. ?(\S.*)", _cells(tr)[0])
            if place is None:
                raise ValueError("a row has no place")
            rows.append({"position": place[1], "team_id": _link(_TEAM_LINK, tr, REGULAR), "team": place[2], **line})
        teams = {pair for r in _rounds(results) for pair in ((r[1], r[2]), (r[3], r[4]))}
    except _UNREADABLE as exc:
        raise _unreadable(where, exc) from None
    if {(r["team_id"], r["team"]) for r in rows} != teams:
        raise AssetFetchError(f"{where}: the site's table is of another season's teams")
    if all(r["Ut."] == "0" for r in rows):
        raise NoDataError(f"{where}: no game is in the table yet")
    return rows


def stat_page(text: str, asked: dict[str, Any], where: str = "statistics page") -> dict[str, Any]:
    """A team's or a player's page: its name, its games and, for a team, its players' totals.

    Args:
        text: the HTML of ``tim_podaci.php`` or ``igrac_stat.php``.
        asked: ``season``, ``phase`` and ``team_id`` or ``player_id``, as text. The page does not hold the team's or
            player's own id, so only the phase is checked.
        where: name of the page for error messages.

    Returns:
        ``{"name": ..., "games": [...], "players": [...]}``; the site's sum and average rows are left out.

    Raises:
        NoDataError: the page lists no games.
        AssetFetchError: a link leads to another phase, or the page is not readable.

    Example:
        Quick start::

            from sportsdataverse.basketball.kls.kls_runtime import stat_page

            asked = {"season": "2026", "phase": "2", "team_id": "5"}
            stat_page(open("tim.html", encoding="utf-8").read(), asked)["name"]
    """
    of_player = "player_id" in asked
    games, players = [], []
    try:
        doc = _page(text, where)
        tables = doc.xpath("//table")
        name = _text(doc.xpath("//h6")[0])
        for tr, line in _lines(tables[0], (*LINE, "Min.") if of_player else LINE):
            number = _link(_GAME_LINK, tr, asked["phase"])
            if number:
                key = game_id(asked["season"], asked["phase"], number)
                games.append({"game_id": key, "matchup": _cells(tr)[0], **line})
        for tr, line in [] if of_player else _lines(tables[1], ("Ut.", *LINE, "Min.")):
            player = _link(_PLAYER_LINK, tr, asked["phase"])
            if player:
                players.append({"player_id": player, "player_name": _cells(tr)[0], **line})
        if games and not players and not of_player:
            raise ValueError("no player has a link")
    except _UNREADABLE as exc:
        raise _unreadable(where, exc) from None
    if not games:
        raise NoDataError(f"{where}: the site lists no games")
    return {"name": name, "games": games, "players": players}


def _html(season: Any, page: str, params: dict[str, Any] | None = None, *, required: bool = False) -> str:
    """The text of a season's page. With ``required``, a page that is not there is a failed fetch, not "no data"."""
    url = f"{HOST}/{folder(season)}/ukkls/{page}"
    try:
        with _rt._transport_errors(url):
            resp = download(url, params, session=SESSION, retry_statuses=_bb.RETRY_STATUSES, cache_ttl=0)
        status = getattr(resp, "status_code", None)
        _rt._check_no_content(status)
        resp.encoding = "utf-8"
        text = _rt._text_body(resp, url)  # refuses a redirect too: it can lead to another season
    except NoDataError as exc:
        if required:
            raise AssetFetchError(f"the season's {page} is missing: {exc}") from None
        raise
    if status != 200:
        raise AssetFetchError(f"{_rt._where(url)} answered HTTP {status}, not 200")
    return text


def _box(asked: dict[str, Any], where: str, *, required: bool = False) -> dict[str, Any]:
    page = _html(asked["season"], "box.php", {"lg": asked["phase"], "id": asked["game_number"]}, required=required)
    return box_page(page, asked, where)


def _playoffs(season: str, where: str) -> list[dict[str, Any]]:
    """The playoff games. The site has no list of them, so their box score pages are opened from number 1 on.

    The numbers had no gap in any season so far; the walk still looks one number past the first missing game.
    Only the site's own page for a game it does not have counts as missing.
    """
    rows: list[dict[str, Any]] = []
    number = missing = 0
    while missing < 2:
        number += 1
        key = game_id(season, PLAYOFFS, number)
        asked = {"game_id": key, "season": season, "phase": str(PLAYOFFS), "game_number": str(number)}
        try:
            game = _box(asked, where, required=True)["game"]
        except NoDataError:
            missing += 1
            continue
        missing = 0
        if game["status"] == "live":
            warnings.warn(
                f"{where}: {key} has a score but not the minutes of a finished game, so it is listed without it",
                stacklevel=2,
            )
        if game["status"] in ("scheduled", "live"):
            game.update(home_score=None, away_score=None)
        rows.append(game)
    return rows


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET a kss-live.com route and return ``{"rows": ..., "_request": {...}}``.

    Args:
        url: the URL a generated wrapper built: the END year, ids and the site's own file name.
        params: accepted empty from the generated wrappers; no route takes any, so a value raises.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        ``rows`` is a list of rows; for a game the object of :func:`box_page`, with the plays when they were asked
        for; for a team or a player the object of :func:`stat_page`.

    Raises:
        NoDataError: HTTP 404, a game the season does not have or that has not been played, or a page with nothing in
            it.
        ValueError: a season, phase or id that is not one, or a request the site rejects (HTTP 400 or 422).
        AssetFetchError: any other failed or wrong answer, a redirect, or a game that is not finished.
        TypeError: a query, or an unsupported keyword argument.
    """
    if extra := sorted({*kwargs, *(params or {})}):
        raise TypeError(f"unsupported argument(s) for a kss-live request: {extra}")
    where, path = _rt._where(url), urlsplit(url).path
    kind, found = next(((k, m) for k, rx in _ROUTES.items() if (m := rx.match(path))), ("", None))
    if not url.startswith(HOST + "/") or found is None:
        raise ValueError(f"not a kss-live route (season is an END year, phase is 1 or 2, ids are integers): {where}")
    ids = found.groupdict()
    season = ids["season"]
    rows: Any
    if kind == "schedule":
        pages = _html(season, "rezultati.php"), _html(season, "kalendar.php", required=True)
        rows = regular_season(*pages, season, where)
        rows += _playoffs(season, where)
    elif kind == "standings":
        pages = _html(season, "tabela.php"), _html(season, "rezultati.php", required=True)
        rows = standings_page(*pages, where)
    elif kind == "team":
        rows = stat_page(_html(season, "tim_podaci.php", {"lg": ids["phase"], "id": ids["team_id"]}), ids, where)
    elif kind == "player":
        rows = stat_page(_html(season, "igrac_stat.php", {"lg": ids["phase"], "igrac": ids["player_id"]}), ids, where)
    else:
        rows = _box(ids, where)
        if rows["game"]["status"] == "scheduled":
            raise NoDataError(f"{where}: the game has not been played")
        if rows["game"]["status"] == "live":
            raise AssetFetchError(f"{where}: the game has not ended")
        if kind == "plays":
            page = _html(season, "play_by_play.php", {"lg": ids["phase"], "id": ids["game_number"]})
            rows["plays"] = plays_page(page, rows, where)
    return {"rows": rows, REQUEST_KEY: {"kind": kind, **ids}}
