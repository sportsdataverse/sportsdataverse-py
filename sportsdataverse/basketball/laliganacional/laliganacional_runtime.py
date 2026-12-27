"""Runtime for the generated ``laliganacional`` wrappers (``laliganacional.com.ar``, Argentina's two national leagues).

Every request goes through :data:`SESSION`, a shared polite session (at least one second between requests to the
host; a 403 is never retried) that names itself ``sportsdataverse-py``. A 404 is ``NoDataError``; any other non-2xx, a
dead connection or an unreadable 200 is ``AssetFetchError``, a 400 ``ValueError``.

The game list and the table groups are JSON; everything else is read out of the site's pages here, so a wrapper's raw
record holds plain rows and no HTML. The two leagues share every page: ``laliga`` (men, Liga Nacional) and ``lfb``
(women, Liga Femenina).

Measured against the live site (2026-12-26): the game list answers for the current season only, and it encrypts each
game's token anew on every request. An earlier token keeps working, so a token opens a page but is no key;
:func:`game_id` is one.
"""

from __future__ import annotations

import json
import re
import warnings
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit

from lxml import html as lxml_html

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball import basketball_runtime as _bb
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://www.laliganacional.com.ar"

#: Key the request is stamped under.
REQUEST_KEY = "_request"

#: The leagues the site serves: men and women.
LEAGUES = ("laliga", "lfb")

#: The pooled session every laliganacional.com.ar request goes through.
SESSION = _bb.PoliteSession()
SESSION.headers["User-Agent"] = "sportsdataverse-py"

_LEAGUE = "(?P<league>laliga|lfb)"
_ROUTES = {
    "schedule": re.compile(rf"^/api/fixture/{_LEAGUE}$"),
    "phases": re.compile(rf"^/{_LEAGUE}$"),
    "groups": re.compile(r"^/api/clasificacion/(?P<phase_id>\d+)/grupos$"),
    "standings": re.compile(rf"^/{_LEAGUE}/clasificacion/(?P<phase_id>\d+)/(?P<group_id>\d+)$"),
    "roster": re.compile(rf"^/{_LEAGUE}/equipo/(?P<club_id>\d+)/(?P<team_id>\d+)/roster$"),
    "game": re.compile(rf"^/{_LEAGUE}/partido/(?P<game_token>[\w=%-]+)$"),
}
_MONTHS = [
    "enero",
    "febrero",
    "marzo",
    "abril",
    "mayo",
    "junio",
    "julio",
    "agosto",
    "septiembre",
    "octubre",
    "noviembre",
    "diciembre",
]
_TEAM_LINK = re.compile(r"/(laliga|lfb)/equipo/(\d+)/(\d+)/")
_PLAYER_LINK = re.compile(r"/(laliga|lfb)/jugador/(\d+)/(\d+)/(\d+)/")
_PHOTO = re.compile(r"/fotos/(\d+)")
_PERIOD_CLOCK = re.compile(r"Cuarto (\d+) - \d\d:(\d\d):(\d\d)")
_WALL_CLOCK = re.compile(r"(\d\d:\d\d:\d\d) h\.")
_SCORE = re.compile(r"(\d+)\s*-\s*(\d+)")
_EVENT = re.compile(r"[A-Z0-9]+(?:-[A-Z0-9]+)*")
_BASKET = re.compile(r"CANASTA-(\d)P")
_SHOTS = re.compile(r"\btiros = (\[\{.*?\}\]);", re.DOTALL)
_PERIODS = re.compile(r"\bperiodos = (\[\{.*?\}\]);", re.DOTALL)
_DECODER = json.JSONDecoder()
_TABLE = {"Posicion", "Equipo", "PJ", "PG", "PP", "PF", "PC", "PTOS", "%VICT"}


def season_of(day: datetime) -> int:
    """The END year of the season a date falls in: both leagues start in September or October (2027 = 2026-27)."""
    return day.year + (day.month >= 8)


def game_id(day: datetime, home_team_id: Any, away_team_id: Any) -> str:
    """The key of a game: its date and both team ids, e.g. ``"20261203-112566-114607"``.

    The site shows no lasting id of its own: its token for a game is another one on every request.
    """
    return f"{day:%Y%m%d}-{home_team_id}-{away_team_id}"


def _text(node: Any) -> str:
    return " ".join(node.text_content().split())


def _has(name: str) -> str:
    """XPath test for one class among several."""
    return f"contains(concat(' ', normalize-space(@class), ' '), ' {name} ')"


def _page_date(day: str, clock: str) -> datetime:
    """``3 diciembre 2026`` and ``22:05`` as a local date and time."""
    number, month, year = day.lower().split()
    hour, minute = clock.split(":")
    return datetime(int(year), _MONTHS.index(month) + 1, int(number), int(hour), int(minute))


def _first(pattern: re.Pattern[str], text: str) -> str | None:
    m = pattern.search(text)
    return m[1] if m else None


def _plays(doc: Any) -> list[dict[str, Any]]:
    """The play list, oldest first."""
    rows = []
    for node in reversed(doc.xpath(f"//li[{_has('accion')}]")):
        classes = node.get("class").split()
        kind = next(c for c in classes if _EVENT.fullmatch(c))
        text = _text(node)
        at = _PERIOD_CLOCK.search(text)
        score = _SCORE.search(text[at.end() :]) if at else None
        person = _first(_PHOTO, " ".join(node.xpath(".//img/@src")))
        names = [_text(n) for n in node.xpath(f".//span[{_has('informacion')}]")]
        shirt = _first(re.compile(r"#(\d+)"), text)
        if (person or shirt) and not at:
            raise ValueError("a player's play has no clock")
        rows.append(
            {
                "action_number": next(c[7:] for c in classes if re.fullmatch(r"accion-\d+", c)),
                "event_type": kind,
                "is_home": True if "local" in classes else False if "visitante" in classes else None,
                "period": at[1] if at else _first(re.compile(rf"^{kind} (\d+) "), text),
                "clock": f"{at[2]}:{at[3]}" if at else None,
                "wall_clock": _first(_WALL_CLOCK, text),
                "person_id": person,
                "person_name": names[0] if (person or shirt) and names else None,
                "jersey_number": shirt,
                "is_coach": "#ENTRENADOR/A" in text,
                "home_score": score[1] if score else None,
                "away_score": score[2] if score else None,
            }
        )
    # the id is in the photo's address: one play can lack a photo, but not all of them
    if any(r["jersey_number"] for r in rows) and not any(r["person_id"] for r in rows):
        raise ValueError("no play has a player id")
    return rows


def _check_scores(game: dict[str, Any], where: str) -> None:
    """Refuse a page whose box score is not the final score's; warn when its plays do not add up to it."""
    final = [game["game"][f"{side}_score"] for side in ("home", "away")]
    box = [str((side["totals"] or {}).get("Puntos")) for side in game["box"]]
    if not all(score.isdigit() for score in final) or final != box:
        raise AssetFetchError(f"{where}: the final score is {final}, the box score has {box}")
    if not game["periods"]:
        raise AssetFetchError(f"{where}: the page has no periods")
    if not game["plays"]:
        warnings.warn(f"{where}: the page has no plays and no shots", stacklevel=2)
        return
    made = [(p["is_home"], _BASKET.fullmatch(p["event_type"])) for p in game["plays"]]
    plays = [str(sum(int(m[1]) for home, m in made if m and home is side)) for side in (True, False)]
    if plays != final:
        warnings.warn(f"{where}: the plays add up to {plays}, the final score is {final}", stacklevel=2)


def _box(doc: Any) -> list[dict[str, Any]]:
    """The two teams' box scores, home first: ``{"coach": ..., "players": [...], "totals": {...}}``."""
    tables = []
    for table in doc.xpath(f"//table[{_has('tabla-estadisticas')}]"):
        lines = [t for t in table.xpath(".//tr/@onclick") if "{" in t]
        rows = [_DECODER.raw_decode(t[t.index("{") :])[0] for t in lines]
        coach = table.xpath(f"preceding::div[{_has('entrenador')}][1]/span")
        tables.append(
            {
                "coach": _text(coach[0]) if coach else None,
                "players": [r for r in rows if r.get("IdJugador")],
                "totals": next((r for r in rows if not r.get("IdJugador")), None),
            }
        )
    return tables


def game_page(text: str, where: str = "game page") -> dict[str, Any]:
    """The game, periods, box score, plays and shots a game page holds.

    Args:
        text: the page's HTML.
        where: name of the page for error messages.

    Returns:
        ``{"game": {...}, "periods": [...], "box": [home, away], "plays": [...], "shots": [...]}``, plays oldest first
        and shots newest first, as the site has them.

    Raises:
        NoDataError: the game is not finished.
        AssetFetchError: the page is not a game's, the box score is not the two teams' or not the final score's, or
            a part of the page is missing or not readable.

    Warns:
        UserWarning: the page has no plays, or they do not add up to the final score.

    Example:
        Quick start::

            from sportsdataverse.basketball.laliganacional.laliganacional_runtime import game_page

            game_page(open("game.html", encoding="utf-8").read())["game"]["game_id"]
    """
    try:
        doc = lxml_html.fromstring(text)
        status = doc.xpath("//*[@id='status-partido']")
        if not status:
            raise AssetFetchError(f"{where}: the page is not a game's")
        if _text(status[0]) != "Finalizado":
            raise NoDataError(f"{where}: the game is not finished")
        links = [_TEAM_LINK.search(a) for a in doc.xpath(f"//*[{_has('contenedor-equipo-no-comenzado')}]/a/@href")]
        (league, home_club, home), (away_league, away_club, away) = [m.groups() for m in links if m]
        if away_league != league:
            raise ValueError("the teams are of two leagues")
        spans = [_text(s) for s in doc.xpath(f"//*[{_has('info-fecha-campo')}]/span")]
        day = _page_date(spans[0], spans[1])
        home_name, away_name = _text(doc.xpath("//title")[0]).split(" | ")[0].split(" vs ")
        if "tiros = [" not in text or "periodos = [" not in text:
            raise ValueError("the shots or the periods are missing")
        shots, periods = _first(_SHOTS, text), _first(_PERIODS, text)
        out: dict[str, Any] = {
            "game": {
                "league": league,
                "game_id": game_id(day, home, away),
                "season": season_of(day),
                "tipoff_local": day.isoformat(),
                "venue": spans[2] if len(spans) > 2 else None,
                "home_club_id": home_club,
                "home_team_id": home,
                "home_team": home_name,
                "away_club_id": away_club,
                "away_team_id": away,
                "away_team": away_name,
                "home_score": _text(doc.get_element_by_id("score-local")),
                "away_score": _text(doc.get_element_by_id("score-visitante")),
            },
            "periods": json.loads(periods) if periods else [],
            "box": _box(doc),
            "plays": _plays(doc),
            "shots": json.loads(shots) if shots else [],
        }
    except (KeyError, IndexError, StopIteration, ValueError) as exc:
        raise AssetFetchError(f"{where}: the game page is not readable: {type(exc).__name__}") from None
    teams = [{str(p.get("IdEquipo")) for p in side["players"]} for side in out["box"]]
    if teams != [{home}, {away}]:
        raise AssetFetchError(f"{where}: the box score is not the two teams'")
    if bool(out["plays"]) != bool(out["shots"]):
        raise AssetFetchError(f"{where}: the page has plays or shots, not both")
    _check_scores(out, where)
    return out


def _standings(text: str, league: str, where: str) -> list[dict[str, Any]]:
    """The rows of a league's table, keyed by the header's text. The page does not name the phase or the group."""
    doc = lxml_html.fromstring(text)
    heads = [_text(th) for th in doc.xpath("//table//th")]
    if not set(heads) >= _TABLE:
        raise AssetFetchError(f"{where}: the table's columns are not the known ones")
    rows = []
    for tr in doc.xpath("//table/tbody/tr"):
        link = _TEAM_LINK.search("".join(tr.xpath(".//a/@href")[:1]))
        if not link or link[1] != league:
            raise AssetFetchError(f"{where}: the table is not of the league asked for")
        cells = [_text(td) for td in tr.xpath("./td")]
        if len(cells) != len(heads):
            raise AssetFetchError(f"{where}: a row has {len(cells)} cells, the header {len(heads)}")
        row: dict[str, Any] = dict(zip(heads, cells, strict=True))
        rows.append({**row, "club_id": link[2], "team_id": link[3]})
    return rows


def _roster(text: str, team: tuple[str, ...], where: str) -> list[dict[str, Any]]:
    """The player cards of a team page. ``team`` is the league, club and team asked for."""
    cards = lxml_html.fromstring(text).xpath(f"//a[{_has('tarjeta-jugador')}]")
    links = [_PLAYER_LINK.search(a.get("href") or "") for a in cards]
    if any(m is None or m.groups()[:3] != team for m in links) or (not cards and "/jugador/" in text):
        raise AssetFetchError(f"{where}: the players are not those of the team asked for")
    return [{"player_id": m[4], "player_name": a.get("title")} for m, a in zip(links, cards, strict=True) if m]


def _phases(text: str) -> list[dict[str, Any]]:
    """The phases the league's front page offers for its table."""
    options = lxml_html.fromstring(text).xpath("//select[@id='select-fase']/option")
    return [{"phase_id": o.get("value"), "phase": _text(o)} for o in options if o.get("value")]


def _html(url: str, params: dict | None, where: str, marker: str) -> str:
    """The text of a page; one without ``marker`` is not the page asked for (a check or an error page)."""
    with _rt._transport_errors(url):
        resp = download(url, params, session=SESSION, retry_statuses=_bb.RETRY_STATUSES, cache_ttl=0)
    _rt._check_no_content(getattr(resp, "status_code", None))
    resp.encoding = "utf-8"
    text = _rt._text_body(resp, url)
    if marker not in text:
        raise AssetFetchError(f"{where}: the answer is not the page asked for")
    return text


def _schedule(url: str, league: str, where: str) -> list[dict[str, Any]]:
    """The season's games, without the broadcasters' logos. The site answers for the current season on any dates."""
    body = _bb._fetch_json(url, {"fechaInicio": "2000-01-01", "fechaFin": "2100-01-01"}, session=SESSION)
    games = body.get("partidos") if isinstance(body, dict) else None
    if not isinstance(games, list) or str(body.get("total")) != str(len(games)):
        raise AssetFetchError(f"{where}: the body is not the whole game list")
    return [
        {**g, "televisiones": [t.get("nombre") for t in g.get("televisiones") or []], "league": league} for g in games
    ]


def _game(url: str, league: str, where: str) -> dict[str, Any]:
    """:func:`game_page` of a game of ``league``. The site's links end in the two teams' names; any text will do."""
    game = game_page(_html(f"{url}/x", None, where, "status-partido"), where)
    if game["game"]["league"] != league:
        raise AssetFetchError(f"{where}: the game is of the other league, {game['game']['league']}")
    return game


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """GET a laliganacional.com.ar route and return ``{"rows": ..., "_request": {...}}``.

    Args:
        url: the URL a generated wrapper built.
        params: accepted empty from the generated wrappers; no route takes any, so a value raises.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        ``rows`` is a list of rows, or for a game the object of :func:`game_page`.

    Raises:
        NoDataError: HTTP 404, a page or list with nothing in it, a phase that is a bracket, or a game that
            is not finished.
        ValueError: a league other than ``laliga`` and ``lfb``, an id that is not an integer, or a malformed token.
        AssetFetchError: any other failed or wrong answer.
        TypeError: a query, or an unsupported keyword argument.
    """
    if extra := sorted({*kwargs, *(params or {})}):
        raise TypeError(f"unsupported argument(s) for a laliganacional request: {extra}")
    where, path = _rt._where(url), urlsplit(url).path
    kind, found = next(((k, m) for k, rx in _ROUTES.items() if (m := rx.match(path))), ("", None))
    if not url.startswith(HOST + "/") or found is None:
        raise ValueError(f"not a laliganacional route (league is one of {', '.join(LEAGUES)}): {where}")
    ids = found.groupdict()
    rows: Any
    if kind == "schedule":
        rows = _schedule(url, ids["league"], where)
    elif kind == "groups":
        rows = _bb._fetch_json(url, None, session=SESSION)
        if not isinstance(rows, list):
            raise AssetFetchError(f"{where}: the body is not a list of groups")
    elif kind == "phases":
        rows = _phases(_html(url, None, where, "select-fase"))
    elif kind == "standings":
        send = {"handler": "Clasificacion", "faseId": ids["phase_id"], "grupoId": ids["group_id"]}
        page = _html(f"{HOST}/{ids['league']}", send, where, "")
        if "<table" not in page:
            if 'class="enfrentamiento ' in page:
                raise NoDataError(f"{where}: the phase is a bracket, without a table")
            raise AssetFetchError(f"{where}: the answer is not the page asked for")
        rows = _standings(page, ids["league"], where)
    elif kind == "roster":  # the site's links name the club before the last part; any text opens the page
        page = _html(f"{url.removesuffix('/roster')}/x/roster", None, where, "Roster")
        rows = _roster(page, (ids["league"], ids["club_id"], ids["team_id"]), where)
    else:
        rows = _game(url, ids["league"], where)
    if not rows:
        raise NoDataError(f"{where}: the site lists nothing")
    return {"rows": rows, REQUEST_KEY: {"kind": kind, **ids}}
