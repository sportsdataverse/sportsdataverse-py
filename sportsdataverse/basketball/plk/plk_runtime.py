"""Runtime for the generated PLK wrappers (``plk.pl``, the Polish league's own site, keyless).

Every request goes through :data:`SESSION`, a shared polite session (at least one second between requests to the
host; a 403 is never retried). A 404 is ``NoDataError``; any other non-2xx, a dead connection, an empty or unreadable
200 is ``AssetFetchError``.

Measured against the live site (2026-12-26):

* **Season ids.** The site numbers its seasons 1 to 10 (2003-04 to 2012-13) and 16 on (2013-14 on; 11 to 15 do not
  exist). The public argument is the sdv END year; :func:`site_season` maps it.
* **Season pages** (``/archiwum/{id}/terminarz``, ``/tabele``, ``/zawodnicy``) are Next.js pages: the data sits in the
  ``self.__next_f.push`` scripts, which are joined and read as JSON. Every page also carries a strip of current-season
  games and the current table, so only the rows of the season asked for are kept, and the page must name that season in
  ``selectedSeason``. The 2003-04 standings page answers HTTP 500.
* **Games** (``/api/webpage/game/{id}``) are JSON. A body must be the game asked for, and finished: a partial box
  score is not a smaller box score.
* **Contact details** (club and arena phone, fax, e-mail, street address, the teams' hotel) are dropped before the
  body is returned.
"""

from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball import basketball_runtime as _bb
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://plk.pl"

#: Key the request is stamped under.
REQUEST_KEY = "_request"

#: First season the site lists (END year).
FIRST_SEASON = 2004

#: The pooled session every plk.pl request goes through.
SESSION = _bb.PoliteSession()

_PERSONAL = re.compile(r"(phone|mobile|^fax$|e_?mail|address|postalcode|googlemap|^hotel$)", re.IGNORECASE)
_PUSH = re.compile(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)</script>', re.DOTALL)
_SELECTED = re.compile(r'"selectedSeason":"?(\d+)')
_SEASON_PAGE = re.compile(r"^/archiwum/(?P<season>[^/]+)/(?P<kind>terminarz|tabele|zawodnicy)$")
_GAME = re.compile(r"^/api/webpage/game/(?P<game_id>[^/]+)$")
_DECODER = json.JSONDecoder()


def _int_arg(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)) or not re.fullmatch(r"[0-9]+", str(value)):
        raise ValueError(f"{what} must be an integer; got {value!r}")
    return int(value)


def site_season(season: Any) -> int:
    """The site's own season id for an END year.

    Args:
        season: the season END year (2026 = 2025-26).

    Returns:
        The id in the site's URLs: 1 for 2004, 10 for 2013, 16 for 2014, 28 for 2026.

    Raises:
        ValueError: not a 4-digit year.
        NoDataError: a season before 2004 (2003-04), the site's first.

    Example:
        Quick start::

            from sportsdataverse.basketball.plk.plk_runtime import site_season

            site_season(2026)  # 28
    """
    year = _int_arg(season, "season")
    if not 1000 <= year <= 9999:
        raise ValueError(f"season must be a 4-digit END year; got {season!r}")
    if year < FIRST_SEASON:
        raise NoDataError(f"plk.pl has no season before {FIRST_SEASON} (2003-04); got {year}")
    return year - 2003 if year <= 2013 else year - 1998


def _scrub(obj: Any) -> Any:
    """``obj`` without contact details."""
    if isinstance(obj, dict):
        return {k: _scrub(v) for k, v in obj.items() if not _PERSONAL.search(str(k))}
    if isinstance(obj, list):
        return [_scrub(v) for v in obj]
    return obj


def _html(url: str) -> str:
    """The text of a season page."""
    with _rt._transport_errors(url):
        resp = download(url, session=SESSION, retry_statuses=_bb.RETRY_STATUSES, cache_ttl=0)
    _rt._check_no_content(getattr(resp, "status_code", None))
    resp.encoding = "utf-8"
    return _rt._text_body(resp, url)


def _payload(html: str, where: str) -> str:
    """The page's joined Next.js data."""
    try:
        text = "".join(json.loads(f'"{part}"') for part in _PUSH.findall(html))
    except ValueError:
        raise AssetFetchError(f"{where}: the page data is not readable") from None
    if not text:
        raise AssetFetchError(f"{where}: the page carries no data")
    return text


def _values(text: str, key: str, where: str) -> List[Any]:
    """Every array or object stored under ``key`` in the page data, in page order."""
    out = []
    for m in re.finditer(rf'"{key}":(?=[\[{{])', text):
        try:
            out.append(_DECODER.raw_decode(text, m.end())[0])
        except ValueError:
            raise AssetFetchError(f"{where}: the page data under {key!r} is cut off") from None
    return out


def _season_rows(html: str, kind: str, wire: int, where: str) -> List[Dict[str, Any]]:
    """The rows a season page holds for its own season."""
    text = _payload(html, where)
    if set(_SELECTED.findall(text)) != {str(wire)}:
        raise AssetFetchError(f"{where}: the page is for another season than the one asked for")
    rows: List[Dict[str, Any]] = []
    if kind == "terminarz":
        games = [
            game
            for rounds in _values(text, "rounds", where)
            for stage in rounds
            for queue in stage.get("queues") or []
            for game in queue.get("games") or []
            if str(game.get("seasonId")) == str(wire)
        ]
        rows = list({str(game["id"]): game for game in games}.values())
    elif kind == "tabele":  # the sidebar's table (the current season's) sits under another key
        tables = [t["entries"] for t in _values(text, "table", where) if isinstance(t, dict) and t.get("entries")]
        rows = tables[0] if tables else []
    else:
        groups = _values(text, "playerAcronyms", where)
        rows = [player for group in (groups[0] if groups else []) for player in group.get("players") or []]
    if not rows:
        raise NoDataError(f"{where}: the page lists nothing for that season")
    return rows


@_rt._no_content_is_empty
def _get(url: str, params: Optional[dict] = None, **kwargs: Any) -> Dict[str, Any]:
    """GET a plk.pl route and return ``{"rows": ..., "_request": {...}}`` without contact details.

    Args:
        url: the URL a generated wrapper built; the season in it is the END year.
        params: accepted from the generated wrappers; no route takes any.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        ``rows`` is the list of games, table rows or players of a season page, or the ``game`` object of a game.

    Raises:
        NoDataError: HTTP 404, a season before 2003-04, or a page that lists nothing for the season.
        ValueError: a season or game id that is not an integer.
        AssetFetchError: any other failed or wrong answer, a game that is not finished included.
        TypeError: an unsupported keyword argument.
    """
    if kwargs:
        raise TypeError(f"unsupported argument(s) for a PLK request: {sorted(kwargs)}")
    path = urlsplit(url).path
    page, game = _SEASON_PAGE.match(path), _GAME.match(path)
    if not url.startswith(HOST + "/") or not (page or game):
        raise ValueError(f"not a PLK route: {_rt._where(url)}")
    if page:
        season, kind = _int_arg(page["season"], "season"), page["kind"]
        wire = site_season(season)
        send = f"{HOST}/archiwum/{wire}/{kind}"
        rows = _season_rows(_html(send), kind, wire, _rt._where(send))
        return {"rows": _scrub(rows), REQUEST_KEY: {"kind": kind, "season": season}}
    assert game is not None
    game_id = _int_arg(game["game_id"], "game_id")
    where = _rt._where(url)
    body = _bb._fetch_json(url, None, session=SESSION)
    row = body.get("game") if isinstance(body, dict) else None
    if not isinstance(row, dict) or str(row.get("id")) != str(game_id):
        raise AssetFetchError(f"{where}: the body is not the game asked for")
    if row.get("isFinished") is not True:
        raise AssetFetchError(f"{where}: the game is not finished")
    return {"rows": _scrub(row), REQUEST_KEY: {"kind": "game", "game_id": game_id}}
