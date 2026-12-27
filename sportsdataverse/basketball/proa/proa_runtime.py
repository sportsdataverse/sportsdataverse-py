"""Runtime for the generated ProA wrappers (``2basketballbundesliga.de``, Germany's second division).

Three hosts, all keyless, all asked by the public pages for every visitor (measured 2026-12-26):

* ``www``: server-rendered pages. The season is a form field (``season=2025/2026``) on ``/spielplan/`` (schedule),
  ``/tabelle-proa/`` (standings), ``/teams/kader/{team_id}/`` and ``/teams/kader/spieler/{player_id}/``. A page answers
  with some season whatever was asked, so the selected option must be the request.
* ``live``: ``/init/{game_id}`` (teams, players, venue, officials as JSON) and the game's history. The live page gets the
  history over socket.io; this runtime speaks its plain HTTP long polling (Engine.IO 4): open, connect, ask for
  ``history``, read. No websocket. The two messages must be two POSTs (sent as one, the server ignores the second).
* ``api``: ``/lt/info/{game_id}`` (season, league, round, date, time).

One game is six requests, more while another game is played: ``init``, ``info`` and four of the socket. The raw game is
``{"game_id": ..., "init": ..., "info": ..., "history": [[kind, ...], ...]}``, the arrays exactly as sent; plays that the
site sends a second time after the final whistle (2015-16) are left out, and the period marks have the last score sent.

**Refused** (``AssetFetchError``): a page for another season, team or player; a history of another game; an answer cut
short; an unfinished game; one with many plays sent twice; a kind or code of play the site's own script does not have; a last score that differs from
the team box score; layout drift; HTTP 403 / 429 / 5xx. **Nothing there** (``NoDataError``): HTTP 404 (an unknown game), a
season the site does not offer, a game without live data, a team page without a roster.

Every request waits its turn on :data:`SESSION`: :data:`INTERVAL` seconds per host. The robots.txt of ``www`` blocks only
the WordPress admin; the other two hosts have none (read 2026-12-26).
"""

from __future__ import annotations

import json
import re
from typing import Any
from collections.abc import Mapping
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball.basketball_runtime import SpacedSession
from sportsdataverse.basketball.proa import proa_parsers as P
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = ["API", "FIRST_SEASON", "LIVE", "SITE"]

SITE = "https://www.2basketballbundesliga.de"
LIVE = "https://live.2basketballbundesliga.de"
API = "https://api.2basketballbundesliga.de"
#: The oldest season (END year) the site's season selectors offer.
FIRST_SEASON = 2015
ATTEMPTS = 3
TIMEOUT = 60
#: Seconds between two requests to one host.
INTERVAL = 2.0
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
#: Reads of the history before one without its end marks is refused (one read held it all in every game checked).
POLLS = 3
#: The same with the reads that held only what every visitor gets, such as the updates of a game that is being played.
MAX_POLLS = 10
_ROUTES = (
    ("game", re.compile(r"^/init/(?P<game_id>[^/]+)$")),
    ("schedule", re.compile(r"^/spielplan/$")),
    ("standings", re.compile(r"^/tabelle-proa/$")),
    ("player", re.compile(r"^/teams/kader/spieler/(?P<player_id>[^/]+)/$")),
    ("team", re.compile(r"^/teams/kader/(?P<team_id>[^/]+)/$")),
)

#: The pooled session every ProA request goes through.
SESSION = SpacedSession(INTERVAL)
SESSION.headers["User-Agent"] = "sportsdataverse-py"


def _fetch(
    url: str, params: Mapping[str, Any] | None = None, data: Any = None, headers: Mapping[str, str] | None = None
) -> str:
    """The body of one spaced request (a POST when ``data`` is given), read as UTF-8."""
    where = _rt._where(url)
    with _rt._transport_errors(url):
        resp = download(
            url,
            params=params,
            data=data,
            headers=headers,
            session=SESSION,
            timeout=TIMEOUT,
            num_retries=ATTEMPTS - 1,
            retry_statuses=RETRY_STATUSES,
            cache_ttl=0,
        )
    status = resp.status_code
    _rt._check_no_content(status)
    if status == 404:
        raise NoDataError(f"{where} answered HTTP 404")
    if status in (400, 422):
        raise ValueError(f"{where} rejected the request: HTTP {status}")
    if status != 200:
        raise AssetFetchError(f"{where} answered HTTP {status}, not 200")
    if urlsplit(str(getattr(resp, "url", "") or url)).netloc != urlsplit(url).netloc:
        raise AssetFetchError(f"{where}: redirected to another host")
    return resp.content.decode("utf-8", "replace")


def _json(url: str) -> dict[str, Any]:
    text = _fetch(url)
    try:
        body = json.loads(text)
    except ValueError:
        raise AssetFetchError(f"{_rt._where(url)} answered a body that is not JSON") from None
    if not isinstance(body, dict):
        raise AssetFetchError(f"{_rt._where(url)} answered JSON that is not an object")
    return body


def _history(game_id: int) -> list[list[Any]]:
    """Every array the live page gets for one game, in the order sent."""
    url = f"{LIVE}/socket.io/"
    where = f"{_rt._where(url)} (game {game_id})"
    query = {"game": str(game_id), "EIO": "4", "transport": "polling"}
    rows: list[list[Any]] = []
    try:
        opened = _fetch(url, query)
        if not opened.startswith("0{"):
            raise AssetFetchError(f"{where}: no socket.io handshake")
        query["sid"] = json.loads(opened[1:].split("\x1e")[0])["sid"]
        for message in ("40", f'42["history","{game_id}"]'):
            if _fetch(url, query, message.encode(), {"Content-Type": "text/plain;charset=UTF-8"}) != "ok":
                raise AssetFetchError(f"{where}: the server did not take message {message[:2]}")
        own = 0
        for reads in range(1, MAX_POLLS + 1):
            body = _fetch(url, query)
            got = P.packets(body, game_id)
            rows += got
            if P.is_complete(rows):
                return rows
            own += bool(got) or "42[" not in body
            if own == POLLS:
                break
    # a 400 / 404 here is a broken socket session, not a bad argument or an unknown game
    except (NoDataError, P._NotParsed, ValueError, KeyError, TypeError) as exc:
        raise AssetFetchError(f"{where}: not the history asked for: {exc}") from None
    raise AssetFetchError(f"{where}: no end marks after {reads} reads")


def _int_arg(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)) or not re.fullmatch(r"[0-9]+", str(value).strip()):
        raise ValueError(f"{what} must be an integer; got {value!r}")
    return int(value)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, data: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """Fetch one ProA route, refuse every wrong answer, return the record.

    Args:
        url: the URL a generated wrapper built: ``/init/{game_id}`` on ``live``, or ``/spielplan/``, ``/tabelle-proa/``,
            ``/teams/kader/{team_id}/`` or ``/teams/kader/spieler/{player_id}/`` on ``www``.
        params: query parameters; none is supported.
        data: the form: ``season``, the END year (sent as ``2025/2026``).
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        The raw game (see the module docstring) or the page's record. Contact details on a team page are never read.

    Raises:
        NoDataError: HTTP 404, a season the site does not have, a game without live data, a team without a roster.
        ValueError: an id or season that is not an integer, or HTTP 400 / 422.
        AssetFetchError: any other failed or wrong answer (see the module docstring).
        TypeError: an unsupported argument.
    """
    query = {k: v for k, v in (params or {}).items() if v is not None}
    form = {k: v for k, v in (data or {}).items() if v is not None}
    extra = sorted({*kwargs, *query, *form} - {"season"})
    if extra:
        raise TypeError(f"unsupported argument(s) for a ProA request: {extra}")
    path, where = urlsplit(url).path, _rt._where(url)
    for kind, pattern in _ROUTES:
        found = pattern.match(path)
        if found:
            break
    else:
        raise ValueError(f"not a ProA route: {where}")
    want = {k: _int_arg(v, k) for k, v in found.groupdict().items()}
    try:
        if kind == "game":
            game_id = want["game_id"]
            raw: dict[str, Any] = {
                "game_id": game_id,
                "init": _json(f"{LIVE}/init/{game_id}"),
                "info": _json(f"{API}/lt/info/{game_id}"),
                "history": _history(game_id),
            }
            try:
                raw["history"] = P.first_copy(raw["history"])
                P.check_game(raw)
            except (AttributeError, TypeError, ValueError, KeyError, IndexError) as exc:
                raise AssetFetchError(f"{where}: a value of an unknown form: {exc!r}") from None
            return raw
        season = _int_arg(form.get("season", query.get("season")), "season")
        if season < FIRST_SEASON:
            raise NoDataError(f"the site's first season is 2014-15 (season={FIRST_SEASON}); got season={season}")
        return P.record_for(kind, _fetch(url, data={"season": P.season_label(season)}), season=season, **want)
    except P._NotParsed as exc:
        raise (NoDataError if exc.empty else AssetFetchError)(f"{where}: {exc}") from None
