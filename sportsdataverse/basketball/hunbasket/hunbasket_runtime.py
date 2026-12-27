"""Runtime (``_get``) for the generated ``hunbasket`` wrappers: Hungary's NB I/A on ``hunbasket.hu``.

The generated wrappers build plain routes with the END-year season (``/merkozes/2026/hun_123069``); :func:`_get` turns
them into the site's own pages (``/merkozes/x2526/hun/hun_123069``), checks that the answer is the one asked for and
returns the page record of ``hunbasket_parsers`` with ``_request`` stamped on it.

**Wrong answers the site gives with HTTP 200**, each refused here or in the parsers:

* an unknown season is answered with the current season (the page title and menus name the season served);
* an unknown game is an empty page dated 1970-01-01, an unknown club an empty roster;
* a stage without a table is answered with another stage's menu;
* the shot chart names no game, so the game's plays are fetched first (one more request) and the chart must match them
  shot by shot;
* a plays page can lack its end mark or name a player by a stand-in id; the match page then settles it (one request).

**Error vocabulary.** ``NoDataError``: HTTP 404 and each "nothing there" above, a game without plays or shots, a season
before 2008-09. ``ValueError``: a bad argument, HTTP 400 / 422. ``AssetFetchError``: every other status, a dead
connection, a page of another game, season or stage, an unfinished game and layout drift.

Every request goes through :data:`SESSION` and waits its turn: :data:`INTERVAL` seconds between two requests. The site
has no robots.txt (HTTP 404, read 2026-12-26).
"""

from __future__ import annotations

import json
import re
import warnings
from typing import Any
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball.basketball_runtime import SpacedSession
from sportsdataverse.basketball.hunbasket import hunbasket_parsers as P
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__ = ["FIRST_SEASON", "HOST", "LEAGUES", "REQUEST_KEY", "season_key"]

HOST = "https://hunbasket.hu"
#: Key the request is stamped under.
REQUEST_KEY = "_request"
#: ``league`` argument -> the site's path word: the men's (férfi) and women's (női) NB I/A.
LEAGUES = {"hun": "ferfi", "whun": "noi"}
#: The first season the site lists (END year).
FIRST_SEASON = 2009
#: The last END year the site's two-digit season keys are read for.
LAST_SEASON = 2099
ATTEMPTS = 3
TIMEOUT = 60
#: Seconds between two requests.
INTERVAL = 2.0
#: No 500: the site answers a malformed club or player address with one every time.
RETRY_STATUSES = frozenset({429, 502, 503, 504})

#: The pooled session every request goes through.
SESSION = SpacedSession(INTERVAL)
SESSION.headers["User-Agent"] = "sportsdataverse-py"

_SEASON_ROUTE = re.compile(r"^/(menetrend|menetrend-teljes|tabella)/(\d+)$")
_GAME_ROUTE = re.compile(r"^/(merkozes|merkozes-esemenylista|dobasterkep)/(\d+)/([^/]+)$")
_ID_ROUTE = re.compile(r"^/(csapat|jatekos)/(\d+)/([^/]+)$")


#: What a route asked for: the page kind, the request and the page record.
_Answer = tuple[str, dict[str, Any], dict[str, Any]]


def season_key(season: int) -> str:
    """The site's key of a season END year (2026 -> ``x2526``).

    Args:
        season: the season END year (2026 = 2025-26).

    Returns:
        ``x`` and the two-digit start and end years.

    Raises:
        NoDataError: ``season`` is before 2009 (the site's first season is 2008-09).
        ValueError: ``season`` is not a four-digit END year.

    Example:
        Quick start::

            from sportsdataverse.basketball.hunbasket.hunbasket_runtime import season_key

            season_key(2026)  # "x2526"
    """
    if isinstance(season, bool) or not re.fullmatch(r"\d{4}", str(season)) or int(season) > LAST_SEASON:
        raise ValueError(f"season must be a four-digit END year (2026 = 2025-26); got {season!r}")
    if int(season) < FIRST_SEASON:
        raise NoDataError(f"the site's first season is 2008-09 (season={FIRST_SEASON}); got season={season}")
    return P.site_season(int(season))


def _body(path: str, form: dict[str, str] | None = None) -> str:
    """The text of one page (a POST when ``form`` is given). Raises as the module docstring says."""
    url = HOST + path
    with _rt._transport_errors(url):  # redacted, chained AssetFetchError; a 404 is a NoDataError
        resp = download(
            url,
            data=form,
            session=SESSION,
            timeout=TIMEOUT,
            num_retries=ATTEMPTS - 1,
            retry_statuses=RETRY_STATUSES,
            cache_ttl=0,
        )
    status, where = resp.status_code, _rt._where(url)
    _rt._check_no_content(status)
    if status in (400, 422):
        raise ValueError(f"{where} rejected the request: HTTP {status}")
    if status != 200:
        raise AssetFetchError(f"{where} answered HTTP {status}, not 200")
    if urlsplit(str(resp.url or url)).netloc != urlsplit(HOST).netloc:
        raise AssetFetchError(f"{where}: redirected off the site")
    try:  # the site names no charset, and requests would read the page as Latin-1
        text = (resp.content or b"").decode("utf-8")
    except UnicodeDecodeError:
        raise AssetFetchError(f"{where}: the page is not UTF-8") from None
    if not text.strip():
        raise AssetFetchError(f"{where} answered HTTP 200 with an empty body")
    return text


def _refused(where: str, exc: P._NotParsed) -> Exception:
    return NoDataError(f"{where}: {exc}") if exc.empty else AssetFetchError(f"{where}: not the page asked for: {exc}")


def _page(kind: str, path: str, want: dict[str, Any]) -> dict[str, Any]:
    text = _body(path)
    try:
        return P.record_for(kind, text, want)
    except P._NotParsed as exc:
        raise _refused(_rt._where(HOST + path), exc) from None


def _plays(want: dict[str, Any], stage: str, key: str) -> dict[str, Any]:
    """The play-by-play record. The match page is fetched too when the plays lack the end mark or a player's real id."""
    code = want["game_code"]
    path = f"/merkozes-esemenylista/{key}/{stage}/{code}"
    text = _body(path)
    try:
        try:
            return P.record_for("pbp", text, want)
        except P._NeedsMatch as need:
            try:
                with _rt._no_content_unknown("the match page the plays are checked against"):
                    match = _page("match", f"/merkozes/{key}/{stage}/{code}", want)
            except NoDataError as exc:  # the plays are there, so "no data" would be wrong
                raise AssetFetchError(f"{_rt._where(HOST + path)}: {need}, and: {exc}") from None
            return P.record_for("pbp", text, {**want, "match": match})
    except P._NotParsed as exc:
        raise _refused(_rt._where(HOST + path), exc) from None


def _shots(want: dict[str, Any], stage: str, key: str) -> dict[str, Any]:
    code, path = want["game_code"], "/ajax/film.php"
    with _rt._no_content_unknown("the play-by-play the shot chart is checked against"):
        plays = _plays(want, stage, key)
    text = _body(path, {"gamecode": code, "lea": stage, "year": key, "f": "getShootchart"})
    where = _rt._where(HOST + path)
    try:
        chart = json.loads(text)
    except ValueError:
        raise AssetFetchError(f"{where}: the shot chart of {code} is not JSON") from None
    try:
        return P.shots_record(chart, plays, want)
    except P._NotParsed as exc:
        raise _refused(where, exc) from None


def _warn_groups(stage: dict[str, Any], season: int) -> None:
    if stage["groups"] > 1:
        warnings.warn(
            f"hunbasket: the site lists {stage['groups']} groups under {stage['stage']!r} in {season} "
            "and serves the games of one",
            stacklevel=3,
        )


def _one_stage(want: dict[str, Any], key: str) -> dict[str, Any]:
    """The schedule of one stage. Its page does not say when a group is missing; the stage list does (one request)."""
    word = LEAGUES[want["league"]]
    rec = _page("schedule", f"/menetrend-teljes/{word}/{key}/{want['stage']}", want)
    path = f"/menetrend/{word}/{key}/{want['league']}"
    try:
        with _rt._no_content_unknown("the list of the season's stages"):
            listed = _page("stages", path, want)["stages"]
    except NoDataError as exc:  # the games are there, so "no data" would be wrong
        raise AssetFetchError(f"{_rt._where(HOST + path)}: no list of stages: {exc}") from None
    for stage in listed:
        if stage["stage"] == want["stage"]:
            _warn_groups(stage, want["season"])
    return rec


def _whole_season(want: dict[str, Any], key: str) -> dict[str, Any]:
    """The schedule of every league stage the site lists for the season, each game once."""
    word = LEAGUES[want["league"]]
    games: dict[str, dict[str, Any]] = {}
    with _rt._no_content_unknown("a page of the season's schedule"):
        listed = _page("stages", f"/menetrend/{word}/{key}/{want['league']}", want)["stages"]
        for stage in (s for s in listed if s["is_league"]):
            _warn_groups(stage, want["season"])
            path = f"/menetrend-teljes/{word}/{key}/{stage['stage']}"
            try:
                rows = P.record_for("schedule", _body(path), {**want, "stage": stage["stage"]})["schedule"]
            except P._NoGames:  # a stage listed before its first game is drawn
                continue
            except (P._NotParsed, NoDataError) as exc:  # a 404 or another season's page would hide a listed stage
                raise AssetFetchError(f"{_rt._where(HOST + path)}: the site lists this stage, but: {exc}") from None
            for row in rows:  # a second phase repeats the regular-season games whose results count in it
                first = games.setdefault(row["game_code"], row)
                same = ["home_team_id", "away_team_id", "home_score", "away_score"]
                if first["date"] and row["date"]:
                    same.append("date")
                if any(first[c] != row[c] for c in same):
                    raise AssetFetchError(
                        f"{_rt._where(HOST + path)}: {row['game_code']} differs from the one in {first['stage']}"
                    )
                if row["date"] and not first["date"]:
                    games[row["game_code"]] = row
    if not games:
        raise NoDataError(f"the site lists no games for {want['league']} {want['season']}")
    return {"schedule": list(games.values())}


def _game_answer(page: str, season: int, code: str) -> _Answer:
    """What a route of one game asks for."""
    stage, _ = P.split_game_code(code)
    want: dict[str, Any] = {"season": season, "league": stage.split("_")[0], "game_code": code}
    key = season_key(season)
    if page == "dobasterkep":
        return "shots", want, _shots(want, stage, key)
    if page == "merkozes":
        return "match", want, _page("match", f"/{page}/{key}/{stage}/{code}", want)
    return "pbp", want, _plays(want, stage, key)


def _season_answer(page: str, want: dict[str, Any], stage: str | None) -> _Answer:
    """What a route of a whole season or one of its stages asks for."""
    league = want["league"]
    key, word = season_key(want["season"]), LEAGUES[league]
    if stage is not None and not re.fullmatch(rf"{league}(_[a-z0-9]+)*", stage):
        raise ValueError(f"stage must be a stage code of league {league!r} (see hunbasket_stages); got {stage!r}")
    if page == "menetrend":
        return "stages", want, _page("stages", f"/menetrend/{word}/{key}/{league}", want)
    if page == "menetrend-teljes" and stage is None:
        return "schedule", want, _whole_season(want, key)
    want["stage"] = stage or league
    if page == "tabella":
        return "standings", want, _page("standings", f"/{page}/{word}/{key}/{want['stage']}", want)
    return "schedule", want, _one_stage(want, key)


def _id_answer(page: str, want: dict[str, Any], own_id: str) -> _Answer:
    """What a route of one club or player asks for."""
    key = season_key(want["season"])
    if page == "csapat":
        if not own_id.isdigit():
            raise ValueError(f"team_id must be an integer; got {own_id!r}")
        kind, want["team_id"] = "roster", int(own_id)
    else:
        if not re.fullmatch(r"[A-Za-z]\d+", own_id):
            raise ValueError(f"player_id must be a letter and digits, e.g. 'A53266'; got {own_id!r}")
        kind, want["player_id"] = "player", own_id
    # the site needs a last part (the club's or player's name) and accepts anything there
    return kind, want, _page(kind, f"/{page}/{key}/{want['league']}/{own_id}/-", want)


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """Fetch what a generated wrapper asks for, refuse every wrong answer, return the record with the request stamped.

    Args:
        url: the address a generated wrapper built: ``/menetrend/{season}``, ``/menetrend-teljes/{season}``,
            ``/tabella/{season}``, ``/merkozes/{season}/{game_code}``, ``/merkozes-esemenylista/{season}/{game_code}``,
            ``/dobasterkep/{season}/{game_code}``, ``/csapat/{season}/{team_id}`` or
            ``/jatekos/{season}/{player_id}``, with the END-year season.
        params: ``league`` (``hun`` / ``whun``, default ``hun``) and ``stage``; ``None`` values are dropped. A game's
            league comes from its ``game_code``.
        **kwargs: none is supported, so any raises.

    Returns:
        The page record, with ``_request`` (kind, season, league and the stage, game, club or player asked for).

    Raises:
        NoDataError: see the module docstring.
        ValueError: a bad argument, or HTTP 400 / 422.
        AssetFetchError: any other failed or wrong answer.
        TypeError: an unsupported keyword argument.
    """
    if kwargs:
        raise TypeError(f"unsupported argument(s) for a hunbasket request: {sorted(kwargs)}")
    q = {k: v for k, v in (params or {}).items() if v is not None}
    league, stage = q.pop("league", "hun"), q.pop("stage", None)
    if league not in LEAGUES:
        raise ValueError(f"league must be one of {sorted(LEAGUES)}; got {league!r}")
    if q:
        raise ValueError(f"unsupported query parameter(s) for a hunbasket request: {sorted(q)}")
    path = urlsplit(url).path

    if m := _GAME_ROUTE.match(path):
        kind, want, rec = _game_answer(m[1], int(m[2]), m[3])
    elif m := _SEASON_ROUTE.match(path):
        kind, want, rec = _season_answer(m[1], {"season": int(m[2]), "league": league}, stage)
    elif m := _ID_ROUTE.match(path):
        kind, want, rec = _id_answer(m[1], {"season": int(m[2]), "league": league}, m[3])
    else:
        raise ValueError(f"not a hunbasket route: {_rt._where(url)}")
    rec[REQUEST_KEY] = {"kind": kind, **want}
    return rec
