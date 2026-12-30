"""Runtime for the generated LNP wrappers (Italy's Serie A2 men, www.legapallacanestro.com, keyless).

Every request goes through :data:`SESSION`. The site's robots.txt asks for ``Crawl-delay: 10``, so ten seconds pass
between any two requests, those to the feed host ``lnpstat.domino.it`` included: both hosts share one clock. A 403 is
never retried. A 404 is ``NoDataError`` and a 400 or 422 ``ValueError``; any other non-2xx, a dead connection or
a page that is not the one asked for is ``AssetFetchError``.

Measured against the live site (2026-12-26):

* The schedule feed (the JSON files the site's own calendar loads) has 2016-17 on. Older seasons are only in the
  archive form, which lists names without team ids.
* The feed has no file for the clock rounds (``ita2_clock``, 2021-22 and 2023-24): the archive lists them in one
  table, again by name only.
* From 2020-21 on the archive menu leaves out the playoffs and playouts. Each tab of the season's postseason pages
  names one competition; the two playoff brackets (``ita2_a_ply``, ``ita2_b_ply``) link to each other.
* The archive form checks a round against the rounds of the page it was sent from. Sent without that page's
  ``form_build_id``, a playoff round of an old season is answered with the newest season's first round under the old
  season's title. The key is always sent along, the echoed season and round are checked, and so is every game link.
* The archive files some games under another round and leaves their own round empty (2001-02, seen 2026-12-29: round 25
  is empty, its games are under round 23). ``round`` stays what the site says.
"""

from __future__ import annotations

import json
import re
import warnings
from collections import Counter
from collections.abc import Callable
from typing import Any, TypeVar
from urllib.parse import urlsplit

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse.basketball import basketball_runtime as _bb
from sportsdataverse.basketball.lnp import lnp_parsers as _p
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError

__all__: list = []

HOST = "https://www.legapallacanestro.com"
FEED = "https://lnpstat.domino.it/getstatisticsfiles"

#: Seconds between two requests, as the site's robots.txt asks.
CRAWL_DELAY = 10.0
#: The session every request of this family goes through; both hosts wait on one clock.
SESSION = _bb.SpacedSession(CRAWL_DELAY, clock=HOST)
SESSION.headers["User-Agent"] = "sportsdataverse-py"

#: The first season (END year) the site lists, and the first one its schedule feed has.
FIRST_SEASON, FIRST_FEED_SEASON = 2002, 2017
#: The first season whose postseason the archive menu leaves out: it is on pages of its own.
FIRST_TAB_SEASON = 2021

_ARCHIVE = "/serie/1/archivio-storico"
_CALENDAR = "/serie/1/calendario"
_SCHEDULE = re.compile(rf"{_ARCHIVE}/([^/]+)")
_STANDINGS = re.compile(rf"{_ARCHIVE}/classifiche/([^/]+)/(\w+)")
_MATCH = re.compile(r"/wp/match/([\w-]+)/(\w+)/([^/]+?)(/play-by-play)?")
_TEAM = re.compile(r"/squadra/wp/([^/]+)")
_PLAYER = re.compile(r"/giocatore/wp/([^/]+)")
#: Competitions the archive menu lists that are not Serie A2: cups, all-star games, the third level.
_NOT_LEAGUE = re.compile(r"_(cup|scup|asg)$|^ita3")
_POSTSEASON = re.compile(r"(\w+)_(ply|pli|plo)")

Rows = list[dict[str, Any]]


def _int_arg(name: str, text: str) -> int:
    if not re.fullmatch(r"[0-9]+", text):
        raise ValueError(f"{name} must be an integer, got {text!r}")
    return int(text)


def _season_arg(text: str) -> int:
    season = _int_arg("season", text)
    if not FIRST_SEASON <= season < 2100:
        raise NoDataError(f"the site lists no season {season}; its first is {FIRST_SEASON} (2001-02)")
    return season


def _fetch(url: str, *, params: dict | None = None, form: dict | None = None, feed: bool = False) -> Any:
    """A page's text, or a feed file's body (None when the feed says it has no such file)."""
    where = _rt._where(url)
    try:
        resp = download(url, params=params, data=form, session=SESSION, retry_statuses=_bb.RETRY_STATUSES, cache_ttl=0)
    except NoDataError:  # HTTP 404: the feed answers it for a file it does not have
        if feed:
            return None
        raise
    except OSError as exc:  # requests' RequestException subclasses OSError
        raise AssetFetchError(f"{where}: fetch failed: {type(exc).__name__}") from None
    status = getattr(resp, "status_code", None)
    _rt._check_no_content(status)
    _rt._check_status(url, status)
    text = resp.content.decode("utf-8", errors="replace")
    if not feed:
        return text
    try:
        body = json.loads(text)
    except ValueError:
        raise AssetFetchError(f"{where}: the feed's answer is not JSON") from None
    if isinstance(body, dict) and body.get("error"):
        raise AssetFetchError(f"{where}: the feed answered with an error")
    return body


_Page = TypeVar("_Page")


def _read(where: str, reader: Callable[..., _Page], *args: Any) -> _Page:
    """Run a page reader; its refusal is the package's error."""
    try:
        return reader(*args)
    except _p._NotParsed as exc:
        raise (NoDataError if exc.empty else AssetFetchError)(f"{where}: {exc}") from None


# --------------------------------------------------------------------------------------------- archive
def _archive_get(path: str) -> dict[str, Any]:
    return _read(path, _p._archive_page, _fetch(HOST + path))


def _archive_post(path: str, page: dict[str, Any], choice: str, round_: str) -> dict[str, Any]:
    """Send the archive form from ``page``; the answer must be for ``choice``."""
    form = {**page["form"], "competizione": choice, "round": round_}
    answer = _read(path, _p._archive_page, _fetch(HOST + path, form=form))
    if answer["chosen"] != choice:
        raise AssetFetchError(f"{path}: asked for {choice}, the page shows {answer['chosen']}")
    return answer


def _archive_round(path: str, page: dict[str, Any], choice: str, round_: str) -> dict[str, Any]:
    if page["round"] == round_:
        return page
    answer = _archive_post(path, page, choice, round_)
    if answer["round"] != round_ or answer["refused"]:
        raise AssetFetchError(f"{path}: {choice}: asked for round {round_}, the page shows {answer['round']}")
    return answer


def _missing(games: Rows, rounds: int) -> str:
    """What a competition of so many rounds lacks when every team plays once a round; empty when it is whole.

    The teams are those of the games themselves. As many games for each team as there are rounds, and no game twice (by
    number, or by day and teams), is half as many games as teams, times the rounds. With an odd number of teams one
    rests each round: never whole. Not noticed: a missing group of teams that only play each other, and a game that is
    there once more with another number and day in the place of a missing one.
    """
    if not games:
        return "no other round has games"
    played = Counter(team for game in games for team in (game["home_team"], game["away_team"]))
    expected = rounds * len(played) // 2
    different = min(
        len({game["game_id"] for game in games}),
        len({(game["game_date"], game["home_team"], game["away_team"]) for game in games}),
    )
    wrong = [f"{team} {n}" for team, n in sorted(played.items()) if n != rounds]
    if not wrong and different == len(games):
        return ""
    return f"{different} different games of {expected}; teams without {rounds} games: {', '.join(wrong) or 'none'}"


def _archived_competition(page: dict[str, Any], season: int, competition: str) -> Rows:
    """Every game of a competition from the archive form, one request a round.

    A numbered round without games is accepted only when the other rounds hold its games (:func:`_missing`). When the
    first and the last round are both empty, the rounds between are not asked for, and the competition counts as one
    without games. That is an assumption: it saves a request a round for the seasons the site only lists.
    """
    choice = f"{_p.season_code(season)}-{competition}"
    where = f"{_ARCHIVE}: {choice}"
    page = _archive_post(_ARCHIVE, page, choice, "1")
    if list(page["rounds"]) == ["all"]:
        return _read(where, _p._archive_games, page, season, competition, "all")
    games: Rows = []
    rounds, empty = page["rounds"], []
    hollow: list[str] = []  # numbered rounds without games
    last: dict[str, Any] = {}  # the last round's page, when it was needed first
    for round_ in list(rounds):
        page = last if last.get("round") == round_ else _archive_round(_ARCHIVE, page, choice, round_)
        found = _read(where, _p._archive_games, page, season, competition, round_)
        if not found and round_.isdigit():
            if not games and not hollow:
                page = last = _archive_round(_ARCHIVE, page, choice, list(rounds)[-1])
                if not _read(where, _p._archive_games, page, season, competition, page["round"]):
                    return []  # taken for a season that the site lists without holding its games
            hollow.append(round_)
        if not found and rounds[round_].endswith("Gara 1"):  # later games of a series may not have been needed
            empty.append(rounds[round_])
        games += found
    if hollow:
        numbered = [game for game in games if game["round"].isdigit()]
        count = sum(r.isdigit() for r in rounds)
        lacks = _missing(numbered, count)
        if lacks:
            raise AssetFetchError(f"{where}: listed without games: round {', '.join(hollow)}; {lacks}")
        sizes = Counter(game["round"] for game in numbered)
        usual = len(numbered) // count
        more = ", ".join(f"round {r} has {n}" for r, n in sizes.items() if n > usual)
        warnings.warn(
            f"{where}: listed without games: round {', '.join(hollow)}; "
            f"their games are under rounds with more than {usual}: {more}",
            UserWarning,
            stacklevel=7,
        )
    if games and empty:
        warnings.warn(f"{where}: listed without games: {', '.join(empty)}", UserWarning, stacklevel=7)
    return games


# ------------------------------------------------------------------------------------------- schedule feed
def _feed(season: int, competition: str, round_: str) -> Rows | None:
    """The games of one file of the schedule feed, or None when the feed has no such file."""
    post = _POSTSEASON.fullmatch(competition)
    params = {"task": "schedule", "year": _p.season_code(season), "league": competition, "round": round_}
    if post:
        params.update(league=post[1], round="all", pl=post[2])
    body = _fetch(FEED, params=params, feed=True)
    if body is None:
        return None
    where = f"{_rt._where(FEED)}: {params['year']} {competition} round {params['round']}"
    return _read(where, _p._feed_games, body, season, competition, None if post else round_)


def _feed_rounds(season: int, competition: str, rounds: list[str], *, running: bool = False) -> Rows:
    """The games of the rounds the site lists; a listed round without a file is refused, unless the season is running.

    The feed has one file for all rounds of a playoff, play-in or playout competition.
    """
    if _POSTSEASON.fullmatch(competition):
        rounds = ["all"]
    if not rounds and not running:
        raise AssetFetchError(f"{competition}: the site lists no rounds for season {season}")
    games: Rows = []
    for round_ in rounds:
        found = _feed(season, competition, round_)
        if found is None and not running:
            raise AssetFetchError(f"{competition}: the site lists round {round_} of season {season} without a file")
        games += found or []
    return games


def _postseason(links: list[str], season: int, have: set[str], *, running: bool = False) -> Rows:
    """The games behind a season's postseason pages (2020-21 on), following the tabs from page to page.

    Competitions in ``have`` are not asked for again; ``ita2_2ph`` is also there when its groups
    (``ita2_2ph_giallo``, ...) are. While the season is running, a tab that names nothing yet, or whose competition has
    no file yet, is passed over; later both are refused.
    """
    code, queue = _p.season_code(season), list(links)
    seen, done, games = set(links), set(have), []
    while queue:
        path = queue.pop(0)
        html = _fetch(HOST + path)
        settings = _read(path, _p._settings, html)
        bracket, mini = settings.get("lnp_postseason_calendario"), settings.get("lnp_postseason_mini_campionato")
        menu = html.partition('name="round_calendario"')[2].partition("</select>")[0]
        named = [(bracket["year"], bracket["comp_id"], ["all"])] if bracket else []
        if mini:
            named.append((mini["wp_year"], mini["wp_league"], re.findall(r'<option value="(\d+)"', menu)))
        # The page the archive links to may be a mere cover of the tabs.
        if not named and path not in links and not running:
            raise AssetFetchError(f"{path}: the postseason page names no competition")
        for year, competition, rounds in named:
            if year != code:
                raise AssetFetchError(f"{path}: the page is for {year}, not {code}")
            if not any(c == competition or c.startswith(f"{competition}_") for c in done):
                done.add(competition)
                games += _feed_rounds(season, competition, rounds, running=running)
        for link in re.findall(rf'href="(/serie/1/playoff-playout/{season}/\w+)"', html):
            if link not in seen:
                seen.add(link)
                queue.append(link)
    if not games and not running:
        raise AssetFetchError(f"the postseason pages of season {season} name no competition")
    return games


def _current(season: int, links: list[str]) -> Rows:
    """The running season, which the archive does not list yet: its calendar, then what there is of a postseason."""
    settings = _read(_CALENDAR, _p._settings, _fetch(HOST + _CALENDAR))
    if settings.get("wpCurrentYear") != _p.season_code(season):
        raise NoDataError(f"the site lists no season {season}")
    games: Rows = []
    competitions = [c for c in settings.get("calendario") or {} if not _NOT_LEAGUE.search(c)]
    for competition in competitions:
        games += _feed_rounds(season, competition, list(settings["calendario"][competition].get("round_options") or {}))
    if links:
        return games + _postseason(links, season, set(competitions), running=True)
    for competition in competitions:
        for kind in ("ply", "pli", "plo"):
            games += _feed(season, f"{competition}_{kind}", "all") or []
    return games


def _listed(page: dict[str, Any], season: int, competition: str) -> Rows:
    """The games of one competition of the archive menu."""
    choice = f"{_p.season_code(season)}-{competition}"
    if season < FIRST_FEED_SEASON:
        games = _archived_competition(page, season, competition)
    elif _POSTSEASON.fullmatch(competition):
        games = _feed_rounds(season, competition, ["all"])
    else:
        answer = _archive_post(_ARCHIVE, page, choice, "1")
        if list(answer["rounds"]) == ["all"]:  # the clock rounds: the feed has no file for them
            games = _read(f"{_ARCHIVE}: {choice}", _p._archive_games, answer, season, competition, "all")
        else:
            games = _feed_rounds(season, competition, list(answer["rounds"]))
    if not games:
        warnings.warn(f"the site lists {page['menu'][choice]} but holds none of its games", UserWarning, stacklevel=6)
    return games


def _schedule(season: int) -> Rows:
    """Every Serie A2 game of a season, all stages."""
    page = _archive_get(_ARCHIVE)
    prefix = f"{_p.season_code(season)}-"
    listed = [choice.removeprefix(prefix) for choice in page["menu"] if choice.startswith(prefix)]
    competitions = [c for c in listed if not _NOT_LEAGUE.search(c)]
    links = [link for link in page["postseason"] if link.startswith(f"/serie/1/playoff-playout/{season}/")]
    games: Rows = []
    if competitions:
        for competition in competitions:  # a comprehension is a frame of its own before Python 3.12: see stacklevel
            games += _listed(page, season, competition)
        if not any(_POSTSEASON.fullmatch(c) for c in competitions):
            if links:
                games += _postseason(links, season, set(competitions))
            elif season >= FIRST_TAB_SEASON:  # 2019-20 had no postseason; the running season is not in the menu
                raise AssetFetchError(f"{_ARCHIVE}: neither a menu entry nor a link for the postseason of {season}")
    else:
        games = _current(season, links)
    # Game ids are unique within a stage, whichever of its competitions lists the game.
    unique: dict[Any, dict[str, Any]] = {}
    for game in games:
        if unique.setdefault((game["stage"], game["game_id"]), game) != game:
            raise AssetFetchError(f"season {season}: {game['game_id']} is listed twice with different data")
    if not unique:
        raise NoDataError(f"the site holds no games of season {season}")
    return list(unique.values())


# ------------------------------------------------------------------------------------------------ standings
def _standings(season: int, competition: str) -> Rows:
    """A competition's standings: the feed where it has them, else the last round of the archive."""
    code = _p.season_code(season)
    body = _fetch(FEED, params={"task": "standings", "year": code, "league": competition, "round": "ista"}, feed=True)
    if body is not None:
        return _read(f"{_rt._where(FEED)}: {code} {competition}", _p._feed_standings, body)
    path, choice = f"{_ARCHIVE}/classifiche", f"{code}-{competition}"
    page = _archive_get(path)
    if choice not in page["menu"]:
        raise NoDataError(f"{path}: the site lists no standings for {choice}")
    page = _archive_post(path, page, choice, "1")
    page = _archive_round(path, page, choice, list(page["rounds"])[-1])
    rows = _read(f"{path}: {choice}", _p._archive_standings, page)
    if not rows:
        raise NoDataError(f"{path}: the standings of {choice} are empty")
    return rows


# --------------------------------------------------------------------------------------------------- getter
def _listed_game(season: int, competition: str, game_id: str) -> dict[str, Any] | None:
    """A game's entry in the schedule feed, or None. A match page does not name its round, so they are gone through."""
    rounds = ["all"] if _POSTSEASON.fullmatch(competition) else map(str, range(1, 60))
    for round_ in rounds:
        games = _feed(season, competition, round_)
        found = next((g for g in games or [] if g["game_id"] == game_id), None)
        if found or games is None:
            return found
    return None


def _match(season: int, competition: str, game_id: str, plays: bool) -> dict[str, Any]:
    """The record of a match page. Plays that need more proof ask for the game's box score page, a few for more."""
    path = f"/wp/match/{game_id}/{competition}/{_p.season_code(season)}" + ("/play-by-play" if plays else "")
    html = _fetch(HOST + path)

    def proof(name: str, ask: Callable[[], dict[str, Any] | None]) -> dict[str, Any] | None:
        try:
            return ask()
        except (NoDataError, ValueError) as exc:  # the plays are there and the arguments right: neither is the answer
            raise AssetFetchError(f"{path}: needs the {name}: {exc}") from None

    def box() -> dict[str, Any] | None:
        return proof("box score", lambda: _match(season, competition, game_id, plays=False))

    def listed() -> dict[str, Any] | None:
        return proof("schedule", lambda: _listed_game(season, competition, game_id))

    record = _read(path, _p._plays_page, html, path, box, listed) if plays else _read(path, _p._match_page, html, path)
    day = record["game"]["game_date"]
    if not _p._in_season(day, season):
        raise AssetFetchError(f"{path}: the game's date, {day}, is not in season {season}")
    return record


@_rt._no_content_is_empty
def _get(url: str, params: dict | None = None, **kwargs: Any) -> dict[str, Any]:
    """Answer a generated wrapper: ``{"rows": <records>, "_request": {...}}``.

    Args:
        url: the URL a generated wrapper built; the season in it is the END year.
        params: accepted empty from the generated wrappers; no route takes any, so a value raises.
        **kwargs: accepted from the generated wrappers; none is supported, so any raises.

    Returns:
        ``rows`` is a list of games, table rows or roster players, or the record of a match or player page.

    Raises:
        NoDataError: the site has nothing for the request.
        ValueError: an argument of the wrong form, or a URL that is not one of the wrapped routes.
        AssetFetchError: any other failed or wrong answer, a game that is not finished included.
        TypeError: a query, or an unsupported keyword argument.
    """
    if extra := sorted({*kwargs, *(params or {})}):
        raise TypeError(f"unsupported argument(s) for an LNP request: {extra}")
    path = urlsplit(url).path if url.startswith(HOST + "/") else ""
    asked: dict[str, Any]
    rows: Any
    if m := _STANDINGS.fullmatch(path):
        asked = {"season": _season_arg(m[1]), "competition": m[2]}
        with _rt._no_content_unknown(path):  # many requests: one empty answer must not empty the whole
            rows = _standings(**asked)
    elif m := _SCHEDULE.fullmatch(path):
        asked = {"season": _season_arg(m[1])}
        with _rt._no_content_unknown(path):
            rows = _schedule(**asked)
    elif m := _MATCH.fullmatch(path):
        asked = {"season": _season_arg(m[3]), "competition": m[2], "game_id": m[1]}
        rows = _match(**asked, plays=bool(m[4]))
    elif m := _TEAM.fullmatch(path):
        asked = {"team_id": _int_arg("team_id", m[1])}
        rows = _read(path, _p._roster_page, _fetch(HOST + path), asked["team_id"])
    elif m := _PLAYER.fullmatch(path):
        if not re.fullmatch(r"A[0-9]+", m[1]):
            raise ValueError(f"player_id must look like 'A53578', got {m[1]!r}")
        asked = {"player_id": m[1]}
        rows = _read(path, _p._player_page, _fetch(HOST + path), m[1])
    else:
        raise ValueError(f"not an LNP route: {_rt._where(url)}")
    return {"rows": rows, "_request": asked}
