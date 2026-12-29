"""sportsdataverse.find — name-to-ID resolver helpers.

ESPN's wrappers expect numeric IDs everywhere (``team_id``,
``athlete_id``, ``event_id``). New users almost always start with a
name ("the Lakers", "LeBron James", "Game 5 of the 2024 NBA Finals")
and have to detour through a teams-list / search call before they can
do anything useful. This module collapses that step.

All helpers accept a ``league`` string (one of ``"nba"``, ``"wnba"``,
``"mbb"``, ``"wbb"``, ``"cfb"``, ``"nfl"``, ``"mlb"``, ``"nhl"``) and
return either a single match or a list. They use fuzzy substring
matching (case-insensitive) so partial names work.

::

    from sportsdataverse.find import find_team, find_event

    find_team("lakers", league="nba")
    # {'id': '13', 'abbreviation': 'LAL', 'displayName': 'Los Angeles Lakers', ...}

    find_event(date="2024-06-17", league="nba", home="Boston")
    # {'id': '401585607', 'name': 'Dallas Mavericks at Boston Celtics', ...}

All resolvers cache the team list per league for the lifetime of the
process — the team set rarely changes so we avoid repeating the
teams-site call on every lookup.
"""

from __future__ import annotations

from collections.abc import Callable as _Callable
from typing import Any, Literal as _Literal, overload as _overload

from sportsdataverse.errors import NoDataError

# Map each league to its raw site-v2 teams + scoreboard wrappers. We use the
# raw-Dict ``espn_<league>_teams_site`` endpoint (not the parsed-DataFrame
# ``espn_<league>_teams``) because this resolver walks the raw JSON. Lazy-import
# the league modules so users who don't call find() pay nothing.
_LEAGUE_SLUG = {
    "nba": ("nba", "espn_nba_teams_site", "espn_nba_scoreboard"),
    "wnba": ("wnba", "espn_wnba_teams_site", "espn_wnba_scoreboard"),
    "mbb": ("mbb", "espn_mbb_teams_site", "espn_mbb_scoreboard"),
    "wbb": ("wbb", "espn_wbb_teams_site", "espn_wbb_scoreboard"),
    "cfb": ("cfb", "espn_cfb_teams_site", "espn_cfb_scoreboard"),
    "nfl": ("nfl", "espn_nfl_teams_site", "espn_nfl_scoreboard"),
    "mlb": ("mlb", "espn_mlb_teams_site", "espn_mlb_scoreboard"),
    "nhl": ("nhl", "espn_nhl_teams_site", "espn_nhl_scoreboard"),
}

# Per-process team-list cache. Keyed by league name.
_TEAM_CACHE: dict[str, list[dict[str, Any]]] = {}


def _slugs(league: str) -> tuple[str, str, str]:
    """``(module, teams wrapper, scoreboard wrapper)`` for ``league``; ``ValueError`` on an unknown one."""
    try:
        return _LEAGUE_SLUG[league.lower()]
    except KeyError:
        raise ValueError(f"Unknown league {league!r}. Choose one of {sorted(_LEAGUE_SLUG)}.") from None


def _resolve_league_callable(league: str, fn_attr: str) -> _Callable[..., Any]:
    """Lazy-import the league module and return its named callable."""
    league_attr, *_ = _slugs(league)
    import importlib

    mod = importlib.import_module(f"sportsdataverse.{league_attr}")
    reader: object = getattr(mod, fn_attr)
    if not callable(reader):
        raise TypeError(f"{mod.__name__}.{fn_attr} is not callable")
    return reader


def _list_teams(league: str) -> list[dict[str, Any]]:
    """Return a flat list of team dicts for the league (cached)."""
    _, teams_attr, _ = _slugs(league)
    league = league.lower()
    if league in _TEAM_CACHE:
        return _TEAM_CACHE[league]

    teams_fn = _resolve_league_callable(league, teams_attr)
    # return_parsed=False: this resolver walks the raw JSON, so we need the raw
    # Dict, not the parser-backed DataFrame default (0.0.54 contract).
    payload = teams_fn(return_parsed=False)  # raw Dict
    teams_raw = ((payload or {}).get("sports") or [{}])[0].get("leagues") or [{}]
    teams_raw = (teams_raw[0] or {}).get("teams") or [] if teams_raw else []
    # Each entry is {"team": {id, displayName, abbreviation, location, ...}}
    flat = [(t or {}).get("team") or {} for t in teams_raw]
    flat = [t for t in flat if t]
    _TEAM_CACHE[league] = flat
    return flat


def _matches(needle: str, *fields: str | None) -> bool:
    """Case-insensitive substring match against any of the supplied fields."""
    needle = (needle or "").strip().lower()
    if not needle:
        return False
    for f in fields:
        if f and needle in f.lower():
            return True
    return False


# ---------------------------------------------------------------------------
# find_team
# ---------------------------------------------------------------------------


@_overload
def find_team(
    name: str,
    league: str,
    *,
    multi: _Literal[True],
) -> list[dict[str, Any]]: ...


@_overload
def find_team(
    name: str,
    league: str,
    *,
    multi: _Literal[False] = False,
) -> dict[str, Any] | None: ...


@_overload
def find_team(
    name: str,
    league: str,
    *,
    multi: bool,
) -> dict[str, Any] | list[dict[str, Any]] | None: ...


def find_team(
    name: str,
    league: str,
    *,
    multi: bool = False,
) -> dict[str, Any] | None | list[dict[str, Any]]:
    """Resolve a team name to ESPN team metadata.

    Performs case-insensitive substring matching against the team's
    ``displayName``, ``location``, ``shortDisplayName``, ``name``,
    ``abbreviation``, and ``nickname`` fields. Returns the first match
    by default; pass ``multi=True`` to get every candidate.

    Args:
        name: Team identifier — full or partial name, location, or
            abbreviation. Case-insensitive.
        league: League slug (``"nba"``, ``"wnba"``, ``"mbb"``, ``"wbb"``,
            ``"cfb"``, ``"nfl"``, ``"mlb"``, ``"nhl"``).
        multi: If ``True``, return every match. Default is single-match
            (first hit; ``None`` if nothing matches).

    Returns:
        Single team dict (``{id, displayName, abbreviation, location, ...}``)
        or ``None`` when nothing matches; or a list of all matches when
        ``multi=True``.

    Raises:
        ValueError: ``league`` is not one of the supported slugs.
        NoDataError: the teams endpoint answered 404.
        AssetFetchError: the teams fetch failed (403, rate limit, 5xx, dead
            connection), so the answer is unknown.

    Example:
        Quick start::

            from sportsdataverse.find import find_team
            team = find_team("lakers", league="nba")
            print(team["id"], team["displayName"])  # the raw ESPN team dict (camelCase keys)

        Every candidate::

            find_team("new", league="nba", multi=True)  # New Orleans Pelicans and New York Knicks

        See Also:
            * :func:`find_athlete` / :func:`find_event` -- the athlete and game resolvers; :func:`clear_team_cache`
            * `hoopR`_ / `cfbfastR`_ -- the R packages' ESPN team and id helpers

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    teams = _list_teams(league)
    matches = [
        t
        for t in teams
        if _matches(
            name,
            t.get("displayName"),
            t.get("location"),
            t.get("shortDisplayName"),
            t.get("name"),
            t.get("abbreviation"),
            t.get("nickname"),
        )
    ]
    if multi:
        return matches
    return matches[0] if matches else None


# ---------------------------------------------------------------------------
# find_athlete
# ---------------------------------------------------------------------------


def _roster_athletes(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """The athlete dicts of a raw roster payload, whichever shape it ships.

    NBA / WNBA / MBB / WBB list the athletes flat; MLB / NFL / NHL / CFB group them by position
    (``{"position": ..., "items": [...]}``), and each grouped athlete gains that ``position_group``.
    """
    flat_athletes: list[dict[str, Any]] = []
    for entry in payload.get("athletes") or []:
        if not isinstance(entry, dict):
            continue
        if "items" in entry and isinstance(entry["items"], list):
            flat_athletes.extend(
                {**p, "position_group": entry.get("position")} for p in entry["items"] if isinstance(p, dict)
            )
        else:
            flat_athletes.append(entry)
    return flat_athletes


@_overload
def find_athlete(
    name: str,
    league: str,
    *,
    team: str | None = None,
    multi: _Literal[True],
) -> list[dict[str, Any]]: ...


@_overload
def find_athlete(
    name: str,
    league: str,
    *,
    team: str | None = None,
    multi: _Literal[False] = False,
) -> dict[str, Any] | None: ...


@_overload
def find_athlete(
    name: str,
    league: str,
    *,
    team: str | None = None,
    multi: bool,
) -> dict[str, Any] | list[dict[str, Any]] | None: ...


def find_athlete(
    name: str,
    league: str,
    *,
    team: str | None = None,
    multi: bool = False,
) -> dict[str, Any] | None | list[dict[str, Any]]:
    """Resolve an athlete name to ESPN athlete metadata.

    Strategy: when a ``team=`` filter is given, hit that team's roster
    endpoint and search there (single fast call); otherwise iterate
    every team in the league and search their rosters (slower).

    Args:
        name: Athlete identifier — full or partial name.
        league: League slug.
        team: Optional team filter (passed through to :func:`find_team`).
            Strongly recommended for performance.
        multi: If ``True``, return all matches.

    Returns:
        Single athlete dict or list. Each entry contains the athlete's
        ESPN ID plus the team they were found on (so callers can
        immediately call ``espn_{league}_athlete_overview(athlete_id=...)``
        or other athlete-scoped wrappers).

    Raises:
        ValueError: ``league`` is not one of the supported slugs.
        NoDataError: the league's teams endpoint answered 404 (it is read to resolve
            ``team=`` or, without it, to list the teams to search).
        AssetFetchError: a teams or roster fetch failed (403, rate limit, 5xx, dead
            connection), so whether the athlete exists is unknown. A roster that
            answers 404 is skipped.

    Example:
        Quick start (a team filter makes it one roster call)::

            from sportsdataverse.find import find_athlete
            athlete = find_athlete("lebron", league="nba", team="lakers")
            print(athlete["id"], athlete["team_id"])

        Every match across the league (one roster call per team)::

            find_athlete("smith", league="wnba", multi=True)

        See Also:
            * :func:`find_team` / :func:`find_event` -- the team and game resolvers
            * `hoopR`_ / `cfbfastR`_ -- the R packages' ESPN team and id helpers

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    league_attr, *_ = _slugs(league)
    league = league.lower()
    roster_fn = _resolve_league_callable(league, f"espn_{league_attr}_team_roster")

    candidate_teams: list[dict[str, Any]]
    if team is not None:
        t = find_team(team, league=league)
        candidate_teams = [t] if t else []
    else:
        candidate_teams = _list_teams(league)

    matches: list[dict[str, Any]] = []
    for t in candidate_teams:
        team_id = t.get("id")
        if team_id is None:
            continue
        try:
            # return_parsed=False: walk the raw roster JSON (0.0.54 contract).
            payload = roster_fn(team_id=team_id, return_parsed=False)
        except NoDataError:
            continue  # a 404 roster has no athletes; a failed fetch (AssetFetchError) propagates
        for ath in _roster_athletes(payload):
            if _matches(
                name,
                ath.get("fullName"),
                ath.get("displayName"),
                ath.get("shortName"),
                ath.get("firstName"),
                ath.get("lastName"),
            ):
                ath_with_team = {**ath, "team_id": team_id, "team_display_name": t.get("displayName")}
                matches.append(ath_with_team)
                if not multi:
                    return ath_with_team
    if multi:
        return matches
    return matches[0] if matches else None


# ---------------------------------------------------------------------------
# find_event
# ---------------------------------------------------------------------------


def _scoreboard_events(payload: object) -> list[Any]:
    if payload is not None and not isinstance(payload, dict):
        raise TypeError("Expected a scoreboard object")
    events = (payload or {}).get("events")
    if events is None:
        events = []
    if not isinstance(events, list):
        raise TypeError("Expected a list of scoreboard events")
    return events


@_overload
def find_event(
    date: str,
    league: str,
    *,
    home: str | None = None,
    away: str | None = None,
    multi: _Literal[True],
) -> list[dict[str, Any]]: ...


@_overload
def find_event(
    date: str,
    league: str,
    *,
    home: str | None = None,
    away: str | None = None,
    multi: _Literal[False] = False,
) -> dict[str, Any] | None: ...


@_overload
def find_event(
    date: str,
    league: str,
    *,
    home: str | None = None,
    away: str | None = None,
    multi: bool,
) -> dict[str, Any] | list[dict[str, Any]] | None: ...


def find_event(
    date: str,
    league: str,
    *,
    home: str | None = None,
    away: str | None = None,
    multi: bool = False,
) -> dict[str, Any] | None | list[dict[str, Any]]:
    """Resolve a game to its ESPN event ID via the scoreboard endpoint.

    Args:
        date: YYYYMMDD (e.g. ``"20240617"``) or YYYY-MM-DD (e.g.
            ``"2024-06-17"``) — the latter is auto-normalized.
        league: League slug.
        home: Optional home-team filter (partial name OK).
        away: Optional away-team filter (partial name OK).
        multi: If ``True``, return every event on that date matching the
            filters (useful for double-headers / Game 1 vs Game 2).

    Returns:
        Single event dict (with the ``id`` you'd pass to
        ``espn_{league}_summary(event_id=...)`` / ``espn_{league}_pbp(game_id=...)``)
        or a list when ``multi=True``.

    Raises:
        ValueError: ``league`` is not one of the supported slugs, or ``date``
            is not ``YYYYMMDD`` / ``YYYY-MM-DD``.
        NoDataError: the scoreboard endpoint answered 404.
        AssetFetchError: the scoreboard fetch failed (403, rate limit, 5xx,
            dead connection), so the answer is unknown.

    Example:
        Quick start::

            from sportsdataverse.find import find_event
            event = find_event("2024-06-17", league="nba", home="Boston")
            print(event["id"], event["name"])

        Every game on a date (double-headers)::

            find_event("20240601", league="mlb", multi=True)

        See Also:
            * :func:`find_team` / :func:`find_athlete` -- the team and athlete resolvers
            * `hoopR`_ / `cfbfastR`_ -- the R packages' ESPN team and id helpers

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    _, _, sb_attr = _slugs(league)
    league = league.lower()
    scoreboard_fn = _resolve_league_callable(league, sb_attr)
    date_int = int(date.replace("-", ""))
    # return_parsed=False: this resolver walks the raw scoreboard JSON, so we
    # need the raw Dict, not the parser-backed DataFrame default (0.0.54).
    payload = scoreboard_fn(dates=date_int, return_parsed=False)
    events = _scoreboard_events(payload)

    def _team_label(competitor: dict[str, Any]) -> str:
        team = competitor.get("team") or {}
        return " ".join(
            str(v)
            for v in (
                team.get("displayName"),
                team.get("location"),
                team.get("abbreviation"),
                team.get("name"),
            )
            if v
        )

    matches: list[dict[str, Any]] = []
    for ev in events:
        if not isinstance(ev, dict):
            raise TypeError("Expected a scoreboard event object")
        comp = (ev.get("competitions") or [{}])[0]
        cs = comp.get("competitors") or []
        h: dict = next((c for c in cs if c.get("homeAway") == "home"), {})
        a: dict = next((c for c in cs if c.get("homeAway") == "away"), {})
        h_label = _team_label(h)
        a_label = _team_label(a)
        if home and not _matches(home, h_label):
            continue
        if away and not _matches(away, a_label):
            continue
        matches.append(ev)
        if not multi:
            return ev
    if multi:
        return matches
    return matches[0] if matches else None


# ---------------------------------------------------------------------------
# Cache control (for callers who want to refresh, e.g. mid-season trades)
# ---------------------------------------------------------------------------


def clear_team_cache(league: str | None = None) -> None:
    """Reset the in-process team-list cache.

    Args:
        league: If given, only clear that league's cache. With no arg,
            clear every league.

    Returns:
        None.

    Example:
        Refresh after a relocation or expansion::

            from sportsdataverse.find import clear_team_cache, find_team
            clear_team_cache("nba")
            find_team("lakers", league="nba")  # re-reads the teams list

    See Also:
        * :func:`find_team` -- the resolver whose team list this cache holds
    """
    if league is None:
        _TEAM_CACHE.clear()
    else:
        _TEAM_CACHE.pop(league.lower(), None)


__all__ = [
    "find_team",
    "find_athlete",
    "find_event",
    "clear_team_cache",
]
