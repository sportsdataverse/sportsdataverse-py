"""Cross-provider CFB identity crosswalks (ESPN / Fox Sports / Yahoo / Odds API).

Each data provider assigns its **own** primary keys to the same real-world
entity. Ohio State is ESPN team ``194``, Fox team ``25``, and Yahoo team
``ncaaf.t.194``-style dotted id; a single game is ESPN event ``401752687``,
a Fox Bifrost event id, and a Yahoo dotted ``ncaaf.g.<date-id>``. Joining data
across providers therefore requires a *crosswalk* — a translation table that
maps each provider's id/name/abbreviation onto a shared key.

The shared key here is an aggressively normalized **team name** (location +
nickname), because it is the one field every provider exposes consistently:

============  ===============================  ==================================
Provider      Full-name field                  Example
============  ===============================  ==================================
ESPN          ``team_display_name``            ``"Ohio State Buckeyes"``
Fox           teamnav ``entityLink.title``     ``"OHIO STATE BUCKEYES"``
Yahoo         shangrila ``fullName``          ``"Ohio State Buckeyes"``
The Odds API  ``home_team`` / ``away_team``    ``"Ohio State Buckeyes"``
============  ===============================  ==================================

All four normalize to ``"ohio state buckeyes"``. A small, *additive* alias table
(:data:`_TEAM_ALIASES`) unifies the genuine spelling divergences (Ole Miss vs
Mississippi, UConn vs Connecticut, "Miami (FL)" vs "Miami", ...). The alias
table can only ever *merge* two spellings onto one canonical key — it never
splits — so extending it is safe.

Design: the **matching logic is pure** (``_merge_*`` functions take normalized
record lists and return merged record lists), and the **network adapters are
thin** (``_*_dir`` / ``_*_games`` functions fetch a provider and project to the
uniform mini-schema). This keeps the join logic unit-testable offline without
hitting any live API.

Public surface:

* :func:`cfb_teams_crosswalk` — ESPN x Fox x Yahoo team-id crosswalk.
* :func:`cfb_schedule_crosswalk` — ESPN x Yahoo game-id crosswalk for a week.
* :func:`cfb_rosters_crosswalk` — ESPN x Fox (x Yahoo) player-id crosswalk for a team.
* :func:`cfb_odds_events_crosswalk` — Odds API event-id ↔ ESPN game-id.
"""

from __future__ import annotations

import logging
import re
import unicodedata
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any, TypeVar, Union
from collections.abc import Callable, Mapping, Sequence

import polars as pl

if TYPE_CHECKING:
    import pandas as pd
    from polars._typing import PolarsDataType

from sportsdataverse._codegen_runtime import _get
from sportsdataverse._common_crosswalk_basketball import normalize_name
from sportsdataverse._crosswalk_basketball_sources import CrosswalkSourceError, FetchTally
from sportsdataverse._common_espn_parsers import parse_team_roster
from sportsdataverse.cfb.cfb_fox_ext import fox_cfb_schedule, fox_cfb_team_roster, fox_cfb_teams
from sportsdataverse.cfb.cfb_schedule import espn_cfb_calendar, espn_cfb_schedule, most_recent_cfb_season
from sportsdataverse.cfb.cfb_teams import espn_cfb_teams
from sportsdataverse.cfb.cfb_yahoo_ext import yahoo_cfb_scoreboard, yahoo_cfb_teams
from sportsdataverse.providers.yahoo.yahoo_shangrila import yahoo_team_roster

__all__ = [
    "cfb_teams_crosswalk",
    "cfb_schedule_crosswalk",
    "cfb_rosters_crosswalk",
    "cfb_odds_events_crosswalk",
]

DataFrameT = Union[pl.DataFrame, "pd.DataFrame"]


logger = logging.getLogger(__name__)

_T = TypeVar("_T")


def _thread_map(fn: Callable[[Any], _T], items: Sequence[Any], max_workers: int = 8) -> list[_T]:
    """Apply ``fn`` to ``items`` concurrently, preserving input order.

    The full-season crosswalk fires dozens of independent per-week fetches; a
    small thread pool over the shared (connection-pooled, GET-thread-safe) HTTP
    session turns those serial round trips into parallel ones. ``fn`` is expected
    to be self-guarding (return ``[]`` on failure) so one slow/failed item never
    sinks the batch.
    """
    items = list(items)
    if len(items) <= 1:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(max_workers=min(max_workers, len(items))) as pool:
        return list(pool.map(fn, items))


# ---------------------------------------------------------------------------
# Normalization layer (pure)
# ---------------------------------------------------------------------------

# Variant normalized full-name -> canonical normalized full-name. Every entry
# merges two spellings of the SAME team onto one key; because distinct teams
# never share a value here, this table can only unify (never mis-merge). Extend
# it whenever a real cross-provider spelling gap is found.
_TEAM_ALIASES: dict[str, str] = {
    "ole miss rebels": "mississippi rebels",
    "miami fl hurricanes": "miami hurricanes",
    "miami florida hurricanes": "miami hurricanes",
    "uconn huskies": "connecticut huskies",
    "umass minutemen": "massachusetts minutemen",
    "southern miss golden eagles": "southern mississippi golden eagles",
    "app state mountaineers": "appalachian state mountaineers",
    "ul monroe warhawks": "louisiana monroe warhawks",
    "louisiana ragin cajuns": "louisiana lafayette ragin cajuns",
    "sam houston bearkats": "sam houston state bearkats",
    "fiu panthers": "florida international panthers",
    "usf bulls": "south florida bulls",
    "north carolina state wolfpack": "nc state wolfpack",  # Fox spells it out; ESPN/Yahoo use "NC State"
    # FCS / lower-division divergences: Yahoo & Fox carry the formal school name,
    # ESPN abbreviates (drops "State"/"University", "St."->"Saint", etc.).
    # Each key is the Yahoo/Fox spelling; each value is ESPN's exact spelling
    # (verified against the live espn_cfb_teams() directory).
    "grambling state tigers": "grambling tigers",
    "nicholls state colonels": "nicholls colonels",
    "southeastern louisiana lions": "se louisiana lions",
    "tennessee martin skyhawks": "ut martin skyhawks",
    "delaware fightin blue hens": "delaware blue hens",
    "central connecticut state blue devils": "central connecticut blue devils",
    "southern university jaguars": "southern jaguars",
    "university at albany great danes": "ualbany great danes",
    "liu sharks": "long island university sharks",
    "st thomas tommies": "st thomas minnesota tommies",
    "st francis pa red flash": "saint francis red flash",
    "ave maria gyrenes": "ave maria university gyrenes",
    "central state oh marauders": "central state marauders",
    "penn quakers": "pennsylvania quakers",
}


def _ascii_fold(text: str) -> str:
    """Drop accents/diacritics so ``San José`` matches ``San Jose``."""
    return unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")


def _norm_team(name: str | None) -> str:
    """Normalize a team name into the shared crosswalk key.

    Lowercases, ASCII-folds, strips all punctuation (so ``"Texas A&M"`` ->
    ``"texas a m"`` and ``"Miami (FL)"`` -> ``"miami fl"``), collapses
    whitespace, then applies the :data:`_TEAM_ALIASES` override.

    Args:
        name: Any provider's team name (display name, full name, location).

    Returns:
        The canonical normalized key, or ``""`` for empty input.
    """
    if not name:
        return ""
    folded = _ascii_fold(str(name)).lower()
    cleaned = re.sub(r"[^a-z0-9]+", " ", folded)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return _TEAM_ALIASES.get(cleaned, cleaned)


def _norm_person(name: str | None) -> str:
    """Normalize a player name for cross-provider roster matching.

    Handles the ``"Last, First"`` form (some feeds invert), ASCII-folds, drops
    punctuation, collapses whitespace, and **merges runs of single-letter
    tokens** so initials match regardless of spacing/dots: ``"C.J. Stroud"`` and
    ``"CJ Stroud"`` both -> ``"cj stroud"``.

    Args:
        name: A player's displayed name from any provider.

    Returns:
        The normalized name key, or ``""`` for empty input.
    """
    if not name:
        return ""
    text = str(name).strip()
    if "," in text:  # "Stroud, C.J." -> "C.J. Stroud"
        last, _, first = text.partition(",")
        text = f"{first.strip()} {last.strip()}"
    folded = _ascii_fold(text).lower()
    parts = re.sub(r"[^a-z0-9]+", " ", folded).split()
    # merge consecutive single-character tokens ("c j" -> "cj") so "C.J."=="CJ"
    merged: list[str] = []
    i = 0
    while i < len(parts):
        if len(parts[i]) == 1:
            run, j = parts[i], i + 1
            while j < len(parts) and len(parts[j]) == 1:
                run, j = run + parts[j], j + 1
            merged.append(run)
            i = j
        else:
            merged.append(parts[i])
            i += 1
    return " ".join(merged)


def _norm_jersey(value: Any) -> str:
    """Normalize a jersey number (drop non-digits + leading zeros)."""
    if value is None:
        return ""
    digits = re.sub(r"\D", "", str(value))
    return digits.lstrip("0") or ("0" if digits else "")


def _matchup_key(home_norm: str, away_norm: str) -> str:
    """An order-independent key for a game: the sorted team-pair."""
    pair = sorted(k for k in (home_norm, away_norm) if k)
    return "|".join(pair)


def _yahoo_date(start_time: str | None) -> str | None:
    """A Yahoo kickoff (ISO-8601 with offset) as its UTC ``YYYY-MM-DD``.

    Shangrila sends US Central time (``2025-08-30T19:00:00-05:00``). The date is
    taken in UTC, as the editorial feed's ``+0000`` times and ESPN's dates are,
    so an evening kickoff lands on the same date in all three.
    """
    if not start_time:
        return None
    try:
        when = datetime.fromisoformat(str(start_time))
    except (ValueError, TypeError):
        return None
    if when.tzinfo is not None:
        when = when.astimezone(timezone.utc)
    return when.date().isoformat()


def _iso_date(value: str | None) -> str | None:
    """Take the ``YYYY-MM-DD`` prefix of an ISO timestamp (or ``None``)."""
    if not value:
        return None
    return str(value)[:10] or None


def _matched_sources(flags: Sequence[tuple[str, bool]]) -> str:
    """Render a ``"espn+fox+yahoo"``-style provenance tag from presence flags."""
    return "+".join(name for name, present in flags if present)


def _pick(row: Mapping[str, Any], *candidates: str) -> Any:
    """Return the first present, non-null value among ``candidates`` keys."""
    for key in candidates:
        if key in row and row[key] is not None:
            return row[key]
    return None


def _resolve_providers(providers: Sequence[str] | None, allowed: Sequence[str]) -> set[str]:
    """Validate/normalize a ``providers`` selection against the allowed set.

    ``None`` selects every allowed provider (the full cross-provider join);
    a subset selects just those (e.g. ``("espn", "fox")`` for a pairwise
    crosswalk, or ``("fox",)`` for that source alone). Unselected providers are
    simply not fetched and surface as null columns.
    """
    if providers is None:
        return set(allowed)
    selected = {str(p).lower() for p in providers}
    unknown = selected - set(allowed)
    if unknown:
        raise ValueError(f"unknown providers {sorted(unknown)}; allowed: {sorted(allowed)}")
    if not selected:
        raise ValueError("providers must select at least one source")
    return selected


# ---------------------------------------------------------------------------
# Network adapters -> uniform normalized record lists (thin)
# ---------------------------------------------------------------------------


def _rows(df: DataFrameT | None) -> list[dict[str, Any]]:
    """Coerce a polars/pandas frame (or ``None``) to a list of row dicts."""
    if df is None:
        return []
    rows: list[dict[str, Any]] = df.to_dicts() if isinstance(df, pl.DataFrame) else df.to_dict(orient="records")
    return rows


def _espn_team_dir(**kwargs: Any) -> list[dict[str, Any]]:
    df = espn_cfb_teams(**kwargs)
    out: list[dict[str, Any]] = []
    for r in _rows(df):
        name = _pick(r, "team_display_name", "team_name", "team_location")
        out.append(
            {
                "norm_key": _norm_team(name),
                "team_id": _pick(r, "team_id", "team_uid"),
                "name": name,
                "abbreviation": _pick(r, "team_abbreviation"),
            }
        )
    return out


def _fox_team_dir(**kwargs: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in _rows(fox_cfb_teams(**kwargs)):
        name = _pick(r, "name")
        out.append(
            {
                "norm_key": _norm_team(name),
                "team_id": _pick(r, "fox_team_id"),
                "name": name,
                "abbreviation": _pick(r, "abbreviation"),
            }
        )
    return out


def _yahoo_team_dir(season: int, week: int, **kwargs: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in _rows(yahoo_cfb_teams(season, week, **kwargs)):
        name = _pick(r, "full_name", "display_name")
        out.append(
            {
                "norm_key": _norm_team(name),
                "team_id": _pick(r, "team_id"),
                "name": name,
                "abbreviation": _pick(r, "abbreviation"),
            }
        )
    return out


def _project_espn(df: DataFrameT) -> list[dict[str, Any]]:
    """ESPN schedule frame -> uniform game records."""
    out: list[dict[str, Any]] = []
    for r in _rows(df):
        home = _pick(r, "home_display_name", "home_name", "home_location")
        away = _pick(r, "away_display_name", "away_name", "away_location")
        out.append(
            {
                "matchup_key": _matchup_key(_norm_team(home), _norm_team(away)),
                "game_id": _pick(r, "game_id", "id"),
                "date": _iso_date(_pick(r, "start_date", "date")),
                "home_team": home,
                "away_team": away,
            }
        )
    return out


def _espn_games(season: int, week: int | None, season_type: int, **kwargs: Any) -> list[dict[str, Any]]:
    # week=None is intentional: espn_cfb_schedule returns ESPN's current/default
    # slate when no week is supplied (used by the odds crosswalk).
    return _project_espn(espn_cfb_schedule(dates=season, week=week, season_type=season_type, **kwargs))


def _espn_season_games(season: int, **kwargs: Any) -> list[dict[str, Any]]:
    """Every ESPN game for a season -- regular weeks + bowls + CFP.

    Driven by the ESPN calendar so the exact (week, season_type) slots are used:
    regular weeks (season_type 2), bowls (season_type 3, week 1), and the CFP
    (season_type 3, week 999). season_type 4 (all-star) is skipped. A 404 week
    contributes nothing; any failed fetch -- the calendar or one week -- raises
    :class:`CrosswalkSourceError`. The season is a join spine published nightly,
    so a skipped week (or default slots standing in for a failed calendar) would
    add and drop rows from one build to the next.
    """
    out: list[dict[str, Any]] = []
    seen: set[Any] = set()
    cal = FetchTally("espn_cfb_calendar", strict=True).fetch(
        f"season={season}", lambda: espn_cfb_calendar(season=season, **kwargs)
    )
    tally = FetchTally("espn_cfb_schedule", strict=True)
    slots: list[tuple[Any, Any]] = [] if cal is None else [(r.get("week"), r.get("season_type")) for r in _rows(cal)]
    if not slots:  # no calendar (404 / empty) -> sensible default coverage
        slots = [(str(w), "2") for w in range(1, 17)] + [("1", "3"), ("999", "3")]
    valid = [(w, st) for (w, st) in slots if w is not None and str(st) in ("2", "3")]

    def _fetch(slot: tuple[Any, Any]) -> list[dict[str, Any]]:
        week, stype = slot
        rows = tally.fetch(
            f"season={season} week={week} season_type={stype}",
            lambda: _project_espn(espn_cfb_schedule(dates=season, week=int(week), season_type=int(stype), **kwargs)),
        )
        return rows or []

    # Fetch weeks concurrently; dedup sequentially (order preserved) so "first
    # wins" stays deterministic.
    for rows in _thread_map(_fetch, valid):
        for row in rows:
            gid = row.get("game_id")
            if gid is not None and gid in seen:
                continue
            if gid is not None:
                seen.add(gid)
            out.append(row)
    tally.finish()
    return out


_YAHOO_TBD_TEAM = "ncaaf.t.0"


def _yahoo_games(season: int, week: int, **kwargs: Any) -> list[dict[str, Any]]:
    # global_game_id was the editorial scoreboard's ``global_gameid``; shangrila
    # (the only Yahoo feed since 2026-11-20) has no counterpart, so it is null.
    # An undecided side carries team id ncaaf.t.0 ("TBD TBD"). A game with both
    # sides undecided is an unscheduled slot the editorial feed never listed, so
    # it is skipped; one undecided side is nulled, as the editorial feed had it
    # (e.g. "TBD @ Boise State", keyed on Boise State alone). A TBA kickoff has
    # no start_time, so its date is start_date's local day.
    out: list[dict[str, Any]] = []
    for r in _rows(yahoo_cfb_scoreboard(season, week, **kwargs)):
        home_tbd = r.get("home_team_id") == _YAHOO_TBD_TEAM
        away_tbd = r.get("away_team_id") == _YAHOO_TBD_TEAM
        if home_tbd and away_tbd:
            continue
        home = None if home_tbd else r.get("home_team")
        away = None if away_tbd else r.get("away_team")
        out.append(
            {
                "matchup_key": _matchup_key(_norm_team(home), _norm_team(away)),
                "game_id": r.get("game_id"),
                "global_game_id": None,
                "date": _yahoo_date(r.get("start_time")) or _iso_date(r.get("start_date")),
                "home_team": home,
                "away_team": away,
            }
        )
    return out


def _project_fox(df: DataFrameT) -> list[dict[str, Any]]:
    """Fox schedule frame -> uniform game records."""
    out: list[dict[str, Any]] = []
    for r in _rows(df):
        home = _pick(r, "home_team")
        away = _pick(r, "away_team")
        out.append(
            {
                "matchup_key": _matchup_key(_norm_team(home), _norm_team(away)),
                "game_id": _pick(r, "game_id"),
                "date": _iso_date(_pick(r, "date")),
                "home_team": home,
                "away_team": away,
            }
        )
    return out


def _fox_games(season: int, week: int, **kwargs: Any) -> list[dict[str, Any]]:
    # Fetch just the regular-season week segment ("{season}-{week}-1") -- one HTTP
    # call -- and match its games onto ESPN's week by team. A 404 is "Fox has no
    # such week" (empty); a failed fetch raises CrosswalkSourceError rather than
    # leaving every fox_* column null in a well-formed result.
    tally = FetchTally("fox_cfb_schedule")
    df = tally.fetch(
        f"segment_id={season}-{week}-1", lambda: fox_cfb_schedule(segment_id=f"{season}-{week}-1", **kwargs)
    )
    tally.finish()
    return [] if df is None else _project_fox(df)


def _fox_season_games(season: int, **kwargs: Any) -> list[dict[str, Any]]:
    # Fox's full season (regular weeks + conf championships + bowls + every CFP
    # round). Fox postseason matchups can be projections in the offseason -- those
    # simply fail to match and fall through as null Fox ids. fox_cfb_schedule raises
    # on one bad segment (a partial season must not look complete); that failure
    # surfaces here as CrosswalkSourceError, a 404 as no Fox games.
    tally = FetchTally("fox_cfb_schedule")
    df = tally.fetch(f"season={season}", lambda: fox_cfb_schedule(season, **kwargs))
    tally.finish()
    return [] if df is None else _project_fox(df)


def _yahoo_season_games(season: int, **kwargs: Any) -> list[dict[str, Any]]:
    # Yahoo scoreboard is per-week; loop the regular season + postseason weeks
    # (bowls/CFP run into the low 20s -- the national championship is ~week 21).
    # A 404 week is empty; any failed week raises CrosswalkSourceError. Skipping it
    # dropped that week's Yahoo ids and Yahoo-only rows, so two builds of the same
    # season differed (1,565 vs 1,608 rows on 2026-10-12). Dedup by game id.
    # A season where EVERY week is empty or 404 raises too: that is an outage,
    # not a schedule (the editorial retirement on 2026-11-20 answered 404 for
    # every week and published crosswalks with zero Yahoo ids).
    out: list[dict[str, Any]] = []
    seen: set[Any] = set()
    tally = FetchTally("yahoo_cfb_scoreboard", strict=True)

    def _fetch(week: int) -> list[dict[str, Any]]:
        return tally.fetch(f"season={season} week={week}", lambda: _yahoo_games(season, week, **kwargs)) or []

    # Fetch weeks concurrently; dedup sequentially (order preserved).
    for rows in _thread_map(_fetch, list(range(1, 24))):
        for row in rows:
            gid = row.get("game_id")
            if gid is not None and gid in seen:
                continue
            if gid is not None:
                seen.add(gid)
            out.append(row)
    tally.finish()
    if not out:
        raise CrosswalkSourceError(f"yahoo_cfb_scoreboard(season={season}): every week 1-23 was empty or 404")
    return out


def _odds_events(sport: str, **kwargs: Any) -> list[dict[str, Any]]:
    from sportsdataverse.odds import toa_sports_events

    out: list[dict[str, Any]] = []
    for r in _rows(toa_sports_events(sport=sport, **kwargs)):
        home = _pick(r, "home_team")
        away = _pick(r, "away_team")
        home_norm, away_norm = _norm_team(home), _norm_team(away)
        out.append(
            {
                "matchup_key": _matchup_key(home_norm, away_norm),
                "event_id": _pick(r, "id"),
                "commence_time": _pick(r, "commence_time"),
                "date": _iso_date(_pick(r, "commence_time")),
                "home_team": home,
                "away_team": away,
            }
        )
    return out


# https, like every other ESPN call this module reaches. A 403 from this host (it refuses some
# datacenter addresses) is retried on ESPN's other host by `dl_utils.download`, on either scheme.
_ESPN_ROSTER_URL = "https://site.api.espn.com/apis/site/v2/sports/football/college-football/teams/{team_id}/roster"


def _espn_roster(team_id: int | str, **kwargs: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    raw = _get(_ESPN_ROSTER_URL.format(team_id=team_id), **kwargs)
    for r in _rows(parse_team_roster(raw)):
        name = _pick(r, "full_name", "display_name")
        jersey = _pick(r, "jersey")
        out.append(
            {
                "person_key": _norm_person(name),
                "jersey_key": _norm_jersey(jersey),
                "athlete_id": _pick(r, "id", "athlete_id"),
                "name": name,
                "jersey": jersey,
                "position": _pick(r, "position_abbreviation", "position_name"),
            }
        )
    return out


def _fox_roster(team_id: int | str, **kwargs: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in _rows(fox_cfb_team_roster(team_id, **kwargs)):
        name = _pick(r, "player")
        jersey = _pick(r, "no_", "no.", "no", "number", "jersey")
        out.append(
            {
                "person_key": _norm_person(name),
                "jersey_key": _norm_jersey(jersey),
                "athlete_id": _pick(r, "athlete_id"),
                "name": name,
                "jersey": jersey,
                "position": _pick(r, "pos", "pos.", "position", "position_group"),
            }
        )
    return out


def _espn_team_name_keys(espn_team_id: int | str, **kwargs: Any) -> set[str]:
    """Normalized name keys for an ESPN team id (location + display + name).

    Used to find the ESPN team in Yahoo's team directory when the caller did not
    pass a Yahoo team id (Yahoo's full name, e.g. ``"Ohio State Buckeyes"``,
    matches the ESPN display name after :func:`_norm_team`). ESPN's default
    team directory is FBS only, so an FCS team is looked up in group 81.
    """
    target = str(espn_team_id)
    for groups in (None, 81):  # the default (FBS) directory, then FCS
        for r in _rows(espn_cfb_teams(groups=groups, **kwargs)):
            if str(_pick(r, "team_id")) == target:
                keys = {
                    _norm_team(_pick(r, k))
                    for k in ("team_location", "team_display_name", "team_name", "team_nickname")
                }
                return keys - {""}
    return set()


def _yahoo_team_id(espn_team_id: int | str, season: int, **kwargs: Any) -> str | None:
    """Yahoo's dotted team id (``ncaaf.t.<n>``) for an ESPN team, or ``None``."""
    keys = _espn_team_name_keys(espn_team_id, **kwargs)
    for t in _yahoo_team_dir(season, 1, **kwargs):
        if t["norm_key"] in keys:
            team_id = t["team_id"]
            return str(team_id) if team_id is not None else None
    return None


def _yahoo_roster(yahoo_team_id: str, **kwargs: Any) -> list[dict[str, Any]]:
    """Yahoo's current roster for one team (shangrila ``teamRoster``).

    ``teamRoster`` ignores any season and also lists the team's former players
    (``active: false``, ``lastYear`` before the current season), so only the
    ``active`` entries are kept.
    """
    raw = yahoo_team_roster(team_id=yahoo_team_id, return_parsed=False, **kwargs)
    teams = (raw.get("data") or {}).get("teams") if isinstance(raw, dict) else None
    out: list[dict[str, Any]] = []
    for p in ((teams or [{}])[0] or {}).get("roster") or []:
        if not p.get("active"):
            continue
        name = p.get("displayName")
        jersey = p.get("uniformNumber")
        out.append(
            {
                "person_key": _norm_person(name),
                "jersey_key": _norm_jersey(jersey),
                "athlete_id": p.get("playerId"),
                "name": name,
                "jersey": jersey,
                "position": ((p.get("positions") or [{}])[0] or {}).get("abbreviation"),
            }
        )
    return out


# ---------------------------------------------------------------------------
# Pure merge builders (no network) -> list[dict]
# ---------------------------------------------------------------------------


def _index_by(records: Sequence[Mapping[str, Any]], key: str) -> dict[str, Mapping[str, Any]]:
    """First-wins index of ``records`` by a non-empty string ``key`` field."""
    index: dict[str, Mapping[str, Any]] = {}
    for rec in records:
        value = rec.get(key)
        if value and value not in index:
            index[value] = rec
    return index


def _ambiguous_team_keys(*directories: Sequence[Mapping[str, Any]]) -> set[str]:
    """Do not join a short name that identifies multiple schools within any one feed."""
    ambiguous: set[str] = set()
    for directory in directories:
        ids: dict[str, set[str]] = {}
        for record in directory:
            key = record.get("norm_key")
            if key and record.get("team_id") is not None:
                ids.setdefault(key, set()).add(str(record["team_id"]))
        ambiguous.update(key for key, values in ids.items() if len(values) > 1)
    return ambiguous


def _merge_teams(
    espn: Sequence[Mapping[str, Any]],
    fox: Sequence[Mapping[str, Any]],
    yahoo: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Full-outer-join the three team directories on ``norm_key`` (pure)."""
    ambiguous = _ambiguous_team_keys(espn, fox, yahoo)
    fox_by = _index_by(fox, "norm_key")
    yahoo_by = _index_by(yahoo, "norm_key")
    espn_keys = {r["norm_key"] for r in espn if r.get("norm_key")}
    fox_keys = {r["norm_key"] for r in fox if r.get("norm_key")}

    def row(e: Mapping[str, Any] | None, f: Mapping[str, Any] | None, y: Mapping[str, Any] | None) -> dict[str, Any]:
        anchor = e or f or y or {}
        return {
            "norm_key": anchor.get("norm_key"),
            "espn_team_id": e.get("team_id") if e else None,
            "espn_team": e.get("name") if e else None,
            "espn_abbreviation": e.get("abbreviation") if e else None,
            "fox_team_id": f.get("team_id") if f else None,
            "fox_team": f.get("name") if f else None,
            "fox_abbreviation": f.get("abbreviation") if f else None,
            "yahoo_team_id": y.get("team_id") if y else None,
            "yahoo_team": y.get("name") if y else None,
            "yahoo_abbreviation": y.get("abbreviation") if y else None,
            "matched_sources": _matched_sources(
                [("espn", e is not None), ("fox", f is not None), ("yahoo", y is not None)]
            ),
        }

    out: list[dict[str, Any]] = []
    for e in espn:  # ESPN-anchored rows first
        key = e.get("norm_key")
        if key in ambiguous:
            out.append(row(e, None, None))
        else:
            out.append(row(e, fox_by.get(key) if key else None, yahoo_by.get(key) if key else None))
    for f in fox:  # Fox teams with no ESPN match
        key = f.get("norm_key")
        if key in ambiguous:
            out.append(row(None, f, None))
        elif key and key not in espn_keys:
            out.append(row(None, f, yahoo_by.get(key)))
    for y in yahoo:  # Yahoo teams with no ESPN or Fox match
        key = y.get("norm_key")
        if key in ambiguous or (key and key not in espn_keys and key not in fox_keys):
            out.append(row(None, None, y))
    return out


def _schedule_row(
    e: Mapping[str, Any] | None,
    f: Mapping[str, Any] | None,
    y: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """One ESPN/Fox/Yahoo schedule-crosswalk row from the matched game records."""
    anchor = e or y or f or {}
    return {
        "matchup_key": anchor.get("matchup_key"),
        "espn_game_id": e.get("game_id") if e else None,
        "fox_game_id": f.get("game_id") if f else None,
        "yahoo_game_id": y.get("game_id") if y else None,
        "yahoo_global_game_id": y.get("global_game_id") if y else None,
        "home_team": _pick(e or {}, "home_team") or _pick(f or {}, "home_team") or _pick(y or {}, "home_team"),
        "away_team": _pick(e or {}, "away_team") or _pick(f or {}, "away_team") or _pick(y or {}, "away_team"),
        "espn_date": e.get("date") if e else None,
        "fox_date": f.get("date") if f else None,
        "yahoo_date": y.get("date") if y else None,
        "matched_sources": _matched_sources(
            [("espn", e is not None), ("fox", f is not None), ("yahoo", y is not None)]
        ),
    }


def _merge_schedule(
    espn: Sequence[Mapping[str, Any]],
    fox: Sequence[Mapping[str, Any]],
    yahoo: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Join ESPN + Fox + Yahoo games on ``matchup_key``, anchored on ESPN (pure).

    For a single week: ESPN's slate is the spine; Fox and Yahoo games are mapped
    onto it by team matchup. Yahoo games with no ESPN match are appended (Yahoo's
    feed is week-scoped, so they are real same-week games). Fox games with no
    ESPN match are **not** appended — a Fox segment spans a whole phase, so a
    fox-only row would be a different week's game, not a gap in this one.
    """
    fox_by = _index_by(fox, "matchup_key")
    yahoo_by = _index_by(yahoo, "matchup_key")
    espn_keys = {r["matchup_key"] for r in espn if r.get("matchup_key")}

    out: list[dict[str, Any]] = []
    for e in espn:
        key = e.get("matchup_key")
        out.append(_schedule_row(e, fox_by.get(key) if key else None, yahoo_by.get(key) if key else None))
    for y in yahoo:  # same-week Yahoo games ESPN didn't list
        key = y.get("matchup_key")
        if key and key not in espn_keys:
            out.append(_schedule_row(None, fox_by.get(key) if key else None, y))
    if not espn:  # no ESPN anchor (Fox-only/Fox+Yahoo selection) -> surface Fox games too
        yahoo_keys = {r["matchup_key"] for r in yahoo if r.get("matchup_key")}
        for f in fox:
            key = f.get("matchup_key")
            if key and key not in yahoo_keys:
                out.append(_schedule_row(None, f, None))
    return out


def _date_dist(a: str | None, b: str | None) -> int:
    """Absolute day distance between two ISO ``YYYY-MM-DD`` dates (large if N/A)."""
    if not a or not b:
        return 10**6
    try:
        return abs((date.fromisoformat(a[:10]) - date.fromisoformat(b[:10])).days)
    except (ValueError, TypeError):
        return 10**6


def _index_multi(records: Sequence[Mapping[str, Any]], key: str) -> dict[str, list[Mapping[str, Any]]]:
    """Group records into ``{key: [records...]}`` (keeps rematches separable)."""
    index: dict[str, list[Mapping[str, Any]]] = {}
    for rec in records:
        value = rec.get(key)
        if value:
            index.setdefault(value, []).append(rec)
    return index


def _pick_match(candidates: list[Mapping[str, Any]], when: str | None) -> Mapping[str, Any] | None:
    """From same-matchup candidates, pick the one nearest ``when`` (date-aware).

    A team pair can meet more than once a season (regular game, conference
    championship, CFP rematch), so date disambiguates: an exact-date match wins,
    else the closest by date, else the only/first candidate.
    """
    if not candidates:
        return None
    if len(candidates) == 1:
        return candidates[0]
    exact = [c for c in candidates if c.get("date") == when]
    if exact:
        return exact[0]
    return min(candidates, key=lambda c: _date_dist(c.get("date"), when))


def _merge_schedule_full(
    espn: Sequence[Mapping[str, Any]],
    fox: Sequence[Mapping[str, Any]],
    yahoo: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Whole-season ESPN x Fox x Yahoo join, anchored on ESPN, matched by team +
    date (pure).

    Unlike the per-week merge, a matchup can recur across the season, so Fox and
    Yahoo are indexed as lists per ``matchup_key`` and the date-nearest game is
    chosen. Yahoo games ESPN never lists (e.g. non-FBS) are appended; Fox-only
    games are dropped. Missing matches fall through as null ids — the graceful
    degradation that lets regular season, conf championships, bowls, and CFP all
    flow through one call even when a provider lacks a game.
    """
    fox_idx = _index_multi(fox, "matchup_key")
    yahoo_idx = _index_multi(yahoo, "matchup_key")
    espn_keys = {r["matchup_key"] for r in espn if r.get("matchup_key")}

    out: list[dict[str, Any]] = []
    for e in espn:
        key, when = e.get("matchup_key"), e.get("date")
        f = _pick_match(fox_idx.get(key, []), when) if key else None
        y = _pick_match(yahoo_idx.get(key, []), when) if key else None
        out.append(_schedule_row(e, f, y))
    for y in yahoo:  # Yahoo games ESPN never listed (broader division coverage)
        key = y.get("matchup_key")
        if key and key not in espn_keys:
            f = _pick_match(fox_idx.get(key, []), y.get("date"))
            out.append(_schedule_row(None, f, y))
    if not espn:  # no ESPN anchor (Fox-only/Fox+Yahoo selection) -> surface Fox games too
        yahoo_keys = {r["matchup_key"] for r in yahoo if r.get("matchup_key")}
        for f in fox:
            key = f.get("matchup_key")
            if key and key not in yahoo_keys:
                out.append(_schedule_row(None, f, None))
    return out


def _merge_odds(
    events: Sequence[Mapping[str, Any]],
    games: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Join Odds API events to ESPN games on ``matchup_key`` (pure)."""
    games_by = _index_by(games, "matchup_key")
    out: list[dict[str, Any]] = []
    for ev in events:
        key = ev.get("matchup_key")
        g = games_by.get(key) if key else None
        out.append(
            {
                "matchup_key": key,
                "odds_event_id": ev.get("event_id"),
                "espn_game_id": g.get("game_id") if g else None,
                "home_team": ev.get("home_team"),
                "away_team": ev.get("away_team"),
                "commence_time": ev.get("commence_time"),
                "espn_date": g.get("date") if g else None,
                "matched_sources": _matched_sources([("odds", True), ("espn", g is not None)]),
            }
        )
    return out


def _merge_rosters(
    espn: Sequence[Mapping[str, Any]],
    fox: Sequence[Mapping[str, Any]],
    yahoo: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Full-outer-join ESPN + Fox + Yahoo rosters on normalized name (pure).

    ESPN and Fox match on ``person_key`` (normalized name). ``match_method``
    reflects the ESPN/Fox jersey agreement: ``name_jersey`` when both jerseys
    agree, ``name_jersey_conflict`` when they differ (review), ``name`` for a
    name-only match, ``unmatched`` otherwise. Yahoo then attaches to each
    ESPN/Fox row by :func:`_match_yahoo` (name + jersey, then a unique name).
    Players appearing on only one source surface with that source's columns and
    the rest null.
    """
    fox_by = _index_by(fox, "person_key")
    espn_keys = {r["person_key"] for r in espn if r.get("person_key")}

    def method(e: Mapping[str, Any] | None, f: Mapping[str, Any] | None) -> str:
        if e is None or f is None:
            return "unmatched"
        ej, fj = e.get("jersey_key"), f.get("jersey_key")
        if ej and fj and ej != fj:
            return "name_jersey_conflict"
        return "name_jersey" if ej and fj and ej == fj else "name"

    def row(
        e: Mapping[str, Any] | None,
        f: Mapping[str, Any] | None,
        y: Mapping[str, Any] | None,
    ) -> dict[str, Any]:
        anchor = e or f or y or {}
        return {
            "person_key": anchor.get("person_key"),
            "espn_athlete_id": e.get("athlete_id") if e else None,
            "fox_athlete_id": f.get("athlete_id") if f else None,
            "yahoo_athlete_id": y.get("athlete_id") if y else None,
            "name": (e or {}).get("name") or (f or {}).get("name") or (y or {}).get("name"),
            "espn_jersey": e.get("jersey") if e else None,
            "fox_jersey": f.get("jersey") if f else None,
            "espn_position": e.get("position") if e else None,
            "fox_position": f.get("position") if f else None,
            "yahoo_position": y.get("position") if y else None,
            "match_method": method(e, f),
            "matched_sources": _matched_sources(
                [("espn", e is not None), ("fox", f is not None), ("yahoo", y is not None)]
            ),
        }

    # Fox players ESPN didn't list
    fox_only = [f for f in fox if f.get("person_key") not in espn_keys]
    pairs: list[tuple[Mapping[str, Any] | None, Mapping[str, Any] | None]] = [
        (e, fox_by.get(e["person_key"]) if e.get("person_key") else None) for e in espn
    ]
    pairs += [(None, f) for f in fox_only]
    # An ESPN anchor without a jersey borrows its paired Fox player's jersey.
    anchors = [
        {**e, "jersey_key": f["jersey_key"]}
        if e and f and not e.get("jersey_key") and f.get("jersey_key")
        else (e or f or {})
        for e, f in pairs
    ]
    # Unmatched players still occupy a slot. Filtering anchors would shift every later ID.
    ys = _match_yahoo(anchors, yahoo)
    out = [row(e, f, y) for (e, f), y in zip(pairs, ys, strict=True)]
    matched = {id(y) for y in ys if y is not None}
    out += [row(None, None, y) for y in yahoo if id(y) not in matched]  # Yahoo players neither ESPN nor Fox listed
    return out


def _match_yahoo(
    anchors: Sequence[Mapping[str, Any]], yahoo: Sequence[Mapping[str, Any]]
) -> list[Mapping[str, Any] | None]:
    """Pair each ESPN/Fox anchor with at most one Yahoo player of the same team (pure).

    Pass 1 matches on name + jersey, pass 2 on name alone; each pass pairs a
    key only when exactly one player on *each* side carries it, so two
    same-named teammates never trade ids by roster order. Names go through
    :func:`normalize_name` (drops "Jr."/"III" suffixes, folds punctuation).
    """

    def nk(r: Mapping[str, Any]) -> str:
        key: str = normalize_name(r.get("person_key"))
        return key

    out: list[Mapping[str, Any] | None] = [None] * len(anchors)
    left_nj = Counter((nk(a), a.get("jersey_key") or "") for a in anchors)
    by_name_jersey: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for y in yahoo:
        if nk(y) and y.get("jersey_key"):
            by_name_jersey.setdefault((nk(y), y["jersey_key"]), []).append(y)
    for i, a in enumerate(anchors):
        key = (nk(a), a.get("jersey_key") or "")
        hits = by_name_jersey.get(key, [])
        if left_nj[key] == 1 and len(hits) == 1:
            out[i] = hits[0]
    left = Counter(nk(a) for a in anchors)
    right: dict[str, list[Mapping[str, Any]]] = {}
    for y in yahoo:
        right.setdefault(nk(y), []).append(y)
    for i, a in enumerate(anchors):
        k = nk(a)
        if out[i] is None and k and left[k] == 1 and len(right.get(k, [])) == 1:
            out[i] = right[k][0]
    return out


# ---------------------------------------------------------------------------
# Output schemas + materialization
# ---------------------------------------------------------------------------

_TEAMS_SCHEMA: dict[str, PolarsDataType] = {
    "norm_key": pl.Utf8,
    "espn_team_id": pl.Int64,
    "espn_team": pl.Utf8,
    "espn_abbreviation": pl.Utf8,
    "fox_team_id": pl.Utf8,
    "fox_team": pl.Utf8,
    "fox_abbreviation": pl.Utf8,
    "yahoo_team_id": pl.Utf8,
    "yahoo_team": pl.Utf8,
    "yahoo_abbreviation": pl.Utf8,
    "matched_sources": pl.Utf8,
}

_SCHEDULE_SCHEMA: dict[str, PolarsDataType] = {
    "matchup_key": pl.Utf8,
    "espn_game_id": pl.Int64,
    "fox_game_id": pl.Utf8,
    "yahoo_game_id": pl.Utf8,
    "yahoo_global_game_id": pl.Utf8,
    "home_team": pl.Utf8,
    "away_team": pl.Utf8,
    "espn_date": pl.Utf8,
    "fox_date": pl.Utf8,
    "yahoo_date": pl.Utf8,
    "matched_sources": pl.Utf8,
}

_ODDS_SCHEMA: dict[str, PolarsDataType] = {
    "matchup_key": pl.Utf8,
    "odds_event_id": pl.Utf8,
    "espn_game_id": pl.Int64,
    "home_team": pl.Utf8,
    "away_team": pl.Utf8,
    "commence_time": pl.Utf8,
    "espn_date": pl.Utf8,
    "matched_sources": pl.Utf8,
}

_ROSTER_SCHEMA: dict[str, PolarsDataType] = {
    "person_key": pl.Utf8,
    "espn_athlete_id": pl.Int64,
    "fox_athlete_id": pl.Utf8,
    "yahoo_athlete_id": pl.Utf8,
    "name": pl.Utf8,
    "espn_jersey": pl.Utf8,
    "fox_jersey": pl.Utf8,
    "espn_position": pl.Utf8,
    "fox_position": pl.Utf8,
    "yahoo_position": pl.Utf8,
    "match_method": pl.Utf8,
    "matched_sources": pl.Utf8,
}


def _materialize(
    rows: Sequence[Mapping[str, Any]],
    schema: Mapping[str, PolarsDataType],
    return_as_pandas: bool,
) -> DataFrameT:
    """Build a typed polars frame (pandas when requested) from merged rows.

    Values are coerced toward the declared dtype where it is loss-free (ids that
    arrive as ints/strings), and an explicit ``schema`` means even a zero-row
    result carries the documented column set.
    """
    int_cols = {name for name, dtype in schema.items() if dtype == pl.Int64}
    coerced: list[dict[str, Any]] = []
    for row in rows:
        rec = {col: row.get(col) for col in schema}
        for col in int_cols:
            rec[col] = _as_int(rec[col])
        coerced.append(rec)
    df = pl.DataFrame(coerced, schema=dict(schema), orient="row")
    if return_as_pandas:
        return df.to_pandas()
    return df


def _as_int(value: Any) -> int | None:
    """Best-effort int coercion for id columns; ``None`` on failure."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def cfb_teams_crosswalk(
    *,
    season: int | None = None,
    week: int = 1,
    providers: Sequence[str] | None = None,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> DataFrameT:
    """Build the ESPN x Fox x Yahoo CFB team-id crosswalk.

    Fetches the selected provider team directories, normalizes each team name to
    a shared key, and full-outer-joins them so every row carries each provider's
    id, name, and abbreviation (``None`` where a provider has no match). The
    ``matched_sources`` column records which providers contributed.

    Yahoo's directory covers every division it carries (FBS, FCS, D2, D3, NAIA,
    USCAA), and all of them are kept. Most lower-division teams have no ESPN
    match, so their ``espn_*`` columns are null. To keep FBS/FCS teams, join
    ``yahoo_cfb_teams()`` (``team_id`` to ``yahoo_team_id``) and filter
    ``division`` to ``"FBS"``/``"FCS"``; filter on ``espn_team_id`` only to keep
    ESPN-matched teams.

    Args:
        season: Season year sent to Yahoo's ``leagueTeams`` directory, which
            answers with the current directory for any season. Defaults to the
            most recent CFB season.
        week: Ignored; kept so existing calls still work. Defaults to ``1``.
        providers: Which sources to include — any of ``"espn"``, ``"fox"``,
            ``"yahoo"``. ``None`` (default) uses all three; pass a subset for a
            pairwise crosswalk (e.g. ``("espn", "fox")``) or a single source.
            Unselected providers are not fetched and surface as null columns.
        return_as_pandas: If ``True`` return a pandas DataFrame; otherwise
            polars.
        **kwargs: Forwarded to the underlying provider HTTP getters.

    Returns:
        A polars DataFrame (pandas when ``return_as_pandas=True``) with columns
        ``norm_key``, ``espn_team_id``, ``espn_team``, ``espn_abbreviation``,
        ``fox_team_id``, ``fox_team``, ``fox_abbreviation``, ``yahoo_team_id``,
        ``yahoo_team``, ``yahoo_abbreviation``, ``matched_sources``.

    Example:
        Translate an ESPN team id to its Fox + Yahoo ids::

            from sportsdataverse.cfb import cfb_teams_crosswalk
            xwalk = cfb_teams_crosswalk(season=2024)
            row = xwalk.filter(pl.col("espn_team_id") == 194)  # Ohio State

        Pairwise — just ESPN vs Fox::

            espn_fox = cfb_teams_crosswalk(providers=("espn", "fox"))

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB data
    """
    sel = _resolve_providers(providers, ("espn", "fox", "yahoo"))
    if season is None:
        season = most_recent_cfb_season()
    rows = _merge_teams(
        _espn_team_dir(**kwargs) if "espn" in sel else [],
        _fox_team_dir(**kwargs) if "fox" in sel else [],
        _yahoo_team_dir(season, week, **kwargs) if "yahoo" in sel else [],
    )
    return _materialize(rows, _TEAMS_SCHEMA, return_as_pandas)


def cfb_schedule_crosswalk(
    season: int,
    week: int | None = None,
    *,
    season_type: int = 2,
    providers: Sequence[str] | None = None,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> DataFrameT:
    """Build the ESPN x Fox x Yahoo CFB game-id crosswalk.

    Each ESPN game is keyed by its order-independent team matchup, and the Fox
    and Yahoo games are mapped onto it, so each row pairs the ESPN ``event`` id
    with the Fox Bifrost event id and the Yahoo dotted game id. Where a provider
    has no game, its columns are ``None`` and ``matched_sources`` records who
    contributed — so regular season, conference championships, bowls, and the
    CFP all flow through the same call, degrading gracefully when a source lacks
    a game.

    Two modes:

    * **Full season** (``week`` omitted): pulls every ESPN game (regular weeks +
      bowls + CFP), Fox's full season, and Yahoo's full season, and matches on
      team **+ date** (date disambiguates rematches — a regular-season game vs a
      conference-championship or CFP rematch of the same teams).
    * **Single week** (``week`` given): just that week's slate, matched on team.

    A provider with no game for a matchup (Fox's offseason-projected CFP games, a
    404 week) leaves that provider's columns null. A fetch that FAILED raises, so
    the same upstream data always builds the same rows.

    Args:
        season: Season year (e.g. ``2024``).
        week: Schedule week number for single-week mode; omit (``None``) for the
            whole season.
        season_type: ESPN season type for single-week mode — ``2`` regular,
            ``3`` post-season (``week=1`` bowls, ``week=999`` CFP). Ignored in
            full-season mode. Defaults to ``2``.
        providers: Which sources to include — any of ``"espn"``, ``"fox"``,
            ``"yahoo"``. ``None`` (default) uses all three; pass a subset for a
            pairwise crosswalk (e.g. ``("espn", "fox")``) or a single source.
            Unselected providers are not fetched and surface as null columns.
        return_as_pandas: If ``True`` return a pandas DataFrame; otherwise
            polars.
        **kwargs: Forwarded to the underlying provider HTTP getters.

    Returns:
        A polars DataFrame (pandas when ``return_as_pandas=True``) with columns
        ``matchup_key``, ``espn_game_id``, ``fox_game_id``, ``yahoo_game_id``,
        ``yahoo_global_game_id``, ``home_team``, ``away_team``, ``espn_date``,
        ``fox_date``, ``yahoo_date``, ``matched_sources``.
        ``yahoo_global_game_id`` is always null here: it came from Yahoo's editorial
        scoreboard, retired 2026-11-20, and shangrila has no counterpart. The published
        files (``load_cfb_schedule_crosswalk``) keep the values they had, because the data
        repo's build carries them across rebuilds.

    Raises:
        CrosswalkSourceError: Full-season mode, a provider fetch failed after its
            retries (a 404 is "no games", never a failure), or every Yahoo week
            came back empty or 404.

    Example:
        Crosswalk the whole season (regular + bowls + CFP)::

            from sportsdataverse.cfb import cfb_schedule_crosswalk
            full = cfb_schedule_crosswalk(2024)
            all_three = full.filter(pl.col("matched_sources") == "espn+fox+yahoo")

        Or just one week::

            wk5 = cfb_schedule_crosswalk(2024, 5)

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB schedules
    """
    sel = _resolve_providers(providers, ("espn", "fox", "yahoo"))
    if week is None:  # whole season: match by team + date
        rows = _merge_schedule_full(
            _espn_season_games(season, **kwargs) if "espn" in sel else [],
            _fox_season_games(season, **kwargs) if "fox" in sel else [],
            _yahoo_season_games(season, **kwargs) if "yahoo" in sel else [],
        )
    else:  # single week: match by team
        rows = _merge_schedule(
            _espn_games(season, week, season_type, **kwargs) if "espn" in sel else [],
            _fox_games(season, week, **kwargs) if "fox" in sel else [],
            # a 404 week is "no Yahoo games" (columns null); a failed fetch raises
            (
                FetchTally("yahoo_cfb_scoreboard", strict=True).fetch(
                    f"season={season} week={week}", lambda: _yahoo_games(season, week, **kwargs)
                )
                or []
            )
            if "yahoo" in sel
            else [],
        )
    return _materialize(rows, _SCHEDULE_SCHEMA, return_as_pandas)


def cfb_rosters_crosswalk(
    espn_team_id: int | str,
    fox_team_id: int | str,
    *,
    season: int | None = None,
    providers: Sequence[str] | None = None,
    yahoo_team_id: str | None = None,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> DataFrameT:
    """Build the ESPN x Fox x Yahoo player-id crosswalk for one team.

    Fetches the selected providers' players for the team, matches them on
    normalized name (with jersey as a confidence signal), and returns each
    player's ESPN, Fox, and Yahoo athlete ids side by side. Use
    :func:`cfb_teams_crosswalk` first to translate an ESPN team id into the
    matching Fox team id.

    The default is ``("espn", "fox")``. **Yahoo is opt-in** (pass
    ``providers=("espn", "fox", "yahoo")``): its leg is Yahoo's current roster
    (:func:`sportsdataverse.providers.yahoo.yahoo_team_roster`, active players only), and
    each Yahoo player attaches to the ESPN/Fox player with the same name and
    jersey, else the same name when that name is unique on the team. Pass
    ``yahoo_team_id`` (``yahoo_team_id`` of :func:`cfb_teams_crosswalk`) to skip
    the lookup of the Yahoo team in Yahoo's team directory; when no Yahoo team
    matches, the Yahoo columns are null and a warning is logged.

    Args:
        espn_team_id: ESPN team id (e.g. ``194`` for Ohio State).
        fox_team_id: Fox Bifrost team id (e.g. ``25`` for Ohio State).
        season: Season of Yahoo's team directory, used to find the Yahoo team
            when ``yahoo_team_id`` is not given. Defaults to the most recent CFB
            season. All three roster feeds return the current roster whatever
            the season.
        providers: Which sources to include — any of ``"espn"``, ``"fox"``,
            ``"yahoo"``. ``None`` (default) uses ``("espn", "fox")``; add
            ``"yahoo"`` explicitly for its leg, or pass a single source.
        yahoo_team_id: Yahoo dotted team id (e.g. ``"ncaaf.t.33"`` for Ohio
            State). Optional; looked up by team name when ``None``. Unused when
            Yahoo isn't selected.
        return_as_pandas: If ``True`` return a pandas DataFrame; otherwise
            polars.
        **kwargs: Forwarded to the underlying provider HTTP getters.

    Returns:
        A polars DataFrame (pandas when ``return_as_pandas=True``) with columns
        ``person_key``, ``espn_athlete_id``, ``fox_athlete_id``,
        ``yahoo_athlete_id``, ``name``, ``espn_jersey``, ``fox_jersey``,
        ``espn_position``, ``fox_position``, ``yahoo_position``,
        ``match_method``, ``matched_sources``. ``match_method`` reflects the
        ESPN/Fox jersey agreement: ``name_jersey`` (agree), ``name`` (name only),
        ``name_jersey_conflict`` (jerseys differ — review), or ``unmatched``.

    Example:
        Crosswalk Ohio State's roster across ESPN and Fox::

            from sportsdataverse.cfb import cfb_rosters_crosswalk
            xwalk = cfb_rosters_crosswalk(espn_team_id=194, fox_team_id=25)
            matched = xwalk.filter(pl.col("matched_sources") == "espn+fox")

        Add Yahoo's ids, with the Yahoo team id from the teams crosswalk::

            three = cfb_rosters_crosswalk(194, 25, providers=("espn", "fox", "yahoo"), yahoo_team_id="ncaaf.t.33")

        See Also:
            * `cfbfastR <https://cfbfastR.sportsdataverse.org>`_ -- R sister package for CFB rosters
    """
    # Yahoo is opt-in for rosters; default is ESPN + Fox.
    sel = _resolve_providers(providers or ("espn", "fox"), ("espn", "fox", "yahoo"))
    yahoo: list[dict[str, Any]] = []
    if "yahoo" in sel:
        if yahoo_team_id is None:
            yahoo_team_id = _yahoo_team_id(espn_team_id, season or most_recent_cfb_season(), **kwargs)
        if yahoo_team_id:
            yahoo = _yahoo_roster(yahoo_team_id, **kwargs)
        else:
            logger.warning(
                "cfb_rosters_crosswalk: no Yahoo team matches ESPN team %s; Yahoo columns null", espn_team_id
            )
    rows = _merge_rosters(
        _espn_roster(espn_team_id, **kwargs) if "espn" in sel else [],
        _fox_roster(fox_team_id, **kwargs) if "fox" in sel else [],
        yahoo,
    )
    return _materialize(rows, _ROSTER_SCHEMA, return_as_pandas)


def cfb_odds_events_crosswalk(
    season: int | None = None,
    week: int | None = None,
    *,
    sport: str = "americanfootball_ncaaf",
    api_key: str | None = None,
    season_type: int = 2,
    return_as_pandas: bool = False,
    **kwargs: Any,
) -> DataFrameT:
    """Match The Odds API CFB events to ESPN game ids.

    Pulls the upcoming/live events for ``sport`` from The Odds API and the ESPN
    scoreboard for ``(season, week)``, then joins them on the order-independent
    team matchup so each odds event id maps to its ESPN ``event`` id. Because
    The Odds API only lists near-term events, this is most useful for the
    current/upcoming week.

    Args:
        season: ESPN season year for the schedule side. Defaults to the most
            recent CFB season.
        week: ESPN schedule week. When ``None``, ESPN returns its default
            (current) slate.
        sport: The Odds API sport key. Defaults to ``"americanfootball_ncaaf"``.
        api_key: The Odds API key; falls back to the ``ODDS_API_KEY`` env var.
        season_type: ESPN season type (``2`` regular, ``3`` post-season).
            Defaults to ``2``.
        return_as_pandas: If ``True`` return a pandas DataFrame; otherwise
            polars.
        **kwargs: Forwarded to the underlying provider HTTP getters.

    Returns:
        A polars DataFrame (pandas when ``return_as_pandas=True``), one row per
        odds event, with columns ``matchup_key``, ``odds_event_id``,
        ``espn_game_id``, ``home_team``, ``away_team``, ``commence_time``,
        ``espn_date``, ``matched_sources``.

    Raises:
        NoDataError: The Odds API answered 404 (e.g. an unknown ``sport``).
        AssetFetchError: The Odds API answered any other non-2xx status (a
            rejected key, spent quota, a 5xx that outlived the retries) or a
            non-JSON body. Its error body used to be parsed as an event list.

    Example:
        Map Odds API events to ESPN game ids for week 5::

            from sportsdataverse.cfb import cfb_odds_events_crosswalk
            xwalk = cfb_odds_events_crosswalk(season=2024, week=5)
            matched = xwalk.filter(pl.col("espn_game_id").is_not_null())

        See Also:
            * `The Odds API <https://the-odds-api.com>`_ -- odds event source
    """
    if season is None:
        season = most_recent_cfb_season()
    rows = _merge_odds(
        _odds_events(sport, api_key=api_key, **kwargs),
        _espn_games(season, week, season_type, **kwargs),
    )
    return _materialize(rows, _ODDS_SCHEMA, return_as_pandas)
