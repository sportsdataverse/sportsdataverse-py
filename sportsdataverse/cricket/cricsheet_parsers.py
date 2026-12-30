"""Parsers for Cricsheet's match files and registers (``cricsheet_*``)."""

from __future__ import annotations

import warnings
from collections.abc import Callable, Iterable, Iterator
from itertools import islice
from typing import Any, TypeAlias

import pandas as pd
import polars as pl

from sportsdataverse import _codegen_runtime as _rt
from sportsdataverse._league_feeds import BOOL, DATE, INT, ITEMS_KEY, STR, STRS, at, table
from sportsdataverse.errors import SchemaDriftWarning

__all__ = [
    "parse_cricsheet_datasets",
    "parse_cricsheet_deliveries",
    "parse_cricsheet_innings",
    "parse_cricsheet_match_players",
    "parse_cricsheet_matches",
    "parse_cricsheet_people",
    "parse_cricsheet_people_names",
    "parse_cricsheet_venue_names",
    "parse_cricsheet_venues",
    "parse_cricsheet_wickets",
]

Frame: TypeAlias = "pl.DataFrame | pd.DataFrame"

#: Batters who leave without being out: no wicket falls.
_NOT_OUT = frozenset({"retired hurt", "retired not out"})
#: Dismissals that are not the bowler's.
_NOT_BOWLERS = _NOT_OUT | {"run out", "retired out", "obstructing the field", "timed out", "handled the ball"}
_CHUNK = 100_000
_InningsRows = Callable[[tuple[Any, ...], dict[str, str], dict[str, Any]], Iterator[tuple[Any, ...]]]


def _items(raw: Any) -> Iterator[dict[str, Any]]:
    rows = raw.get(ITEMS_KEY) if isinstance(raw, dict) else None
    return (r for r in rows if isinstance(r, dict)) if isinstance(rows, Iterable) else iter(())


def _matches(raw: Any) -> Iterator[tuple[int, dict[str, Any], dict[str, Any]]]:
    """Each match's id, info and match object. One without a number for an id, or without its info, is named in a warning."""
    unread: list[Any] = []
    for m in _items(raw):
        if isinstance(m.get("info"), dict) and str(m.get("match_id", "")).isdecimal():
            yield int(m["match_id"]), m["info"], m
        else:
            unread.append(m.get("match_id"))
    if unread:
        warnings.warn(
            f"{len(unread)} matches are not in the documented format and are left out, e.g. {unread[0]}",
            SchemaDriftWarning,
            stacklevel=4,
        )


def _frame(rows: Iterator[tuple[Any, ...]], schema: dict[str, Any], return_as_pandas: bool) -> Frame:
    """The rows as one frame, built a block at a time: a big set of matches has over a million deliveries."""
    blocks = [pl.DataFrame(schema=schema)]
    while block := list(islice(rows, _CHUNK)):
        blocks.append(pl.DataFrame(block, schema=schema, orient="row", strict=True))
    df = pl.concat(blocks)
    return _rt._pandas_ids(df) if return_as_pandas else df


def _other(teams: list[str], team: str | None) -> str | None:
    return next((t for t in teams if t != team), None) if team in teams else None


def _ids_of(path: str) -> Callable[[dict[str, Any]], list[Any]]:
    """The register ids of the people named at ``path``, in the same order."""

    def ids(m: dict[str, Any]) -> list[Any]:
        people = at(m, "info.registry.people") or {}
        return [people.get(name) for name in at(m, path) or []]

    return ids


def _venue_id(m: dict[str, Any]) -> str | None:
    return (at(m, "info.registry.venues") or {}).get(at(m, "info.venue"))


MATCHES = {
    "match_id": INT,
    "season": ("info.season", STR),
    "match_date": (lambda m: (at(m, "info.dates") or [None])[0], DATE),
    "last_date": (lambda m: (at(m, "info.dates") or [None])[-1], DATE),
    "days_played": (lambda m: len(at(m, "info.dates") or []), INT),
    "gender": ("info.gender", STR),
    "match_type": ("info.match_type", STR),
    "match_type_number": ("info.match_type_number", INT),
    "team_type": ("info.team_type", STR),
    "event": ("info.event.name", STR),
    "event_match_number": ("info.event.match_number", INT),
    "event_stage": ("info.event.stage", STR),
    "event_group": ("info.event.group", STR),
    "event_sub_name": ("info.event.sub_name", STR),
    "team_1": (lambda m: (at(m, "info.teams") or [None])[0], STR),
    "team_2": (lambda m: (at(m, "info.teams") or [None])[-1], STR),
    "venue_id": (_venue_id, STR),
    "venue": ("info.venue", STR),
    "city": ("info.city", STR),
    "overs": ("info.overs", INT),
    "balls_per_over": ("info.balls_per_over", INT),
    "toss_winner": ("info.toss.winner", STR),
    "toss_decision": ("info.toss.decision", STR),
    "toss_uncontested": (lambda m: bool(at(m, "info.toss.uncontested")), BOOL),
    "winner": ("info.outcome.winner", STR),
    "result": ("info.outcome.result", STR),
    "win_by_runs": ("info.outcome.by.runs", INT),
    "win_by_wickets": ("info.outcome.by.wickets", INT),
    "win_by_innings": ("info.outcome.by.innings", INT),
    "method": ("info.outcome.method", STR),
    "eliminator": ("info.outcome.eliminator", STR),
    "bowl_out_winner": ("info.outcome.bowl_out", STR),
    "player_of_match": ("info.player_of_match", STRS),
    "player_of_match_ids": (_ids_of("info.player_of_match"), STRS),
    "umpires": ("info.officials.umpires", STRS),
    "umpire_ids": (_ids_of("info.officials.umpires"), STRS),
    "tv_umpires": ("info.officials.tv_umpires", STRS),
    "reserve_umpires": ("info.officials.reserve_umpires", STRS),
    "match_referees": ("info.officials.match_referees", STRS),
    "revision": ("meta.revision", INT),
}

DATASETS = {
    "dataset": STR,
    "name": STR,
    "group": STR,
    "matches": INT,
    "matches_female": ("female", INT),
    "matches_male": ("male", INT),
    "matches_withheld": ("withheld", INT),
}

_CRICINFO = {"cricinfo_id": ("key_cricinfo", INT), "cricinfo_id_2": ("key_cricinfo_2", INT)}
PEOPLE = {
    "person_id": ("identifier", STR),
    "name": STR,
    "unique_name": STR,
    **_CRICINFO,
    "cricinfo_id_3": ("key_cricinfo_3", INT),
    **{
        f"{site}_id{n}": (f"key_{site}{n}", STR)
        for site, n in (
            ("bcci", ""),
            ("bcci", "_2"),
            ("bigbash", ""),
            ("cricbuzz", ""),
            ("cricheroes", ""),
            ("crichq", ""),
            ("cricingif", ""),
            ("cricketarchive", ""),
            ("cricketarchive", "_2"),
            ("cricketworld", ""),
            ("nvplay", ""),
            ("nvplay", "_2"),
            ("opta", ""),
            ("opta", "_2"),
            ("pulse", ""),
            ("pulse", "_2"),
        )
    },
}
PEOPLE_NAMES = {"person_id": ("identifier", STR), "name": STR}
VENUES = {"venue_id": ("identifier", STR), "name": STR, "unique_name": STR, **_CRICINFO}
VENUE_NAMES = {"venue_id": ("identifier", STR), "name": STR}

_KEYS = {"match_id": INT, "innings": INT, "batting_team": STR, "bowling_team": STR, "super_over": BOOL}
_EXTRAS = ("wides", "noballs", "byes", "legbyes", "penalty")
INNINGS = {
    **_KEYS,
    "runs": INT,
    "wickets": INT,
    "balls": INT,
    "deliveries": INT,
    "runs_batter": INT,
    "runs_extras": INT,
    **dict.fromkeys(_EXTRAS, INT),
    "penalty_runs_before": INT,
    "penalty_runs_after": INT,
    "target_runs": INT,
    "target_overs": STR,
    "declared": BOOL,
    "forfeited": BOOL,
    "absent_hurt": STRS,
}
DELIVERIES = {
    **_KEYS,
    "over": INT,
    "delivery": INT,
    "ball": STR,
    **{f"{role}{part}": STR for role in ("batter", "non_striker", "bowler") for part in ("", "_id")},
    "runs_batter": INT,
    "runs_extras": INT,
    "runs_total": INT,
    "non_boundary": BOOL,
    **dict.fromkeys(_EXTRAS, INT),
    "is_legal": BOOL,
    "powerplay": STR,
    "wickets": INT,
    "review_by": STR,
    "review_batter": STR,
    "review_decision": STR,
    "review_umpires_call": BOOL,
    "innings_balls": INT,
    "innings_runs": INT,
    "innings_wickets": INT,
}
WICKETS = {
    **_KEYS,
    "over": INT,
    "delivery": INT,
    "ball": STR,
    "player_out": STR,
    "player_out_id": STR,
    "kind": STR,
    "is_wicket": BOOL,
    "bowler": STR,
    "bowler_id": STR,
    "bowler_credited": BOOL,
    "fielders": STRS,
    "fielder_ids": STRS,
    "substitute_fielder": BOOL,
}
MATCH_PLAYERS = {"match_id": INT, "team": STR, "opponent": STR, "player_id": STR, "player": STR}


def _innings(raw: Any, rows: _InningsRows) -> Iterator[tuple[Any, ...]]:
    """``rows`` of every innings, given its key columns, the match's name-to-id map and the innings.

    An innings that is not in the documented format is left out whole, and a warning names its match.
    """
    broken: list[int] = []
    for match_id, info, m in _matches(raw):
        people = at(info, "registry.people") or {}
        teams = info.get("teams") or []
        for number, inn in enumerate(m.get("innings") or [], start=1):
            try:
                team = inn.get("team")
                key = (match_id, number, team, _other(teams, team), bool(inn.get("super_over")))
                found = list(rows(key, people, inn))
            except (KeyError, TypeError, ValueError, AttributeError):
                broken.append(match_id)
                continue
            yield from found
    if broken:
        warnings.warn(
            f"{len(broken)} innings are not in the documented format and are left out, e.g. in match {broken[0]}",
            SchemaDriftWarning,
            stacklevel=4,
        )


def _balls(inn: dict[str, Any]) -> Iterator[tuple[int, int, dict[str, Any]]]:
    """Each delivery with its over (from 0) and its place in the over (from 1)."""
    for over in inn.get("overs") or []:
        for place, d in enumerate(over["deliveries"], start=1):
            # Preserve the positions of the remaining deliveries if a feed
            # contains a null placeholder rather than discarding the innings.
            if d is not None:
                yield over["over"], place, d


def _legal(extras: dict[str, int]) -> bool:
    return "wides" not in extras and "noballs" not in extras


def _fallen(d: dict[str, Any]) -> int:
    return sum(w["kind"] not in _NOT_OUT for w in d.get("wickets") or ())


def _innings_rows(key: tuple[Any, ...], _people: dict[str, str], inn: dict[str, Any]) -> Iterator[tuple[Any, ...]]:
    extras = dict.fromkeys(_EXTRAS, 0)
    batter = extra = wickets = legal = count = 0
    for _, _, d in _balls(inn):
        got = d.get("extras") or {}
        for kind, runs in got.items():
            extras[kind] += runs
        batter += d["runs"]["batter"]
        extra += d["runs"]["extras"]
        wickets += _fallen(d)
        legal += _legal(got)
        count += 1
    penalty, target = inn.get("penalty_runs") or {}, inn.get("target") or {}
    pre, post = penalty.get("pre", 0), penalty.get("post", 0)
    overs = target.get("overs")
    total = batter + extra + pre + post
    yield (
        *key,
        *(total, wickets, legal, count, batter, extra, *extras.values(), pre, post),
        *(target.get("runs"), None if overs is None else str(overs)),
        *(bool(inn.get("declared")), bool(inn.get("forfeited")), inn.get("absent_hurt") or []),
    )


def _delivery_rows(key: tuple[Any, ...], people: dict[str, str], inn: dict[str, Any]) -> Iterator[tuple[Any, ...]]:
    # A powerplay is a span of balls ("0.1" to "5.6"), compared as (over, ball).
    spans = [(_ball(p["from"]), _ball(p["to"]), p["type"]) for p in inn.get("powerplays") or []]
    balls = wickets = 0
    runs = (inn.get("penalty_runs") or {}).get("pre", 0)
    for over, place, d in _balls(inn):
        extras, scored, review = d.get("extras") or {}, d["runs"], d.get("review") or {}
        now = _ball(d["actual_delivery"])
        out = _fallen(d)
        legal = _legal(extras)
        balls += legal
        runs += scored["total"]
        wickets += out
        names = (d["batter"], d["non_striker"], d["bowler"])
        yield (
            *key,
            *(over, place, d["actual_delivery"]),
            *(x for name in names for x in (name, people.get(name))),
            *(scored["batter"], scored["extras"], scored["total"], bool(scored.get("non_boundary"))),
            *(extras.get(k, 0) for k in _EXTRAS),
            *(legal, next((kind for a, b, kind in spans if a <= now <= b), None), out),
            *(review.get("by"), review.get("batter"), review.get("decision")),
            bool(review.get("umpires_call")) if review else None,
            *(balls, runs, wickets),
        )


def _ball(label: Any) -> tuple[int, int]:
    over, _, ball = str(label).partition(".")
    return int(over), int(ball or 0)


def _wicket_rows(key: tuple[Any, ...], people: dict[str, str], inn: dict[str, Any]) -> Iterator[tuple[Any, ...]]:
    for over, place, d in _balls(inn):
        for w in d.get("wickets") or ():
            kind, bowler = w["kind"], d["bowler"]
            fielders = w.get("fielders") or []
            named = [f["name"] for f in fielders if f.get("name")]
            yield (
                *key,
                *(over, place, d["actual_delivery"]),
                *(w["player_out"], people.get(w["player_out"]), kind, kind not in _NOT_OUT),
                *(bowler, people.get(bowler), kind not in _NOT_BOWLERS),
                *(named, [people.get(n) for n in named], any(f.get("substitute") for f in fielders)),
            )


def _player_rows(raw: Any) -> Iterator[tuple[Any, ...]]:
    for match_id, info, _ in _matches(raw):
        people, teams = at(info, "registry.people") or {}, info.get("teams") or []
        for team, players in (info.get("players") or {}).items():
            for name in players:
                yield match_id, team, _other(teams, team), people.get(name), name


def parse_cricsheet_datasets(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per set of matches Cricsheet offers: by match type, competition, event, year, country or team.

    Args:
        raw: What ``cricsheet_datasets()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_datasets
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_datasets

            df = parse_cricsheet_datasets(cricsheet_datasets(return_parsed=False))
            print(df.shape)
    """
    return table(_items(raw), DATASETS, return_as_pandas)


def parse_cricsheet_matches(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per match: teams, venue, toss, result and officials.

    Args:
        raw: What ``cricsheet_matches()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_matches
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_matches

            df = parse_cricsheet_matches(cricsheet_matches(dataset="mlc", return_parsed=False))
            print(df.shape)
    """
    return table((m for _, _, m in _matches(raw)), MATCHES, return_as_pandas)


def parse_cricsheet_match_players(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per player named in a match, replacements included.

    Args:
        raw: What ``cricsheet_match_players()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_match_players
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_match_players

            df = parse_cricsheet_match_players(cricsheet_match_players(dataset="mlc", return_parsed=False))
            print(df.shape)
    """
    return _frame(_player_rows(raw), MATCH_PLAYERS, return_as_pandas)


def parse_cricsheet_innings(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per innings, super overs included: its total, wickets, balls, extras and target.

    Args:
        raw: What ``cricsheet_innings()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_innings
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_innings

            df = parse_cricsheet_innings(cricsheet_innings(dataset="mlc", return_parsed=False))
            print(df.shape)
    """
    return _frame(_innings(raw, _innings_rows), INNINGS, return_as_pandas)


def parse_cricsheet_deliveries(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per delivery bowled, with the innings' score after it.

    Args:
        raw: What ``cricsheet_deliveries()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_deliveries
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_deliveries

            df = parse_cricsheet_deliveries(cricsheet_deliveries(dataset="mlc", match_id=1528590, return_parsed=False))
            print(df.shape)
    """
    return _frame(_innings(raw, _delivery_rows), DELIVERIES, return_as_pandas)


def parse_cricsheet_wickets(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per batter who was out or retired.

    Args:
        raw: What ``cricsheet_wickets()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_wickets
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_wickets

            df = parse_cricsheet_wickets(cricsheet_wickets(dataset="mlc", return_parsed=False))
            print(df.shape)
    """
    return _frame(_innings(raw, _wicket_rows), WICKETS, return_as_pandas)


def parse_cricsheet_people(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per person in the register, with their ids on other sites.

    Args:
        raw: What ``cricsheet_people()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_people
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_people

            df = parse_cricsheet_people(cricsheet_people(return_parsed=False))
            print(df.shape)
    """
    return table(_items(raw), PEOPLE, return_as_pandas)


def parse_cricsheet_people_names(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per other name a person in the register appears under.

    Args:
        raw: What ``cricsheet_people_names()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_people_names
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_people_names

            df = parse_cricsheet_people_names(cricsheet_people_names(return_parsed=False))
            print(df.shape)
    """
    return table(_items(raw), PEOPLE_NAMES, return_as_pandas)


def parse_cricsheet_venues(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per venue in the register, with its Cricinfo ids.

    Args:
        raw: What ``cricsheet_venues()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_venues
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_venues

            df = parse_cricsheet_venues(cricsheet_venues(return_parsed=False))
            print(df.shape)
    """
    return table(_items(raw), VENUES, return_as_pandas)


def parse_cricsheet_venue_names(raw: Any, *, return_as_pandas: bool = False) -> Frame:
    """One row per other name a venue in the register has gone by.

    Args:
        raw: What ``cricsheet_venue_names()`` answers with ``return_parsed=False``.

    Returns:
        A DataFrame, with no rows where the answer holds none.

    Example:
        Quick start::

            from sportsdataverse.cricket import cricsheet_venue_names
            from sportsdataverse.cricket.cricsheet_parsers import parse_cricsheet_venue_names

            df = parse_cricsheet_venue_names(cricsheet_venue_names(return_parsed=False))
            print(df.shape)
    """
    return table(_items(raw), VENUE_NAMES, return_as_pandas)
