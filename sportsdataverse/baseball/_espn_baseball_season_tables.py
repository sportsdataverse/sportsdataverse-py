"""Season, team, ranking, roster and player tables for ESPN baseball.

Polars ports of baseballr's season-level ``espn_mlb_*`` functions and their
``espn_college_baseball_*`` twins: rankings, leaders, team season profile, statistics, records and
rosters, depth charts, futures, coaches, free agents, the athlete index, a player's event log and
contract, and the draft status. The fetch and the R-compatible coercions live in
:mod:`sportsdataverse.baseball._espn_baseball_parsed`; a parser here takes the decoded payload and
returns a frame, zero rows with its schema when the payload has nothing to say.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from typing import Any

import polars as pl

from sportsdataverse.baseball._espn_baseball_game_tables import _objects, _text, _to_float
from sportsdataverse.baseball._espn_baseball_parsed import (
    LEAGUE_SLUGS,
    _arr,
    _bool,
    _empty,
    _flatten_records,
    _frame,
    _janitor_names,
    _json_column,
    _obj,
    _to_int,
    _with_schema,
)

__all__: list[str] = []

_S, _I, _I64, _F, _B = pl.String(), pl.Int32(), pl.Int64(), pl.Float64(), pl.Boolean()


# --------------------------------------------------------------------------------------------------
# ESPN's links
# --------------------------------------------------------------------------------------------------


def _ref(value: Any) -> str | None:
    """The ``$ref`` link of an ESPN Core v2 reference object."""
    ref = _obj(value).get("$ref")
    return ref if isinstance(ref, str) else None


def _ref_id(ref: str | None, resource: str) -> int | None:
    """The id after ``/<resource>/`` in an ESPN link (``.../teams/10?lang=en`` -> 10)."""
    match = re.search(rf"/{resource}/(\d+)(?:[/?#]|$)", ref) if ref else None
    return int(match.group(1)) if match else None


def _link(value: Any, resource: str) -> tuple[int | None, str | None]:
    """The id and the link of an ESPN reference object."""
    ref = _ref(value)
    return _ref_id(ref, resource), ref


def _rows(rows: list[dict[str, Any]], schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    return _frame(rows, schema) if rows else _empty(schema)


# --------------------------------------------------------------------------------------------------
# rankings
# --------------------------------------------------------------------------------------------------

SEASON_RANKINGS_SCHEMA: dict[str, pl.DataType] = {"league": _S, "season": _I, "ranking_id": _I64, "ref": _S}
SEASON_RANKING_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "ranking_id": _I64,
    "name": _S,
    "short_name": _S,
    "type": _S,
    "season_type": _I,
    "week": _I,
    "ref": _S,
}
WEEK_RANKINGS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "season_type": _I,
    "week": _I,
    "ranking_id": _I64,
    "ref": _S,
}
WEEK_RANKING_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "season_type": _I,
    "week": _I,
    "ranking_id": _I64,
    "name": _S,
    "short_name": _S,
    "type": _S,
    "headline": _S,
    "date": _S,
    "current": _I,
    "previous": _I,
    "points": _F,
    "first_place_votes": _I,
    "trend": _S,
    "record_summary": _S,
    "team_id": _I64,
    "team_ref": _S,
    "last_updated": _S,
}


def season_rankings(payload: Mapping[str, Any], league: str, season: int | str) -> pl.DataFrame:
    """One row per ranking ESPN keeps for the season (a list of links)."""
    keys = {"league": LEAGUE_SLUGS[league], "season": _to_int(season)}
    links = [_link(item, "rankings") for item in _arr(payload.get("items"))]
    return _rows([{**keys, "ranking_id": rid, "ref": ref} for rid, ref in links if ref], SEASON_RANKINGS_SCHEMA)


def season_ranking(payload: Mapping[str, Any], league: str, season: int | str, ranking_id: int | str) -> pl.DataFrame:
    """One row per weekly edition of one ranking, its season type and week read from the link."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "season": _to_int(season),
        "ranking_id": _to_int(ranking_id),
        "name": _text(payload.get("name")),
        "short_name": _text(payload.get("shortName")),
        "type": _text(payload.get("type")),
    }
    refs = [ref for ref in map(_ref, _arr(payload.get("rankings"))) if ref]
    rows = [{**keys, "season_type": _ref_id(ref, "types"), "week": _ref_id(ref, "weeks"), "ref": ref} for ref in refs]
    return _rows(rows, SEASON_RANKING_SCHEMA)


def week_rankings(
    payload: Mapping[str, Any], league: str, season: int | str, season_type: int | str, week: int | str
) -> pl.DataFrame:
    """One row per ranking ESPN keeps for the week (a list of links)."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "season": _to_int(season),
        "season_type": _to_int(season_type),
        "week": _to_int(week),
    }
    links = [_link(item, "rankings") for item in _arr(payload.get("items"))]
    return _rows([{**keys, "ranking_id": rid, "ref": ref} for rid, ref in links if ref], WEEK_RANKINGS_SCHEMA)


def week_ranking(
    payload: Mapping[str, Any],
    league: str,
    season: int | str,
    season_type: int | str,
    week: int | str,
    ranking_id: int | str,
) -> pl.DataFrame:
    """One row per ranked team in one weekly edition of a ranking."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "season": _to_int(season),
        "season_type": _to_int(season_type),
        "week": _to_int(week),
        "ranking_id": _to_int(ranking_id),
        "name": _text(payload.get("name")),
        "short_name": _text(payload.get("shortName")),
        "type": _text(payload.get("type")),
        "headline": _text(payload.get("headline")),
        "date": _text(payload.get("date")),
    }
    rows = []
    for rank in _objects(payload.get("ranks")):
        team_id, team_ref = _link(rank.get("team"), "teams")
        rows.append(
            {
                **keys,
                "current": _to_int(rank.get("current")),
                "previous": _to_int(rank.get("previous")),
                "points": _to_float(rank.get("points")),
                "first_place_votes": _to_int(rank.get("firstPlaceVotes")),
                "trend": _text(rank.get("trend")),
                "record_summary": _text(_obj(rank.get("record")).get("summary")),
                "team_id": team_id,
                "team_ref": team_ref,
                "last_updated": _text(rank.get("lastUpdated")),
            }
        )
    return _rows(rows, WEEK_RANKING_SCHEMA)


# --------------------------------------------------------------------------------------------------
# league: leaders, futures, draft status, coaches, free agents, athlete index
# --------------------------------------------------------------------------------------------------

SEASON_LEADERS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "season_type": _I,
    "category_name": _S,
    "category_display": _S,
    "category_short": _S,
    "category_abbrev": _S,
    "rank": _I,
    "athlete_id": _I64,
    "team_id": _I64,
    "display_value": _S,
    "value": _F,
    "rel": _S,
    "athlete_ref": _S,
    "team_ref": _S,
}
FUTURES_SCHEMA: dict[str, pl.DataType] = {
    "season": _I,
    "league": _S,
    "market_id": _I64,
    "market_name": _S,
    "market_type": _S,
    "market_display": _S,
    "provider_id": _I64,
    "provider_name": _S,
    "team_id": _I64,
    "odds_value": _S,
    "team_ref": _S,
}
DRAFT_STATUS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "round": _I,
    "type_id": _I64,
    "type_name": _S,
    "type_state": _S,
    "description": _S,
}
COACHES_SCHEMA: dict[str, pl.DataType] = {
    "coach_id": _I64,
    "first_name": _S,
    "last_name": _S,
    "full_name": _S,
    "experience": _I,
    "team_id": _I64,
}
FREEAGENTS_SCHEMA: dict[str, pl.DataType] = {
    "season": _I,
    "athlete_id": _I64,
    "athlete_name": _S,
    "position": _S,
    "prior_team_id": _I64,
    "status": _S,
    "signed_team_id": _I64,
    "signed_date": _S,
    "contract_value": _F,
    "contract_term_years": _I,
}
ATHLETES_INDEX_SCHEMA: dict[str, pl.DataType] = {
    "athlete_id": _I64,
    "full_name": _S,
    "jersey": _S,
    "position": _S,
    "team_id": _I64,
    "headshot": _S,
    "status": _S,
    "link": _S,
    "ref_url": _S,
}


def season_leaders(payload: Mapping[str, Any], league: str, season: int | str, season_type: int | str) -> pl.DataFrame:
    """One row per leader per category, in ESPN's order."""
    keys = {"league": LEAGUE_SLUGS[league], "season": _to_int(season), "season_type": _to_int(season_type)}
    rows = []
    for category in _objects(payload.get("categories")):
        head = {
            **keys,
            "category_name": _text(category.get("name")),
            "category_display": _text(category.get("displayName")),
            "category_short": _text(category.get("shortDisplayName")),
            "category_abbrev": _text(category.get("abbreviation")),
        }
        for rank, leader in enumerate(_objects(category.get("leaders")), start=1):
            athlete_id, athlete_ref = _link(leader.get("athlete"), "athletes")
            team_id, team_ref = _link(leader.get("team"), "teams")
            rel = [str(part) for part in _arr(leader.get("rel"))]
            rows.append(
                {
                    **head,
                    "rank": rank,
                    "athlete_id": athlete_id,
                    "team_id": team_id,
                    "display_value": _text(leader.get("displayValue")),
                    "value": _to_float(leader.get("value")),
                    "rel": ",".join(rel) if rel else None,
                    "athlete_ref": athlete_ref,
                    "team_ref": team_ref,
                }
            )
    return _rows(rows, SEASON_LEADERS_SCHEMA)


def futures(payload: Mapping[str, Any], league: str, season: int | str) -> pl.DataFrame:
    """One row per futures market, sportsbook and team."""
    rows = []
    for market in _objects(payload.get("items")):
        for offer in _objects(market.get("futures")):
            provider = _obj(offer.get("provider"))
            for book in _objects(offer.get("books")):
                team_id, team_ref = _link(book.get("team"), "teams")
                rows.append(
                    {
                        "season": _to_int(season),
                        "league": LEAGUE_SLUGS[league],
                        "market_id": _to_int(market.get("id")),
                        "market_name": _text(market.get("name")),
                        "market_type": _text(market.get("type")),
                        "market_display": _text(market.get("displayName")),
                        "provider_id": _to_int(provider.get("id")),
                        "provider_name": _text(provider.get("name")),
                        "team_id": team_id,
                        "odds_value": _text(book.get("value")),
                        "team_ref": team_ref,
                    }
                )
    return _rows(rows, FUTURES_SCHEMA)


def draft_status(payload: Mapping[str, Any], league: str, season: int | str) -> pl.DataFrame:
    """One row: the draft's current round and state."""
    kind = _obj(payload.get("type"))
    if not kind and payload.get("round") is None:
        return _empty(DRAFT_STATUS_SCHEMA)
    row = {
        "league": LEAGUE_SLUGS[league],
        "season": _to_int(season),
        "round": _to_int(payload.get("round")),
        "type_id": _to_int(kind.get("id")),
        "type_name": _text(kind.get("name")),
        "type_state": _text(kind.get("state")),
        "description": _text(kind.get("description")),
    }
    return _frame([row], DRAFT_STATUS_SCHEMA)


def item_ids(items: Iterable[Any], resource: str) -> list[int]:
    """The ids an ESPN list of links names, in its order."""
    ids = (_ref_id(_ref(item), resource) for item in items)
    return [found for found in ids if found is not None]


def coaches(records: Iterable[tuple[int, Mapping[str, Any] | None]]) -> pl.DataFrame:
    """One row per ``(coach id, ESPN's record)``; a coach whose record failed keeps the id alone."""
    rows = []
    for coach_id, record in records:
        coach = _obj(record)
        first, last = _text(coach.get("firstName")), _text(coach.get("lastName"))
        rows.append(
            {
                "coach_id": coach_id,
                "first_name": first,
                "last_name": last,
                "full_name": " ".join(part for part in (first, last) if part) or None,
                "experience": _to_int(coach.get("experience")),
                "team_id": _ref_id(_ref(coach.get("team")), "teams"),
            }
        )
    return _rows(rows, COACHES_SCHEMA)


def freeagents(season: int | str, records: Iterable[tuple[int, Mapping[str, Any] | None]]) -> pl.DataFrame:
    """One row per ``(free agent id, ESPN's record)``; a failed record keeps the id alone."""
    rows = []
    for agent_id, record in records:
        agent = _obj(record)
        contract = _obj(agent.get("contract"))
        rows.append(
            {
                "season": _to_int(season),
                "athlete_id": _ref_id(_ref(agent.get("athlete")), "athletes") or agent_id,
                "athlete_name": None,
                "position": None,
                "prior_team_id": _ref_id(_ref(agent.get("previousTeam")), "teams"),
                "status": _text(_obj(agent.get("type")).get("name")),
                "signed_team_id": _ref_id(_ref(agent.get("signingTeam")), "teams"),
                "signed_date": None,
                "contract_value": _to_float(contract.get("salary")),
                "contract_term_years": _to_int(contract.get("yearsRemaining")),
            }
        )
    return _rows(rows, FREEAGENTS_SCHEMA)


def athletes_index(items: Iterable[Any]) -> pl.DataFrame:
    """One row per athlete in ESPN's season index (a list of links, or records where ESPN inlines them)."""
    rows = []
    for athlete in _objects(list(items)):
        ref = _ref(athlete)
        links = _objects(athlete.get("links"))
        rows.append(
            {
                "athlete_id": _to_int(athlete.get("id")) or _ref_id(ref, "athletes"),
                "full_name": _text(athlete.get("fullName")),
                "jersey": _text(athlete.get("jersey")),
                "position": _text(_obj(athlete.get("position")).get("abbreviation")),
                "team_id": _to_int(_obj(athlete.get("team")).get("id")) or _ref_id(_ref(athlete.get("team")), "teams"),
                "headshot": _text(_obj(athlete.get("headshot")).get("href")),
                "status": _text(_obj(athlete.get("status")).get("type")),
                "link": _text(links[0].get("href")) if links else ref,
                "ref_url": ref,
            }
        )
    return _rows(rows, ATHLETES_INDEX_SCHEMA)


# --------------------------------------------------------------------------------------------------
# player: event log, contract
# --------------------------------------------------------------------------------------------------

EVENTLOG_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "athlete_id": _I64,
    "season": _I,
    "event_id": _I64,
    "team_id": _I64,
    "played": _B,
    "event_ref": _S,
    "competition_ref": _S,
}
CONTRACT_SCHEMA: dict[str, pl.DataType] = {
    "athlete_id": _I64,
    "season": _I,
    "bird_status": _I,
    "salary": _F,
    "salary_remaining": _F,
    "years_remaining": _I,
    "incoming_trade_value": _F,
    "outgoing_trade_value": _F,
    "option_type": _I,
    "minimum_salary_exception": _B,
    "trade_restriction": _B,
    "unsigned_foreign_pick": _B,
    "active": _B,
    "base_year_compensation_active": _B,
    "poison_pill_provision_active": _B,
    "trade_kicker_active": _B,
    "trade_kicker_percentage": _F,
    "trade_kicker_value": _F,
    "trade_kicker_trade_value": _F,
    "season_ref": _S,
    "team_ref": _S,
    "team_id": _I64,
    "league": _S,
    "bonus": _F,
    "signed_through": _I,
}


def player_eventlog(payload: Mapping[str, Any], league: str, athlete_id: int | str, season: int | str) -> pl.DataFrame:
    """One row per game of the player's team, with whether the player played."""
    keys = {"league": LEAGUE_SLUGS[league], "athlete_id": _to_int(athlete_id), "season": _to_int(season)}
    source = _ref(payload)
    for resource, key in (("seasons", "season"), ("athletes", "athlete_id")):
        actual = _ref_id(source, resource)
        if actual is not None and actual != keys[key]:
            raise ValueError(f"ESPN event log has a conflicting {key}")
    rows = []
    for item in _objects(_obj(payload.get("events")).get("items")):
        event_id, event_ref = _link(item.get("event"), "events")
        competition_ref = _ref(item.get("competition"))
        parent = _ref_id(competition_ref, "events")
        if event_id is not None and parent is not None and parent != event_id:
            raise ValueError("ESPN competition belongs to a different event")
        rows.append(
            {
                **keys,
                "event_id": event_id if event_id is not None else parent,
                "team_id": _to_int(item.get("teamId")),
                "played": item.get("played") is True,
                "event_ref": event_ref,
                "competition_ref": competition_ref,
            }
        )
    return _rows(rows, EVENTLOG_SCHEMA)


def player_contract(payload: Mapping[str, Any], league: str, athlete_id: int | str, season: int | str) -> pl.DataFrame:
    """One row: the player's contract for the season."""
    if not payload:
        return _empty(CONTRACT_SCHEMA)
    kicker = _obj(payload.get("tradeKicker"))
    team_id, team_ref = _link(payload.get("team"), "teams")
    row = {
        "athlete_id": _to_int(athlete_id),
        "season": _to_int(season),
        "bird_status": _to_int(payload.get("birdStatus")),
        "salary": _to_float(payload.get("salary")),
        "salary_remaining": _to_float(payload.get("salaryRemaining")),
        "years_remaining": _to_int(payload.get("yearsRemaining")),
        "incoming_trade_value": _to_float(payload.get("incomingTradeValue")),
        "outgoing_trade_value": _to_float(payload.get("outgoingTradeValue")),
        "option_type": _to_int(payload.get("optionType")),
        "minimum_salary_exception": _bool(payload.get("minimumSalaryException")),
        "trade_restriction": _bool(payload.get("tradeRestriction")),
        "unsigned_foreign_pick": _bool(payload.get("unsignedForeignPick")),
        "active": _bool(payload.get("active")),
        "base_year_compensation_active": _bool(_obj(payload.get("baseYearCompensation")).get("active")),
        "poison_pill_provision_active": _bool(_obj(payload.get("poisonPillProvision")).get("active")),
        "trade_kicker_active": _bool(kicker.get("active")),
        "trade_kicker_percentage": _to_float(kicker.get("percentage")),
        "trade_kicker_value": _to_float(kicker.get("value")),
        "trade_kicker_trade_value": _to_float(kicker.get("tradeValue")),
        "season_ref": _ref(payload.get("season")),
        "team_ref": team_ref,
        "team_id": team_id,
        "league": LEAGUE_SLUGS[league],
        "bonus": _to_float(payload.get("bonus")),
        "signed_through": _to_int(payload.get("signedThrough")),
    }
    return _frame([row], CONTRACT_SCHEMA)


# --------------------------------------------------------------------------------------------------
# team: depth chart, roster, statistics, record, profile
# --------------------------------------------------------------------------------------------------

DEPTHCHART_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "team_id": _I64,
    "season": _I,
    "depthchart_id": _I64,
    "depthchart_name": _S,
    "position": _S,
    "rank": _I,
    "athlete_id": _I64,
    "athlete_ref": _S,
    "position_ref": _S,
}
SEASON_ROSTER_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "team_id": _I64,
    "season": _I,
    "athlete_id": _I64,
    "ref": _S,
}
SEASON_STATISTICS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "season": _I,
    "season_type": _I,
    "team_id": _I64,
    "category_name": _S,
    "category_display": _S,
    "stat_name": _S,
    "stat_abbrev": _S,
    "stat_display": _S,
    "value": _F,
    "display_value": _S,
    "rank": _I,
    "rank_display_value": _S,
}
RECORD_DETAIL_SCHEMA: dict[str, pl.DataType] = {
    "league": _S,
    "team_id": _I64,
    "season": _I,
    "season_type": _I,
    "record_id": _I64,
    "record_name": _S,
    "record_abbrev": _S,
    "record_display": _S,
    "record_type": _S,
    "record_summary": _S,
    "stat_name": _S,
    "stat_abbrev": _S,
    "stat_display": _S,
    "value": _F,
    "stat_display_value": _S,
}

#: Season profile column -> the key of ESPN's team resource it comes from.
_PROFILE_FIELDS: dict[str, tuple[str, pl.DataType]] = {
    "id": ("id", _I64),
    "guid": ("guid", _S),
    "uid": ("uid", _S),
    "slug": ("slug", _S),
    "location": ("location", _S),
    "name": ("name", _S),
    "nickname": ("nickname", _S),
    "abbreviation": ("abbreviation", _S),
    "display_name": ("displayName", _S),
    "short_display_name": ("shortDisplayName", _S),
    "color": ("color", _S),
    "alternate_color": ("alternateColor", _S),
    "is_active": ("isActive", _B),
    "is_all_star": ("isAllStar", _B),
}
#: The team's linked resources, in baseballr's order; each is a ``<name>_ref`` column.
_PROFILE_REFS = (
    "record",
    "venue",
    "groups",
    "ranks",
    "statistics",
    "leaders",
    "injuries",
    "notes",
    "againstTheSpreadRecords",
    "awards",
    "franchise",
    "depthCharts",
    "events",
    "transactions",
    "coaches",
    "athletes",
    "oddsRecords",
    "college",
)
_PROFILE_REF_COLUMNS = dict(zip(_janitor_names(f"{key}_ref" for key in _PROFILE_REFS), _PROFILE_REFS, strict=True))
SEASON_PROFILE_SCHEMA: dict[str, pl.DataType] = {
    **{column: dtype for column, (_, dtype) in _PROFILE_FIELDS.items()},
    "season": _I,
    "logo": _S,
    "logo_dark": _S,
    **dict.fromkeys(_PROFILE_REF_COLUMNS, _S),
}


def team_depthchart(payload: Mapping[str, Any], league: str, team_id: int | str, season: int | str) -> pl.DataFrame:
    """One row per player per position in the team's depth charts."""
    rows = []
    for chart in _objects(payload.get("items")):
        for position, slot in _obj(chart.get("positions")).items():
            for entry in _objects(_obj(slot).get("athletes")):
                athlete_id, athlete_ref = _link(entry.get("athlete"), "athletes")
                rows.append(
                    {
                        "league": LEAGUE_SLUGS[league],
                        "team_id": _to_int(team_id),
                        "season": _to_int(season),
                        "depthchart_id": _to_int(chart.get("id")),
                        "depthchart_name": _text(chart.get("name")),
                        "position": position,
                        "rank": _to_int(entry.get("rank")),
                        "athlete_id": athlete_id,
                        "athlete_ref": athlete_ref,
                        "position_ref": _ref(_obj(slot).get("position")),
                    }
                )
    return _rows(rows, DEPTHCHART_SCHEMA)


def team_season_roster(items: Iterable[Any], league: str, team_id: int | str, season: int | str) -> pl.DataFrame:
    """One row per athlete ESPN lists for the team in the season (a list of links)."""
    keys = {"league": LEAGUE_SLUGS[league], "team_id": _to_int(team_id), "season": _to_int(season)}
    links = [_link(item, "athletes") for item in items]
    return _rows([{**keys, "athlete_id": aid, "ref": ref} for aid, ref in links if ref], SEASON_ROSTER_SCHEMA)


def _categories(payload: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return _objects(_obj(payload.get("splits")).get("categories"))


def team_season_statistics(
    payload: Mapping[str, Any], league: str, team_id: int | str, season: int | str, season_type: int | str
) -> pl.DataFrame:
    """One row per team statistic, with the team's league rank where ESPN gives one."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "season": _to_int(season),
        "season_type": _to_int(season_type),
        "team_id": _to_int(team_id),
    }
    rows = [
        {
            **keys,
            "category_name": _text(category.get("name")),
            "category_display": _text(category.get("displayName")),
            "stat_name": _text(stat.get("name")),
            "stat_abbrev": _text(stat.get("abbreviation")),
            "stat_display": _text(stat.get("displayName")),
            "value": _to_float(stat.get("value")),
            "display_value": _text(stat.get("displayValue")),
            "rank": _to_int(stat.get("rank")),
            "rank_display_value": _text(stat.get("rankDisplayValue")),
        }
        for category in _categories(payload)
        for stat in _objects(category.get("stats"))
    ]
    return _rows(rows, SEASON_STATISTICS_SCHEMA)


def team_record_detail(
    payload: Mapping[str, Any],
    league: str,
    team_id: int | str,
    season: int | str,
    record_id: int | str,
    season_type: int | str,
) -> pl.DataFrame:
    """One row per statistic of one of the team's records."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "team_id": _to_int(team_id),
        "season": _to_int(season),
        "season_type": _to_int(season_type),
        "record_id": _to_int(record_id),
        "record_name": _text(payload.get("name")),
        "record_abbrev": _text(payload.get("abbreviation")),
        "record_display": _text(payload.get("displayName")),
        "record_type": _text(payload.get("type")),
        "record_summary": _text(payload.get("summary")),
    }
    rows = [
        {
            **keys,
            "stat_name": _text(stat.get("name")),
            "stat_abbrev": _text(stat.get("abbreviation")),
            "stat_display": _text(stat.get("displayName")),
            "value": _to_float(stat.get("value")),
            "stat_display_value": _text(stat.get("displayValue")),
        }
        for stat in _objects(payload.get("stats"))
    ]
    return _rows(rows, RECORD_DETAIL_SCHEMA)


def _logo_hrefs(team: Mapping[str, Any]) -> list[str | None]:
    return [_text(logo.get("href")) for logo in _objects(team.get("logos"))]


def _logos(team: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """The team's logo and dark-background logo: the first two ESPN lists."""
    first, second, *_ = [*_logo_hrefs(team), None, None]
    return first, second


def team_season_profile(payload: Mapping[str, Any], season: int | str) -> pl.DataFrame:
    """One row: the team as ESPN describes it for the season, with the links to its other resources."""
    if payload.get("id") is None:
        return _empty(SEASON_PROFILE_SCHEMA)
    logo, logo_dark = _logos(payload)
    row = {
        **{column: payload.get(key) for column, (key, _) in _PROFILE_FIELDS.items()},
        "id": _to_int(payload.get("id")),
        "season": _to_int(season),
        "logo": logo,
        "logo_dark": logo_dark,
        **{column: _ref(payload.get(key)) for column, key in _PROFILE_REF_COLUMNS.items()},
    }
    return _frame([row], SEASON_PROFILE_SCHEMA)


# --------------------------------------------------------------------------------------------------
# team: season totals in one row, current roster, college directory
# --------------------------------------------------------------------------------------------------

#: The documented team columns; one ``<category>_<stat>`` column (``Float64``) per ESPN statistic
#: follows them.
TEAM_STATS_SCHEMA: dict[str, pl.DataType] = {
    "team_id": _I64,
    "team_guid": _S,
    "team_uid": _S,
    "team_sdr": _S,
    "team_slug": _S,
    "team_location": _S,
    "team_name": _S,
    "team_abbreviation": _S,
    "team_display_name": _S,
    "team_short_display_name": _S,
    "team_color": _S,
    "team_alternate_color": _S,
    "team_is_active": _B,
    "is_all_star": _B,
    "logo_href": _S,
    "logo_dark_href": _S,
}

_ROSTER_GROUP_SCHEMA: dict[str, pl.DataType] = {
    "group_id": _I64,
    "group_is_conference": _B,
    "parent_group_id": _I64,
    "conference_id": _I64,
}
_ROSTER_TEAM_SCHEMA: dict[str, pl.DataType] = {
    "team_abbreviation": _S,
    "team_alternate_color": _S,
    "team_color": _S,
    "team_display_name": _S,
    "franchise_abbreviation": _S,
    "franchise_color": _S,
    "franchise_display_name": _S,
    "franchise_id": _I64,
    "franchise_is_active": _B,
    "franchise_location": _S,
    "franchise_name": _S,
    "franchise_short_display_name": _S,
    "franchise_slug": _S,
    "franchise_uid": _S,
    "franchise_venue_address_city": _S,
    "franchise_venue_address_state": _S,
    "franchise_venue_address_zip_code": _S,
    "franchise_venue_full_name": _S,
    "franchise_venue_grass": _B,
    "franchise_venue_id": _I64,
    "franchise_venue_images_alt": _S,
    "franchise_venue_images_height": _I,
    "franchise_venue_images_href": _S,
    "franchise_venue_images_rel": pl.List(pl.String()),
    "franchise_venue_images_width": _I,
    "franchise_venue_indoor": _B,
    "franchise_venue_short_name": _S,
    "team_id": _I64,
    "team_is_active": _B,
    "team_location": _S,
    "team_name": _S,
    "team_short_name": _S,
    "team_slug": _S,
    "team_uid": _S,
    "logo": _S,
    "logo_dark": _S,
}
#: The documented current-roster columns; an ``athlete_*`` column ESPN adds follows them as sent.
CURRENT_ROSTER_SCHEMA: dict[str, pl.DataType] = {
    **_ROSTER_TEAM_SCHEMA,
    **_ROSTER_GROUP_SCHEMA,
    "athlete_active": _B,
    "athlete_age": _I,
    "athlete_date_of_birth": _S,
    "athlete_display_height": _S,
    "athlete_display_name": _S,
    "athlete_display_weight": _S,
    "athlete_first_name": _S,
    "athlete_full_name": _S,
    "athlete_guid": _S,
    "athlete_headshot": _S,
    "athlete_height": _F,
    "athlete_id": _I64,
    "athlete_jersey": _S,
    "athlete_last_name": _S,
    "athlete_linked": _B,
    "athlete_short_name": _S,
    "athlete_slug": _S,
    "athlete_uid": _S,
    "athlete_weight": _F,
    "athlete_birth_place_city": _S,
    "athlete_birth_place_country": _S,
    "athlete_position_abbreviation": _S,
    "athlete_position_display_name": _S,
    "athlete_position_id": _I64,
    "athlete_position_leaf": _B,
    "athlete_position_name": _S,
    "athlete_status_abbreviation": _S,
    "athlete_status_id": _I64,
    "athlete_status_name": _S,
    "athlete_status_type": _S,
}
#: The documented college team columns; ESPN's further logos are ``logos_href_3``, ... after them.
TEAMS_SCHEMA: dict[str, pl.DataType] = {
    "abbreviation": _S,
    "color": _S,
    "display_name": _S,
    "team_id": _I64,
    "team": _S,
    "logo": _S,
    "logo_dark": _S,
    "mascot": _S,
    "nickname": _S,
    "short_name": _S,
}

#: Team-stats column -> the key of ESPN's team resource it comes from.
_TEAM_STATS_FIELDS = {
    "team_id": "id",
    "team_guid": "guid",
    "team_uid": "uid",
    "team_sdr": "alternateIds",
    "team_slug": "slug",
    "team_location": "location",
    "team_name": "name",
    "team_abbreviation": "abbreviation",
    "team_display_name": "displayName",
    "team_short_display_name": "shortDisplayName",
    "team_color": "color",
    "team_alternate_color": "alternateColor",
    "team_is_active": "isActive",
    "is_all_star": "isAllStar",
}
#: Current-roster column -> the path of ESPN's team object it comes from (``images``: the first one).
_ROSTER_TEAM_FIELDS = {
    "team_abbreviation": "abbreviation",
    "team_alternate_color": "alternateColor",
    "team_color": "color",
    "team_display_name": "displayName",
    "franchise_abbreviation": "franchise.abbreviation",
    "franchise_color": "franchise.color",
    "franchise_display_name": "franchise.displayName",
    "franchise_id": "franchise.id",
    "franchise_is_active": "franchise.isActive",
    "franchise_location": "franchise.location",
    "franchise_name": "franchise.name",
    "franchise_short_display_name": "franchise.shortDisplayName",
    "franchise_slug": "franchise.slug",
    "franchise_uid": "franchise.uid",
    "franchise_venue_address_city": "franchise.venue.address.city",
    "franchise_venue_address_state": "franchise.venue.address.state",
    "franchise_venue_address_zip_code": "franchise.venue.address.zipCode",
    "franchise_venue_full_name": "franchise.venue.fullName",
    "franchise_venue_grass": "franchise.venue.grass",
    "franchise_venue_id": "franchise.venue.id",
    "franchise_venue_images_alt": "franchise.venue.images.alt",
    "franchise_venue_images_height": "franchise.venue.images.height",
    "franchise_venue_images_href": "franchise.venue.images.href",
    "franchise_venue_images_rel": "franchise.venue.images.rel",
    "franchise_venue_images_width": "franchise.venue.images.width",
    "franchise_venue_indoor": "franchise.venue.indoor",
    "franchise_venue_short_name": "franchise.venue.shortName",
    "team_id": "id",
    "team_is_active": "isActive",
    "team_location": "location",
    "team_name": "name",
    "team_short_name": "shortDisplayName",
    "team_slug": "slug",
    "team_uid": "uid",
}
#: Parts of an athlete the current roster leaves out.
_ATHLETE_DROPS = frozenset({"links", "injuries", "teams"})
_ATHLETE_COLUMN_DROPS = frozenset(
    f"{image}.{part}" for image in ("headshot", "flag") for part in ("width", "height", "alt", "rel")
)


def _at(record: Mapping[str, Any], path: str) -> Any:
    """The value at a dotted path; an array on the way stands for its first object."""
    value: Any = record
    for key in path.split("."):
        if isinstance(value, list):
            value = value[0] if value else None
        value = _obj(value).get(key)
    return value


def _typed(value: Any, dtype: pl.DataType) -> Any:
    """One JSON scalar as ``dtype`` wants it: an integer column takes ESPN's text ids."""
    return _to_int(value) if dtype in (_I, _I64) else value


def team_stats(payload: Mapping[str, Any], team: Mapping[str, Any]) -> pl.DataFrame:
    """One row: the team, then one ``<category>_<stat>`` column per season statistic.

    A statistic ESPN lists twice in a category keeps its first value.
    """
    totals: dict[str, float | None] = {}
    for category in _categories(payload):
        for stat in _objects(category.get("stats")):
            totals.setdefault(f"{category.get('name')}_{stat.get('name')}", _to_float(stat.get("value")))
    if not totals:
        return _empty(TEAM_STATS_SCHEMA)
    logo, logo_dark = _logos(team)
    row = {
        **{column: team.get(key) for column, key in _TEAM_STATS_FIELDS.items()},
        "team_id": _to_int(team.get("id")),
        "team_sdr": _obj(team.get("alternateIds")).get("sdr"),
        "logo_href": logo,
        "logo_dark_href": logo_dark,
    }
    return _frame([row | totals], {**TEAM_STATS_SCHEMA, **dict.fromkeys(totals, _F)})


def team_current_roster(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per player on the team's current roster, with the team, its park and its group."""
    team = _obj(payload.get("team"))
    athletes = [
        {key: value for key, value in athlete.items() if key not in _ATHLETE_DROPS}
        for athlete in _objects(team.get("athletes"))
    ]
    if not athletes:
        return _empty(CURRENT_ROSTER_SCHEMA)
    group = _obj(team.get("groups"))
    logo, logo_dark = _logos(team)
    head = {
        **{c: _typed(_at(team, path), _ROSTER_TEAM_SCHEMA[c]) for c, path in _ROSTER_TEAM_FIELDS.items()},
        "logo": logo,
        "logo_dark": logo_dark,
        "group_id": _to_int(group.get("id")),
        "group_is_conference": group.get("isConference"),
        "parent_group_id": _to_int(_obj(group.get("parent")).get("id")),
        "conference_id": _to_int(group.get("id")),
    }
    names, cells = _flatten_records(athletes)
    kept = [name for name in names if name not in _ATHLETE_COLUMN_DROPS]
    columns = _janitor_names(f"athlete_{name}" for name in kept)
    players = pl.DataFrame(
        [
            _json_column(name, [cell[name] for cell in cells]).alias(column)
            for name, column in zip(kept, columns, strict=True)
        ]
    )
    # ESPN sends the headshot as a link for one team and as an object for another.
    players = players.rename({"athlete_headshot_href": "athlete_headshot"}, strict=False)
    documented = [column for column in CURRENT_ROSTER_SCHEMA if column.startswith("athlete_")]
    players = players.with_columns(
        pl.lit(None, dtype=CURRENT_ROSTER_SCHEMA[column]).alias(column)
        for column in documented
        if column not in players.columns
        # a yes/no column that also holds something else can't be read as one
        or (CURRENT_ROSTER_SCHEMA[column] == _B and players[column].dtype != _B)
    )
    extra = [column for column in players.columns if column not in CURRENT_ROSTER_SCHEMA]
    fixed = {c: d for c, d in CURRENT_ROSTER_SCHEMA.items() if c in head}
    frame = _frame([head] * len(athletes), fixed).hstack(players.select(documented + extra))
    return _with_schema(frame, CURRENT_ROSTER_SCHEMA)


def teams(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per team in ESPN's directory, in its order."""
    rows = []
    for sport in _objects(payload.get("sports")):
        for league in _objects(sport.get("leagues")):
            for entry in _objects(league.get("teams")):
                team = _obj(entry.get("team"))
                logo, logo_dark, *more = [*_logo_hrefs(team), None, None]
                rows.append(
                    {
                        "abbreviation": team.get("abbreviation"),
                        "color": team.get("color"),
                        "display_name": team.get("displayName"),
                        "team_id": _to_int(team.get("id")),
                        "team": team.get("location"),
                        "logo": logo,
                        "logo_dark": logo_dark,
                        **{f"logos_href_{n}": href for n, href in enumerate(more, start=3) if href},
                        "mascot": team.get("name"),
                        "nickname": team.get("nickname"),
                        "short_name": team.get("shortDisplayName"),
                    }
                )
    if not rows:
        return _empty(TEAMS_SCHEMA)
    count = max(sum(key.startswith("logos_href_") for key in row) for row in rows)
    columns = list(TEAMS_SCHEMA)
    at = columns.index("mascot")
    order = [*columns[:at], *(f"logos_href_{n}" for n in range(3, 3 + count)), *columns[at:]]
    return _frame(rows, TEAMS_SCHEMA, order)
