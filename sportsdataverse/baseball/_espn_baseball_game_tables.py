"""Win probability, betting, game detail and Core v2 event tables for ESPN baseball.

Polars ports of baseballr's ``espn_mlb_wp()``, ``espn_mlb_betting()``, ``espn_mlb_game_info()``,
``espn_mlb_game_probables()``, ``espn_mlb_team_odds_records()`` and the ``*_game_player_box()``,
``*_game_team_score()``, ``*_game_team_records()`` and ``*_game_team_roster_entry()`` pairs. The
fetch and the R-compatible coercions live in :mod:`sportsdataverse.baseball._espn_baseball_parsed`;
a parser here takes the decoded payload and returns a frame, zero rows with its schema when the
payload has nothing to say.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import polars as pl

from sportsdataverse.baseball._espn_baseball_parsed import (
    LEAGUE_SLUGS,
    PBP_SCHEMA,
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
_LIST = pl.List(pl.String())


def _to_float(value: Any) -> float | None:
    """R ``suppressWarnings(as.numeric(x))`` of one JSON scalar; None for anything not a finite number."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def _text(value: Any) -> str | None:
    """A JSON scalar ESPN sends as text; None when the key is missing."""
    return None if value is None else str(value)


def _objects(value: Any) -> list[Mapping[str, Any]]:
    """The JSON objects of an array (an absent array, or another kind of entry, is skipped)."""
    return [item for item in _arr(value) if isinstance(item, Mapping)]


def _flatten_twice(records: list[Mapping[str, Any]]) -> tuple[list[str], list[dict[str, Any]]]:
    """:func:`_flatten_records` with the columns in the order they first hold a value, row by row.

    baseballr writes the flattened table back to JSON, which leaves out an empty cell unless its
    column holds arrays, and reads it again (``toJSON() |> fromJSON(flatten = TRUE)``); a column with
    no value at all is gone.
    """
    names, rows = _flatten_records(records)
    arrays = {name for name in names if any(isinstance(row[name], list) for row in rows)}
    order = dict.fromkeys(name for row in rows for name in names if row[name] is not None or name in arrays)
    return list(order), rows


def _game_id(payload: Mapping[str, Any]) -> int | None:
    return _to_int(_obj(payload.get("header")).get("id"))


# --------------------------------------------------------------------------------------------------
# win probability
# --------------------------------------------------------------------------------------------------

_WP_HEAD: dict[str, pl.DataType] = {
    "game_id": _I64, "play_id": _I64, "home_win_percentage": _F, "away_win_percentage": _F,
    "tie_percentage": _F,
}  # fmt: skip
_WP_PLAY = (
    "sequence_number", "text", "away_score", "home_score", "scoring_play", "score_value", "wallclock",
    "at_bat_id", "summary_type", "outs", "participants", "bat_order", "at_bat_pitch_number",
    "pitch_velocity", "trajectory", "alternative_play", "type_id", "type_text", "type_type",
    "type_alternative_text", "type_abbreviation", "period_type", "period_number",
    "period_display_value", "team_id", "pitch_count_balls", "pitch_count_strikes",
    "result_count_balls", "result_count_strikes", "bats_type", "bats_abbreviation",
    "bats_display_value", "pitch_coordinate_x", "pitch_coordinate_y", "pitch_type_id",
    "pitch_type_text", "pitch_type_abbreviation", "hit_coordinate_x", "hit_coordinate_y",
    "alternative_type_id", "alternative_type_text", "alternative_type_abbreviation",
    "alternative_type_alternative_text", "alternative_type_type", "on_first_athlete_id",
    "on_second_athlete_id", "on_third_athlete_id",
)  # fmt: skip
#: The documented win-probability columns. The play fields are flattened as ESPN sends them, so a
#: game can lack some of these or carry others; a zero-row frame has exactly these.
WP_SCHEMA: dict[str, pl.DataType] = {
    **_WP_HEAD,
    **{col: _LIST if col == "participants" else PBP_SCHEMA[col] for col in _WP_PLAY},
}


def win_probability(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per ``winprobability`` entry, with the play it follows joined on (``espn_mlb_wp``)."""
    entries = _objects(payload.get("winprobability"))
    if not entries:
        return _empty(WP_SCHEMA)
    names, plays = _flatten_twice(_objects(payload.get("plays")))
    # An unkeyed WP entry must never inherit the last unkeyed play's
    # inning or score. Conflicting play IDs are equally unsafe to join.
    by_id: dict[int, dict[str, Any]] = {}
    for play in plays:
        key = _to_int(play.get("id"))
        if key is not None:
            if key in by_id and by_id[key] != play:
                by_id[key] = {}
            else:
                by_id[key] = play
    play_ids = [_to_int(entry.get("playId")) for entry in entries]
    joined = [by_id.get(play_id, {}) if play_id is not None else {} for play_id in play_ids]
    home = [_to_float(entry.get("homeWinPercentage")) for entry in entries]
    tie = [_to_float(entry.get("tiePercentage")) for entry in entries]
    columns = [
        pl.Series("game_id", [_game_id(payload)] * len(entries), dtype=pl.Int64),
        pl.Series("play_id", play_ids, dtype=pl.Int64),
        pl.Series("home_win_percentage", home, dtype=pl.Float64),
        pl.Series(
            "away_win_percentage",
            [1 - h - t if h is not None and t is not None else None for h, t in zip(home, tie, strict=True)],
            dtype=pl.Float64,
        ),
        pl.Series("tie_percentage", tie, dtype=pl.Float64),
        *(_json_column(name, [play.get(name) for play in joined]) for name in names if name != "id"),
    ]
    clean = _janitor_names([column.name for column in columns])
    frame = pl.DataFrame([column.alias(name) for column, name in zip(columns, clean, strict=True)])
    return _with_schema(frame, WP_SCHEMA)


# --------------------------------------------------------------------------------------------------
# betting
# --------------------------------------------------------------------------------------------------

_SIDE_ODDS: dict[str, pl.DataType] = {
    "win_percentage": _F, "favorite": _B, "underdog": _B, "money_line": _I, "spread_odds": _F,
    "team_id": _I64, "average_score": _F, "favorite_at_open": _B, "team_ref": _S,
    "spread_record_wins": _I, "spread_record_losses": _I, "spread_record_pushes": _I,
    "spread_record_summary": _S,
    **{
        f"spread_record_as_{role}_{col}": dtype
        for role in ("favorite", "underdog")
        for col, dtype in (("wins", _I), ("losses", _I), ("pushes", _I), ("summary", _S))
    },
}  # fmt: skip
#: The documented ``pickcenter`` columns. Which of them a game carries depends on its sportsbook
#: (a 2023 game's from a consensus line, a 2026 one's from DraftKings), and one can carry more.
PICKCENTER_SCHEMA: dict[str, pl.DataType] = {
    "details": _S, "over_under": _F, "spread": _F, "over_odds": _F, "under_odds": _F,
    "show_team_logos": _B, "provider_id": _I64, "provider_name": _S, "provider_priority": _I,
    "provider_logos": _LIST,
    **{f"{side}_team_odds_{col}": dtype for side in ("away", "home") for col, dtype in _SIDE_ODDS.items()},
    "moneyline_display_name": _S, "moneyline_short_display_name": _S,
    **{f"moneyline_{side}_{when}_odds": _S for side in ("home", "away") for when in ("close", "open")},
    "point_spread_display_name": _S, "point_spread_short_display_name": _S,
    **{
        f"point_spread_{side}_{when}_{what}": _S
        for side in ("home", "away")
        for when in ("close", "open")
        for what in ("line", "odds")
    },
    "total_display_name": _S, "total_short_display_name": _S,
    **{
        f"total_{side}_{when}_{what}": _S
        for side in ("over", "under")
        for when in ("close", "open")
        for what in ("line", "odds")
    },
    "link_text": _S, "link_language": _S, "link_rel": _LIST, "link_href": _S, "link_is_external": _B,
    "link_is_premium": _B, "header_text": _S, "header_logo_dark": _S, "header_logo_light": _S,
    "header_logo_exclusives_logo_dark": _S, "header_logo_exclusives_logo_light": _S,
    "footer_disclaimer": _S, "game_id": _I64,
}  # fmt: skip
ATS_SCHEMA: dict[str, pl.DataType] = {
    "id": _I64, "uid": _S, "display_name": _S, "abbreviation": _S, "logo": _S, "logos": _LIST,
    "records": _LIST, "game_id": _I64, "team_id": _I64,
}  # fmt: skip
PREDICTOR_SCHEMA: dict[str, pl.DataType] = {
    "game_id": _I64, "home_team_id": _I64, "away_team_id": _I64, "away_team_game_projection": _F,
    "away_team_chance_loss": _F, "home_team_game_projection": _F, "home_team_chance_loss": _F,
}  # fmt: skip


def pickcenter(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per sportsbook line in ``pickcenter``, flattened; the bet-slip ``links`` are dropped."""
    lines = _objects(payload.get("pickcenter"))
    if not lines:
        return _empty(PICKCENTER_SCHEMA)
    names, rows = _flatten_records(lines)
    kept = [name for name in names if name != "links"]
    frame = pl.DataFrame([_json_column(name, [row.get(name) for row in rows]) for name in kept])
    frame.columns = _janitor_names(kept)
    return _with_schema(
        frame.with_columns(pl.lit(_game_id(payload), dtype=pl.Int64).alias("game_id")), PICKCENTER_SCHEMA
    )


def against_the_spread(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per team in ``againstTheSpread``; ``logos`` and ``records`` hold one JSON text per entry."""
    entries = _objects(payload.get("againstTheSpread"))
    if not entries:
        return _empty(ATS_SCHEMA)
    teams = [_obj(entry.get("team")) for entry in entries]
    ids = [_to_int(team.get("id")) for team in teams]
    text = {"uid": "uid", "display_name": "displayName", "abbreviation": "abbreviation", "logo": "logo"}
    lists = {
        "logos": _json_column("logos", [_arr(team.get("logos")) for team in teams]),
        "records": _json_column("records", [_arr(entry.get("records")) for entry in entries]),
    }
    return pl.DataFrame(
        [
            pl.Series("id", ids, dtype=pl.Int64),
            *(pl.Series(col, [_text(team.get(key)) for team in teams], dtype=_S) for col, key in text.items()),
            *lists.values(),
            pl.Series("game_id", [_game_id(payload)] * len(entries), dtype=pl.Int64),
            pl.Series("team_id", ids, dtype=pl.Int64),
        ]
    )


def predictor(payload: Mapping[str, Any]) -> pl.DataFrame:
    """ESPN's matchup predictor as one row; zero rows when ESPN made none (its ``{}`` placeholder)."""
    block = _obj(payload.get("predictor"))
    home, away = _obj(block.get("homeTeam")), _obj(block.get("awayTeam"))
    if not home and not away:
        return _empty(PREDICTOR_SCHEMA)
    row: dict[str, int | float | None] = {
        "game_id": _game_id(payload),
        "home_team_id": _to_int(home.get("id")),
        "away_team_id": _to_int(away.get("id")),
    }
    for side, team in (("away", away), ("home", home)):
        row[f"{side}_team_game_projection"] = _to_float(team.get("gameProjection"))
        row[f"{side}_team_chance_loss"] = _to_float(team.get("teamChanceLoss"))
    return _frame([row], PREDICTOR_SCHEMA)


# --------------------------------------------------------------------------------------------------
# game info and probable pitchers
# --------------------------------------------------------------------------------------------------

#: The word in an official's position that names their base, in baseballr's order of matching.
_UMPIRES = {
    "home": "home_plate_umpire", "first": "first_base_umpire", "second": "second_base_umpire",
    "third": "third_base_umpire", "left": "left_field_umpire", "right": "right_field_umpire",
}  # fmt: skip
GAME_INFO_SCHEMA: dict[str, pl.DataType] = {
    "game_id": _I64, "venue_id": _I64, "venue_name": _S, "venue_city": _S, "venue_state": _S,
    "attendance": _I, "game_duration": _S, **dict.fromkeys(_UMPIRES.values(), _S),
}  # fmt: skip
PROBABLES_SCHEMA: dict[str, pl.DataType] = {
    "game_id": _I64, "season": _I, "season_type": _I, "team_id": _I64, "team_abbreviation": _S,
    "team_display_name": _S, "home_away": _S, "athlete_id": _I64, "athlete_full_name": _S,
    "athlete_display_name": _S, "athlete_short_name": _S, "jersey": _S, "position": _S, "throws": _S,
    "headshot_href": _S,
}  # fmt: skip


def game_info(payload: Mapping[str, Any]) -> pl.DataFrame:
    """The venue, attendance, duration and umpires of a summary payload, as one row."""
    game_id = _game_id(payload)
    if game_id is None:
        return _empty(GAME_INFO_SCHEMA)
    info = _obj(payload.get("gameInfo"))
    venue = _obj(info.get("venue"))
    address = _obj(venue.get("address"))
    row: dict[str, Any] = {
        "game_id": game_id,
        "venue_id": _to_int(venue.get("id")),
        "venue_name": _text(venue.get("fullName")),
        "venue_city": _text(address.get("city")),
        "venue_state": _text(address.get("state")),
        "attendance": _to_int(info.get("attendance")),
        "game_duration": _text(info.get("gameDuration")),
    }
    for official in _objects(info.get("officials")):
        position = _obj(official.get("position"))
        base = str(position.get("displayName") or position.get("name") or "").lower()
        name = _text(official.get("displayName") or official.get("fullName"))
        column = next((col for word, col in _UMPIRES.items() if word in base), None)
        if column is not None:
            row[column] = name.strip() if name is not None else None
    return _frame([row], GAME_INFO_SCHEMA)


def game_probables(payload: Mapping[str, Any]) -> pl.DataFrame:
    """One row per probable starting pitcher in the summary header."""
    header = _obj(payload.get("header"))
    season = _obj(header.get("season"))
    rows: list[dict[str, Any]] = []
    for competition in _objects(header.get("competitions"))[:1]:
        for side in _objects(competition.get("competitors")):
            team = _obj(side.get("team"))
            for probable in _objects(side.get("probables")):
                athlete = _obj(probable.get("athlete"))
                throws = athlete.get("throws")
                rows.append(
                    {
                        "game_id": _to_int(header.get("id")),
                        "season": _to_int(season.get("year")),
                        "season_type": _to_int(season.get("type")),
                        "team_id": _to_int(team.get("id")),
                        "team_abbreviation": _text(team.get("abbreviation")),
                        "team_display_name": _text(team.get("displayName")),
                        "home_away": _text(side.get("homeAway")),
                        "athlete_id": _to_int(athlete.get("id")),
                        "athlete_full_name": _text(athlete.get("fullName")),
                        "athlete_display_name": _text(athlete.get("displayName")),
                        "athlete_short_name": _text(athlete.get("shortName")),
                        "jersey": _text(athlete.get("jersey")),
                        "position": _text(_obj(athlete.get("position")).get("abbreviation")),
                        "throws": throws if isinstance(throws, str) else _text(_obj(throws).get("abbreviation")),
                        "headshot_href": _text(_obj(athlete.get("headshot")).get("href")),
                    }
                )
    return _frame(rows, PROBABLES_SCHEMA) if rows else _empty(PROBABLES_SCHEMA)


# --------------------------------------------------------------------------------------------------
# Core v2: a team's odds records, and one team's (or player's) line in one game
# --------------------------------------------------------------------------------------------------

ODDS_RECORDS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "team_id": _I64, "season": _I, "season_type": _I, "category_type": _S,
    "category_abbrev": _S, "category_short": _S, "category_display": _S, "stat_type": _S,
    "stat_abbrev": _S, "stat_display": _S, "value": _F, "display_value": _S,
}  # fmt: skip
GAME_PLAYER_BOX_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "event_id": _I64, "team_id": _I64, "athlete_id": _I64, "stat_type": _I,
    "category_name": _S, "category_display": _S, "stat_name": _S, "stat_abbrev": _S,
    "stat_display": _S, "value": _F, "display_value": _S,
}  # fmt: skip
TEAM_SCORE_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "event_id": _I64, "team_id": _I64, "value": _F, "display_value": _S, "winner": _B,
    "source_id": _I64, "source_description": _S,
}  # fmt: skip
TEAM_RECORDS_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "event_id": _I64, "team_id": _I64, "record_id": _I64, "name": _S, "abbreviation": _S,
    "display_name": _S, "short_display_name": _S, "type": _S, "summary": _S, "value": _F,
}  # fmt: skip
ROSTER_ENTRY_SCHEMA: dict[str, pl.DataType] = {
    "league": _S, "event_id": _I64, "team_id": _I64, "athlete_id": _I64, "player_id": _I64, "period": _I,
    "active": _B, "starter": _B, "did_not_play": _B, "reason": _S, "ejected": _B, "for_player_id": _I64,
    "jersey": _S, "display_name": _S, "athlete_ref": _S, "position_ref": _S,
}  # fmt: skip


def _event_keys(league: str, event_id: int | str, team_id: int | str) -> dict[str, Any]:
    return {"league": LEAGUE_SLUGS[league], "event_id": _to_int(event_id), "team_id": _to_int(team_id)}


def team_odds_records(
    payload: Mapping[str, Any], league: str, team_id: int | str, season: int, season_type: int
) -> pl.DataFrame:
    """One row per category and stat of a team's season betting records."""
    keys = {
        "league": LEAGUE_SLUGS[league],
        "team_id": _to_int(team_id),
        "season": _to_int(season),
        "season_type": _to_int(season_type),
    }
    rows = [
        {
            **keys,
            "category_type": _text(category.get("type")),
            "category_abbrev": _text(category.get("abbreviation")),
            "category_short": _text(category.get("shortDisplayName")),
            "category_display": _text(category.get("displayName")),
            "stat_type": _text(stat.get("type")),
            "stat_abbrev": _text(stat.get("abbreviation")),
            "stat_display": _text(stat.get("displayName")),
            "value": _to_float(stat.get("value")),
            "display_value": _text(stat.get("displayValue")),
        }
        for category in _objects(payload.get("items"))
        for stat in _objects(category.get("stats"))
    ]
    return _frame(rows, ODDS_RECORDS_SCHEMA) if rows else _empty(ODDS_RECORDS_SCHEMA)


def game_player_box(
    payload: Mapping[str, Any],
    league: str,
    event_id: int | str,
    team_id: int | str,
    athlete_id: int | str,
    stat_type: int,
) -> pl.DataFrame:
    """One row per stat of one player's line in one game."""
    keys = {
        **_event_keys(league, event_id, team_id),
        "athlete_id": _to_int(athlete_id),
        "stat_type": _to_int(stat_type),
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
        }
        for category in _objects(_obj(payload.get("splits")).get("categories"))
        for stat in _objects(category.get("stats"))
    ]
    return _frame(rows, GAME_PLAYER_BOX_SCHEMA) if rows else _empty(GAME_PLAYER_BOX_SCHEMA)


def game_team_score(payload: Mapping[str, Any], league: str, event_id: int | str, team_id: int | str) -> pl.DataFrame:
    """One team's final (or current) score in one game, as one row."""
    if not payload:
        return _empty(TEAM_SCORE_SCHEMA)
    source = _obj(payload.get("source"))
    row = {
        **_event_keys(league, event_id, team_id),
        "value": _to_float(payload.get("value")),
        "display_value": _text(payload.get("displayValue")),
        "winner": _bool(payload.get("winner")),
        "source_id": _to_int(source.get("id")),
        "source_description": _text(source.get("description")),
    }
    return _frame([row], TEAM_SCORE_SCHEMA)


def game_team_records(payload: Mapping[str, Any], league: str, event_id: int | str, team_id: int | str) -> pl.DataFrame:
    """One row per record (overall, home, road, ...) a team carried into one game."""
    keys = _event_keys(league, event_id, team_id)
    rows = [
        {
            **keys,
            "record_id": _to_int(record.get("id")),
            "name": _text(record.get("name")),
            "abbreviation": _text(record.get("abbreviation")),
            "display_name": _text(record.get("displayName")),
            "short_display_name": _text(record.get("shortDisplayName")),
            "type": _text(record.get("type")),
            "summary": _text(record.get("summary")),
            "value": _to_float(record.get("value")),
        }
        for record in _objects(payload.get("items"))
    ]
    return _frame(rows, TEAM_RECORDS_SCHEMA) if rows else _empty(TEAM_RECORDS_SCHEMA)


def game_team_roster_entry(
    payload: Mapping[str, Any], league: str, event_id: int | str, team_id: int | str, athlete_id: int | str
) -> pl.DataFrame:
    """One player's entry on one team's game roster, as one row."""
    if not payload:
        return _empty(ROSTER_ENTRY_SCHEMA)
    row = {
        **_event_keys(league, event_id, team_id),
        "athlete_id": _to_int(athlete_id),
        "player_id": _to_int(payload.get("playerId")),
        "period": _to_int(payload.get("period")),
        "active": _bool(payload.get("active")),
        "starter": _bool(payload.get("starter")),
        "did_not_play": _bool(payload.get("didNotPlay")),
        "reason": _text(payload.get("reason")),
        "ejected": _bool(payload.get("ejected")),
        "for_player_id": _to_int(payload.get("forPlayerId")),
        "jersey": _text(payload.get("jersey")),
        "display_name": _text(payload.get("displayName")),
        "athlete_ref": _text(_obj(payload.get("athlete")).get("$ref")),
        "position_ref": _text(_obj(payload.get("position")).get("$ref")),
    }
    return _frame([row], ROSTER_ENTRY_SCHEMA)
