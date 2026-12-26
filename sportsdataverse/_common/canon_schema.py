"""The shared play-by-play record: its tables, their columns, dtypes and keys.

Every sport's play-by-play is held in the same set of tables (:data:`TABLES`). A sport adds columns to a shared table
(:data:`SPORT_COLUMNS`) and tables of its own (:data:`SPORT_TABLES`); :func:`tables` gives the whole set for a sport.

Conventions, checked by :func:`sportsdataverse._common.canon_record.record_problems`:

* A key is ``Utf8``, never built from a float (no ``"123.0"``). ESPN's ids are the anchor; an entity ESPN has no id for
  gets ``"{source}:{source_id}"``.
* Counts are ``Int64``, seconds and distances ``Float64``, times ``Datetime("us", "UTC")``, lists ``List(Utf8)``.
* Enumerations are ``Utf8`` checked against the vocabulary (:mod:`sportsdataverse._common.canon_vocab`), so a new value
  changes no dtype.
* Every table carries ``game_key``, and an empty table still has its full schema.

**Internal** -- not re-exported at the top-level ``sportsdataverse`` package.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, NamedTuple

import polars as pl

__all__ = ["CANON_VERSION", "SPORTS", "SPORT_COLUMNS", "SPORT_TABLES", "TABLES", "Table", "frame", "tables"]

#: The version a record is built with (``games.canon_version``). A change to a column or a vocabulary value bumps it.
CANON_VERSION = "0.1.0"

SPORTS = ("football", "basketball", "hockey", "baseball")

_S = pl.Utf8
_I = pl.Int64
_F = pl.Float64
_B = pl.Boolean
_L = pl.List(pl.Utf8)
_T = pl.Datetime("us", "UTC")

Columns = dict[str, Any]


class Table(NamedTuple):
    """One table: its columns in order, its primary key, and whether more columns may follow (flag tables)."""

    columns: Columns
    key: tuple[str, ...]
    open: bool = False


def _columns(dtype: Any, names: str) -> Columns:
    """``names`` (space separated), all of one dtype."""
    return dict.fromkeys(names.split(), dtype)


_GAMES: Columns = {
    **_columns(_S, "game_key sport league"),
    "season": _I,
    "season_type": _S,
    "season_type_id": _I,
    "is_postseason": _B,
    **_columns(_I, "week week_continuous"),
    "game_date": pl.Date,
    "start_time_utc": _T,
    **_columns(_S, "home_team_key away_team_key"),
    **_columns(_B, "neutral_site conference_game"),
    "venue_key": _S,
    "attendance": _I,
    "status": _S,
    "regulation_periods": _I,
    **_columns(_F, "period_seconds ot_period_seconds"),
    "ot_format": _S,
    **_columns(_I, "home_final away_final"),
    **_columns(_S, "final_source decided_by"),
    **_columns(_F, "spread over_under"),
    "odds_source": _S,
    **_columns(_B, "has_participants has_text has_coords has_lineups has_box_official"),
    "sources": _L,
    "canon_version": _S,
}

_GAME_ROSTER: Columns = {
    **_columns(_S, "game_key team_key player_key name name_key jersey position"),
    **_columns(_B, "starter did_not_play"),
    **_columns(_S, "dnp_reason source source_player_id match_method"),
}

_EVENTS: Columns = {
    **_columns(_S, "game_key event_key"),
    "event_seq": _I,
    **_columns(_S, "source source_event_id source_row_key"),
    "source_seq": _I,
    **_columns(_S, "parent_event_key link_type"),
    "period": _I,
    "period_type": _S,
    **_columns(_F, "clock_s game_s_remaining game_s_elapsed"),
    "wallclock_utc": _T,
    **_columns(_S, "team_key offense_team_key offense_team_key_after possession_key"),
    **_columns(_S, "event_family event_type event_subtype outcome"),
    "points": _I,
    "scoring_team_key": _S,
    **_columns(_I, "home_score_before away_score_before home_score_after away_score_after"),
    "is_nullified": _B,
    **_columns(_S, "source_type_id source_type_text"),
    "source_mask": _I,
}

_EVENT_PARTICIPANTS: Columns = {
    **_columns(_S, "game_key event_key role"),
    "slot": _I,
    **_columns(_S, "player_key team_key jersey position name_text"),
    "credit": _F,
    **_columns(_S, "source source_player_id match_method"),
}

_POSSESSIONS: Columns = {
    **_columns(_S, "game_key possession_key"),
    "possession_seq": _I,
    **_columns(_S, "team_key opp_team_key start_event_key end_event_key"),
    **_columns(_I, "start_period end_period"),
    **_columns(_F, "start_clock_s end_clock_s"),
    **_columns(_S, "start_type end_type"),
    **_columns(_I, "points n_events"),
    **_columns(_S, "method definition"),
}

_TEXT: Columns = {
    **_columns(_S, "game_key row_key style origin"),
    "covers": _L,
    **_columns(_S, "text short_text alt_text template_id template_version parse_status"),
}

_PROVENANCE: Columns = {
    **_columns(_S, "game_key event_key table field_group source method rule"),
    "conflict": _B,
    "alt_sources": _L,
}

_BOX_PROVENANCE: Columns = {
    **_columns(_S, "game_key table category team_key player_key source method"),
    "conflict": _B,
    **_columns(_L, "alt_sources diff_columns"),
}

_XREF: Columns = {
    **_columns(_S, "game_key kind key source source_id"),
    "season": _I,
    "match_method": _S,
    "score": _F,
    "reviewed": _B,
}

_EVENT_ALIGNMENT: Columns = {
    **_columns(_S, "game_key left_source left_event_key right_source right_event_key method"),
    "clock_diff_s": _F,
    "ambiguous": _B,
}

#: The tables every sport has.
TABLES: dict[str, Table] = {
    "games": Table(_GAMES, ("game_key",)),
    "game_roster": Table(_GAME_ROSTER, ("game_key", "team_key", "player_key")),
    "events": Table(_EVENTS, ("event_key",)),
    "event_participants": Table(_EVENT_PARTICIPANTS, ("event_key", "role", "slot")),
    "possessions": Table(_POSSESSIONS, ("possession_key",)),
    "text": Table(_TEXT, ("game_key", "row_key", "style", "origin")),
    "provenance": Table(_PROVENANCE, ("game_key", "event_key", "table", "field_group")),
    "box_provenance": Table(_BOX_PROVENANCE, ("game_key", "table", "category", "team_key", "player_key")),
    "xref": Table(_XREF, ("game_key", "kind", "key", "source")),
    "event_alignment": Table(_EVENT_ALIGNMENT, ("game_key", "left_source", "left_event_key", "right_source")),
    "event_flags": Table(_columns(_S, "game_key event_key"), ("event_key",), open=True),
    "possession_flags": Table(_columns(_S, "game_key possession_key"), ("possession_key",), open=True),
    "game_flags": Table(_columns(_S, "game_key"), ("game_key",), open=True),
    "team_game_flags": Table(_columns(_S, "game_key team_key"), ("game_key", "team_key"), open=True),
    "player_game_flags": Table(
        _columns(_S, "game_key team_key player_key"), ("game_key", "team_key", "player_key"), open=True
    ),
    "source_payload": Table(_columns(_S, "game_key source section json"), ("game_key", "source", "section")),
}

#: Columns a sport adds to a shared table, after the shared ones.
SPORT_COLUMNS: dict[str, dict[str, Columns]] = {
    "football": {
        "possessions": {
            **_columns(_I, "start_yardline_100 end_yardline_100 plays yards"),
            "time_of_possession_s": _F,
            **_columns(_S, "source_drive_id source_result"),
        },
    },
    "basketball": {
        "possessions": {"duration_s": _F, **_columns(_I, "off_stint_seq def_stint_seq")},
    },
    "baseball": {
        "games": {
            "source_season_type": _S,
            "doubleheader_game": _I,
            **_columns(_S, "start_time_local day_night"),
            "scheduled_innings": _I,
            "extra_inning_rule": _S,
            **_columns(_B, "designated_hitter home_bats_first"),
            "resumed_date": pl.Date,
            "duration_minutes": _I,
            **_columns(_S, "field_condition precipitation sky"),
            "temperature_f": _I,
            "wind_direction": _S,
            "wind_mph": _I,
        },
        "events": {"half": _S},
        "event_participants": {"count": _I},
    },
    "hockey": {
        "games": {"source_season_id": _S},
    },
}

_FOOTBALL_PLAYS: Columns = {
    **_columns(_S, "game_key event_key"),
    **_columns(_I, "down distance yardline_100 end_down end_distance end_yardline_100"),
    "goal_to_go": _B,
    **_columns(_I, "drive_number series yards_gained air_yards yards_after_catch"),
    **_columns(_S, "pass_length pass_location run_location run_gap"),
    **_columns(_B, "shotgun no_huddle qb_dropback qb_scramble"),
    **_columns(_B, "sack interception fumble fumble_lost touchdown safety turnover possession_change first_down"),
    "first_down_by": _S,
    **_columns(_B, "out_of_bounds replay_review"),
    "review_result": _S,
    **_columns(_I, "kick_distance return_yards"),
    **_columns(_B, "touchback fair_catch onside muffed"),
    **_columns(_S, "kickoff_landing_zone scoring_type formation_text"),
}

_FOOTBALL_PENALTIES: Columns = {
    **_columns(_S, "game_key event_key"),
    "penalty_seq": _I,
    **_columns(_S, "team_key player_key penalty_type penalty_text"),
    **_columns(_I, "yards enforced_at_yardline_100"),
    **_columns(_B, "accepted offsetting no_play automatic_first_down"),
    "source": _S,
}

_BASKETBALL_EVENTS: Columns = {
    **_columns(_S, "game_key event_key"),
    "shot_value": _I,
    "shot_made": _B,
    **_columns(_F, "shot_distance_ft x_ft y_ft"),
    **_columns(_S, "coord_source_frame shot_zone shot_kind area area_detail"),
    **_columns(_I, "ft_number ft_of"),
    **_columns(_S, "ft_kind foul_type"),
    "team_fouls_period": _I,
    "in_bonus": _B,
    "turnover_type": _S,
    "turnover_live": _B,
    "rebound_kind": _S,
    **_columns(_B, "rebound_team rebound_deadball"),
    **_columns(_S, "violation_type timeout_type"),
    "qualifiers": _L,
}

_LINEUP_STINTS: Columns = {
    **_columns(_S, "game_key team_key"),
    "stint_seq": _I,
    "player_keys": _L,
    **_columns(_I, "start_event_seq end_event_seq start_period end_period"),
    **_columns(_F, "start_clock_s end_clock_s"),
    "method": _S,
    "valid": _B,
}

_BASEBALL_PLAYS: Columns = {
    **_columns(_S, "game_key event_key b1_before b2_before b3_before b1_after b2_after b3_after"),
    **_columns(_I, "outs_before outs_after balls strikes batting_order_slot"),
    **_columns(_S, "bat_side pitch_hand"),
    **_columns(_B, "is_pa is_ab in_play bunt"),
    **_columns(_S, "trajectory hit_location"),
    "fielded_by": _I,
    "fielding_sequence": _S,
    **_columns(_I, "rbi team_unearned_runs"),
    "account": _S,
}

_BASEBALL_RUNNER_MOVEMENTS: Columns = {
    **_columns(_S, "game_key event_key"),
    "movement_seq": _I,
    "runner_key": _S,
    **_columns(_I, "start_base end_base"),
    **_columns(_B, "is_out is_scoring earned rbi"),
    **_columns(_S, "responsible_pitcher_key movement_reason"),
}

_BASEBALL_PITCHES: Columns = {
    **_columns(_S, "game_key event_key"),
    "pitch_seq": _I,
    **_columns(_S, "code result"),
    **_columns(_B, "is_pitch pickoff_by_catcher blocked runner_going"),
}

_BASEBALL_LINEUP_STINTS: Columns = {
    **_columns(_S, "game_key team_key place"),
    **_columns(_I, "slot stint"),
    "player_key": _S,
    "position": _I,
    **_columns(_S, "first_event_key last_event_key"),
}

#: One frame for every place: feet from center ice, the home team attacking +x. Distance and angle are to the net the
#: event's team attacks. ``skaters_*`` count an extra attacker, and are 1 and 0 on a penalty shot where the source counts it.
#: A null goalie key is an empty net or, where the source has no goalie changes, one whose goalie it does not settle.
#: ``empty_net`` is what the source says of a shot, and the two can differ where a change is missing. ``reason`` is the
#: source's own word for where a shot missed, who blocked it or why play stopped, and ``reason_detail`` its second one.
_HOCKEY_EVENTS: Columns = {
    **_columns(_S, "game_key event_key"),
    **_columns(_I, "skaters_home skaters_away"),
    **_columns(_S, "home_goalie_key away_goalie_key"),
    **_columns(_L, "on_ice_home on_ice_away"),
    "on_ice_source": _S,
    **_columns(_F, "x_ft y_ft shot_distance_ft shot_angle_deg"),
    **_columns(_S, "coord_source_frame shot_quality"),
    "empty_net": _B,
    **_columns(_S, "reason reason_detail"),
    "shootout_round": _I,
    "penalty_name": _S,
    "penalty_minutes": _F,
    "is_bench": _B,
}

#: One row per shift, in seconds played of the period. ``end_s`` is null where the source's chart has no end.
_HOCKEY_SHIFTS: Columns = {
    **_columns(_S, "game_key team_key player_key"),
    **_columns(_I, "shift_seq period"),
    **_columns(_F, "start_s end_s"),
    "source": _S,
}

#: Tables only one sport has.
SPORT_TABLES: dict[str, dict[str, Table]] = {
    "football": {
        "football_plays": Table(_FOOTBALL_PLAYS, ("event_key",)),
        "football_penalties": Table(_FOOTBALL_PENALTIES, ("event_key", "penalty_seq")),
    },
    "basketball": {
        "basketball_events": Table(_BASKETBALL_EVENTS, ("event_key",)),
        "lineup_stints": Table(_LINEUP_STINTS, ("game_key", "team_key", "stint_seq")),
    },
    "baseball": {
        "game_officials": Table(_columns(_S, "game_key role official_key"), ("game_key", "role")),
        "game_decisions": Table(_columns(_S, "game_key role player_key"), ("game_key", "role")),
        "baseball_plays": Table(_BASEBALL_PLAYS, ("event_key",)),
        "baseball_runner_movements": Table(_BASEBALL_RUNNER_MOVEMENTS, ("event_key", "movement_seq")),
        "baseball_pitches": Table(_BASEBALL_PITCHES, ("event_key", "pitch_seq")),
        "baseball_lineup_stints": Table(_BASEBALL_LINEUP_STINTS, ("game_key", "team_key", "place", "slot", "stint")),
    },
    "hockey": {
        "hockey_events": Table(_HOCKEY_EVENTS, ("event_key",)),
        "hockey_shifts": Table(_HOCKEY_SHIFTS, ("game_key", "player_key", "shift_seq")),
    },
}


def tables(sport: str) -> dict[str, Table]:
    """Every table of a sport's record.

    Args:
        sport: One of :data:`SPORTS`.

    Returns:
        Table name to :class:`Table`, the shared tables first, each with the columns the sport adds to it.

    Raises:
        ValueError: ``sport`` is not one of :data:`SPORTS`.

    Example:
        >>> from sportsdataverse._common.canon_schema import tables
        >>> tables("football")["football_plays"].key
        ('event_key',)
    """
    if sport not in SPORTS:
        raise ValueError(f"unknown sport {sport!r}; expected one of {SPORTS}")
    extra = SPORT_COLUMNS.get(sport, {})
    shared = {name: table._replace(columns={**table.columns, **extra.get(name, {})}) for name, table in TABLES.items()}
    return {**shared, **SPORT_TABLES.get(sport, {})}


def frame(table: Table, rows: pl.DataFrame | Iterable[Mapping[str, Any]]) -> pl.DataFrame:
    """Rows as one of the record's tables: a missing column is null, and an unknown one is an error.

    Args:
        table: The table the rows belong to.
        rows: One mapping per row, or a frame, whose columns are cast to the table's dtypes.

    Returns:
        A frame with exactly the table's columns, in order and with its dtypes (an open table keeps any further
        columns after them).

    Raises:
        ValueError: A row has a column the table does not.

    Example:
        >>> from sportsdataverse._common.canon_schema import frame, tables
        >>> frame(tables("football")["games"], [{"game_key": "401767509"}]).height
        1
    """
    given = rows if isinstance(rows, pl.DataFrame) else [dict(row) for row in rows]
    names = given.columns if isinstance(given, pl.DataFrame) else [name for row in given for name in row]
    extra = [name for name in dict.fromkeys(names) if name not in table.columns]
    if extra and not table.open:
        raise ValueError(f"columns not in the table: {extra}")
    if isinstance(given, pl.DataFrame):
        absent = [pl.lit(None).alias(name) for name in table.columns if name not in given.columns]
        return given.with_columns(absent).select(*table.columns, *extra).cast(table.columns)
    schema = {**table.columns, **{name: _flag_dtype(given, name) for name in extra}}
    return pl.DataFrame(given, schema=schema, orient="row")


def _flag_dtype(rows: list[dict[str, Any]], name: str) -> Any:
    """A flag column's dtype, from its first value; Boolean when it has none."""
    value = next((row[name] for row in rows if row.get(name) is not None), True)
    return pl.Series([value]).dtype
