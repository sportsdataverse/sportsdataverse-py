"""Tidy parsers for ESPN mixed martial arts payloads (``espn_mma_*``): the UFC, the PFL and ESPN's other promotions.

ESPN files a fight card as an *event* and each bout as a *competition* of it, so:

* the two *competitors* are fighters, numbered by ESPN's ``order`` (``fighter_1_*``, ``fighter_2_*``). There are no
  home and away sides and no teams;
* ``bout_id`` is ESPN's competition id, the wrappers' ``cid`` argument, and a fighter's ``id`` is what the
  wrappers' ``team_id`` argument wants;
* there is no summary or box score. A fighter's totals come from ``espn_mma_game_team_statistics``.

ESPN's UFC rankings lists stopped being updated in 2021, so no wrapper serves them.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._espn_nodes import _bool, _dict, _dicts, _frame, _int, _number, _page, _ref_int, _text

#: The fighters' ``order`` in every ESPN MMA payload.
_SIDES = (1, 2)
#: A bout has three judges.
MMA_JUDGES = 3

_FIGHTER_SCHEMA: dict[str, Any] = {
    "id": pl.Int64,
    "name": pl.String,
    "country": pl.String,
    "record": pl.String,
    **{f"judge_{n}": pl.Int64 for n in range(1, MMA_JUDGES + 1)},
}

MMA_SCOREBOARD_SCHEMA: dict[str, Any] = {
    "event_id": pl.Int64,
    "event_name": pl.String,
    "event_short_name": pl.String,
    "event_date": pl.String,
    "event_status": pl.String,
    "season": pl.Int64,
    "season_type": pl.Int64,
    "bout_id": pl.Int64,
    "bout_date": pl.String,
    "weight_class_id": pl.Int64,
    "weight_class": pl.String,
    "scheduled_rounds": pl.Int64,
    "bout_status": pl.String,
    "completed": pl.Boolean,
    "winner": pl.Int64,
    "method": pl.String,
    "end_round": pl.Int64,
    "end_time": pl.String,
    "venue_id": pl.Int64,
    "venue": pl.String,
    "venue_city": pl.String,
    "venue_state": pl.String,
    "venue_country": pl.String,
    "broadcast": pl.String,
    **{f"fighter_{side}_{name}": dtype for side in _SIDES for name, dtype in _FIGHTER_SCHEMA.items()},
}

MMA_BOUTS_SCHEMA: dict[str, Any] = {
    "event_id": pl.Int64,
    "bout_id": pl.Int64,
    "bout_date": pl.String,
    "match_number": pl.Int64,
    "card_segment": pl.String,
    "description": pl.String,
    "weight_class_id": pl.Int64,
    "weight_class": pl.String,
    "scheduled_rounds": pl.Int64,
    "round_seconds": pl.Int64,
    "fighter_1_id": pl.Int64,
    "fighter_2_id": pl.Int64,
    "winner": pl.Int64,
    "venue_id": pl.Int64,
    "venue": pl.String,
}

MMA_SCORECARD_SCHEMA: dict[str, Any] = {
    "judge": pl.Int64,
    "official_id": pl.Int64,
    "score": pl.Int64,
    "total": pl.Int64,
}

MMA_FIGHTS_SCHEMA: dict[str, Any] = {
    "athlete_id": pl.Int64,
    "athlete_name": pl.String,
    "event_id": pl.Int64,
    "bout_id": pl.Int64,
    "league_id": pl.Int64,
    "event_name": pl.String,
    "event_short_name": pl.String,
    "event_date": pl.String,
    "opponent_id": pl.Int64,
    "opponent_name": pl.String,
    "result": pl.String,
    "method": pl.String,
    "method_name": pl.String,
    "end_round": pl.Int64,
    "end_time": pl.String,
    "title_fight": pl.Boolean,
}

#: The record columns and the ESPN stat each one reads.
_RECORD_STATS = {
    "wins": "wins",
    "losses": "losses",
    "draws": "draws",
    "no_contests": "noContests",
    "ko_tko_wins": "tkos",
    "ko_tko_losses": "tkoLosses",
    "submission_wins": "submissions",
    "submission_losses": "submissionLosses",
    "title_wins": "titleWins",
    "title_losses": "titleLosses",
    "title_draws": "titleDraws",
}

MMA_RECORD_SCHEMA: dict[str, Any] = {
    "athlete_id": pl.Int64,
    "record_type": pl.String,
    "record_name": pl.String,
    "record": pl.String,
    "win_percentage": pl.Float64,
    **dict.fromkeys(_RECORD_STATS, pl.Int64),
}

#: The tail of ESPN's "Unofficial Winner ..." play, by the method it stands for.
_METHODS = {"Decision": "decision", "Kotko": "ko_tko", "Submission": "submission"}
_WINNER_PLAY = "Unofficial Winner "


def _winner(fighters: list[dict]) -> int | None:
    """1 or 2, the side ESPN flags as the winner; None before a result, for a draw and for a no contest."""
    return next((f["order"] for f in fighters if f.get("winner") is True), None)


def _fighters(bout: dict) -> list[dict]:
    return [f for f in _dicts(bout.get("competitors")) if f.get("order") in _SIDES]


def _method(bout: dict) -> str | None:
    """How the bout was won, when its plays name exactly one method (a few carry a corrected pair)."""
    plays = [_text(_dict(d.get("type")).get("text")) or "" for d in _dicts(bout.get("details"))]
    named = {_METHODS.get(p.removeprefix(_WINNER_PLAY)) for p in plays if p.startswith(_WINNER_PLAY)}
    return named.pop() if len(named) == 1 else None


def _fighter_row(fighter: dict) -> dict[str, Any]:
    athlete = _dict(fighter.get("athlete"))
    record = next((r for r in _dicts(fighter.get("records")) if r.get("type") == "total"), {})
    row: dict[str, Any] = {
        "id": _int(fighter.get("id")),
        "name": _text(athlete.get("displayName")),
        "country": _text(_dict(athlete.get("flag")).get("alt")),
        "record": _text(record.get("summary")),
    }
    judges = [j for line in _dicts(fighter.get("linescores")) for j in _dicts(line.get("linescores"))]
    for n, judge in enumerate(judges[:MMA_JUDGES], start=1):
        row[f"judge_{n}"] = _int(judge.get("value"))
    return {f"fighter_{fighter['order']}_{k}": v for k, v in row.items()}


def _scoreboard_rows(payload: dict) -> Iterator[dict[str, Any]]:
    for event in _dicts(payload.get("events")):
        season = _dict(event.get("season"))
        event_row = {
            "event_id": _int(event.get("id")),
            "event_name": _text(event.get("name")),
            "event_short_name": _text(event.get("shortName")),
            "event_date": event.get("date"),
            "event_status": _dict(_dict(event.get("status")).get("type")).get("name"),
            "season": _int(season.get("year")),
            "season_type": _int(season.get("type")),
        }
        for bout in _dicts(event.get("competitions")):
            status, venue = _dict(bout.get("status")), _dict(bout.get("venue"))
            weight, address = _dict(bout.get("type")), _dict(venue.get("address"))
            fighters = _fighters(bout)
            completed, winner = _bool(_dict(status.get("type")).get("completed")), _winner(fighters)
            row = {
                **event_row,
                "bout_id": _int(bout.get("id")),
                "bout_date": bout.get("date"),
                "weight_class_id": _int(weight.get("id")),
                "weight_class": _text(weight.get("abbreviation")),
                "scheduled_rounds": _int(_dict(_dict(bout.get("format")).get("regulation")).get("periods")),
                "bout_status": _dict(status.get("type")).get("name"),
                "completed": completed,
                "winner": winner,
                "method": _method(bout) if winner else None,
                "end_round": _int(status.get("period")) if completed else None,
                "end_time": _text(status.get("displayClock")) if completed else None,
                "venue_id": _int(venue.get("id")),
                "venue": _text(venue.get("fullName")),
                "venue_city": _text(address.get("city")),
                "venue_state": _text(address.get("state")),
                "venue_country": _text(address.get("country")),
                "broadcast": _text(bout.get("broadcast")),
            }
            for fighter in fighters:
                row.update(_fighter_row(fighter))
            yield row


def parse_mma_scoreboard(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """ESPN MMA scoreboard: one row per bout, result and judges' scores included.

    Args:
        payload: The raw Site v2 ``scoreboard`` JSON ``Dict`` (``espn_mma_scoreboard``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`MMA_SCOREBOARD_SCHEMA` columns: the card (``event_*``, ``venue*``), the bout
        (``bout_id``, ``weight_class``, ``scheduled_rounds``, ``winner``, ``method``, ``end_round``,
        ``end_time``) and both fighters as ``fighter_1_*`` and ``fighter_2_*`` (id, name, country, record and the
        three judges' totals for a bout that went to the scorecards). ``winner`` is 1 or 2, the side that won,
        and null for a draw or a no contest. ``end_time`` is the time elapsed in the last round. Zero rows with
        the same columns for an empty or malformed payload.

    Note:
        ``method`` (``decision``, ``ko_tko``, ``submission``) is read from the scoreboard's play labels and is
        null for the few bouts ESPN labels twice or not at all. ``espn_mma_game_status`` has the official result
        of one bout (``result_name``), draws and no contests included.

    Example:
        Quick start::

            from sportsdataverse.mma import espn_mma_scoreboard, parse_mma_scoreboard
            raw = espn_mma_scoreboard(league="ufc", dates="20261212", return_parsed=False)
            df = parse_mma_scoreboard(raw)
            print(df.select("weight_class", "fighter_1_name", "fighter_2_name", "winner", "method"))

        Finishes only::

            df.filter(pl.col("method").is_in(["ko_tko", "submission"]))

        See Also:
            * `sdvplot`_ -- tables and charts for SportsDataverse frames

        .. _sdvplot: https://sdvplot.sportsdataverse.org
    """
    return _frame(list(_scoreboard_rows(_dict(payload))), MMA_SCOREBOARD_SCHEMA, return_as_pandas)


def parse_mma_bouts(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """The bouts of one card: segment, place on the card, round length and winner.

    Args:
        payload: The raw Core v2 JSON ``Dict`` of ``espn_mma_game`` or ``espn_mma_game_competitions`` (every
            bout) or of ``espn_mma_game_competition`` (one bout).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`MMA_BOUTS_SCHEMA` columns, one row per bout. ``match_number`` counts down to 1,
        the main event, and ``card_segment`` is the broadcast segment (``Early Prelims``, ``Main Card``).
        Fighters come as ids; names are in the scoreboard. Zero rows with the same columns for an empty or
        malformed payload.

    Example:
        Quick start::

            from sportsdataverse.mma import espn_mma_game_competitions, parse_mma_bouts
            raw = espn_mma_game_competitions(event_id=600061400, league="ufc", return_parsed=False)
            df = parse_mma_bouts(raw)
            print(df.sort("match_number").select("match_number", "card_segment", "weight_class"))

        The main event::

            df.filter(pl.col("match_number") == 1)
    """
    node = _dict(payload)
    items = _dicts(node.get("items"))
    if items:
        _page(node, len(items), "bouts")
    bouts = items or _dicts(node.get("competitions")) or ([node] if _dicts(node.get("competitors")) else [])
    rows = []
    for bout in bouts:
        weight, venue = _dict(bout.get("type")), _dict(bout.get("venue"))
        regulation, segment = _dict(_dict(bout.get("format")).get("regulation")), _dict(bout.get("cardSegment"))
        fighters = _fighters(bout)
        row = {
            "event_id": _ref_int(bout, "events"),
            "bout_id": _int(bout.get("id")),
            "bout_date": bout.get("date"),
            "match_number": _int(bout.get("matchNumber")),
            "card_segment": _text(segment.get("description")),
            "description": _text(bout.get("description")),
            "weight_class_id": _int(weight.get("id")),
            "weight_class": _text(weight.get("text")) or _text(weight.get("abbreviation")),
            "scheduled_rounds": _int(regulation.get("periods")),
            "round_seconds": _int(_number(regulation.get("clock"))),
            "winner": _winner(fighters),
            "venue_id": _int(venue.get("id")),
            "venue": _text(venue.get("fullName")),
        }
        rows.append({**row, **{f"fighter_{f['order']}_id": _int(f.get("id")) for f in fighters}})
    return _frame(rows, MMA_BOUTS_SCHEMA, return_as_pandas)


def parse_mma_scorecard(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """The judges' totals for one fighter in one bout: one row per judge.

    Args:
        payload: The raw Core v2 JSON ``Dict`` of ``espn_mma_game_team_linescores``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with ``judge`` (1 to 3), ``official_id`` (join to ``id`` in ``espn_mma_game_officials`` for the
        judge's name), ``score`` and ``total`` (the three scores summed). ESPN has totals, not scores by round.
        Zero rows with the same columns for a bout that ended early and for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.mma import espn_mma_game_team_linescores, parse_mma_scorecard
            raw = espn_mma_game_team_linescores(
                event_id=600061400, cid=401932013, team_id=5293557, league="ufc", return_parsed=False
            )
            df = parse_mma_scorecard(raw)
            print(df)
    """
    rows = [
        {
            "judge": _int(judge.get("order")),
            "official_id": _ref_int(judge.get("official"), "officials"),
            "score": _int(judge.get("value")),
            "total": _int(line.get("value")),
        }
        for line in _dicts(_dict(payload).get("items"))
        for judge in _dicts(line.get("linescores"))
    ]
    return _frame(sorted(rows, key=lambda r: r["judge"] or 0), MMA_SCORECARD_SCHEMA, return_as_pandas)


def _uid_part(uid: Any, key: str) -> int | None:
    """The id behind ``key`` in an ESPN uid (``s:3301~l:3321~e:600061400~c:401913646``)."""
    parts = dict(p.split(":", 1) for p in str(uid or "").split("~") if ":" in p)
    return _int(parts.get(key))


def parse_mma_fights(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """A fighter's record bout by bout, newest first, across every promotion ESPN covers.

    Args:
        payload: The raw Web v3 athlete JSON ``Dict`` (``espn_mma_player_fights``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`MMA_FIGHTS_SCHEMA` columns, one row per bout: the card (``event_*``,
        ``league_id``, the promotion), the ``opponent_*``, ``result`` (``W``, ``L``, ``D``), ``method``
        and ``method_name`` (ESPN's key and label, such as ``kotko`` and ``KO/TKO``), ``end_round``,
        ``end_time`` and ``title_fight``. ESPN files a no contest under ``D``; its ``method`` is
        ``no-contest``. Zero rows with the same columns for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.mma import espn_mma_player_fights, parse_mma_fights
            raw = espn_mma_player_fights(athlete_id=4049391, league="ufc", return_parsed=False)
            df = parse_mma_fights(raw)
            print(df.select("event_date", "opponent_name", "result", "method_name"))

        Wins by method::

            df.filter(pl.col("result") == "W").group_by("method_name").len()
    """
    node = _dict(payload)
    athlete, bouts = _dict(node.get("athlete")), _dict(node.get("eventsMap"))
    rows = []
    uids = node.get("events")
    listed = [uid for uid in uids if isinstance(uid, str)] if isinstance(uids, list) else []
    for uid, bout in ((uid, _dict(bouts.get(uid))) for uid in listed if bouts.get(uid)):
        opponent, status = _dict(bout.get("opponent")), _dict(bout.get("status"))
        result = _dict(status.get("result"))
        rows.append(
            {
                "athlete_id": _int(athlete.get("id")),
                "athlete_name": _text(athlete.get("displayName")),
                "event_id": _int(bout.get("id")),
                "bout_id": _uid_part(uid, "c"),
                "league_id": _uid_part(uid, "l"),
                "event_name": _text(bout.get("name")),
                "event_short_name": _text(bout.get("shortName")),
                "event_date": bout.get("gameDate"),
                "opponent_id": _int(opponent.get("id")),
                "opponent_name": _text(opponent.get("displayName")),
                "result": _text(bout.get("gameResult")),
                "method": _text(result.get("name")),
                "method_name": _text(result.get("displayName")),
                "end_round": _int(status.get("period")),
                "end_time": _text(str(status.get("displayClock") or "").strip("-")),
                "title_fight": _bool(bout.get("titleFight")),
            }
        )
    return _frame(rows, MMA_FIGHTS_SCHEMA, return_as_pandas)


def parse_mma_record(payload: Any, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """A fighter's career record, one row per record type (ESPN sends ``total`` alone for the fighters probed).

    Args:
        payload: The raw Core v2 athlete records JSON ``Dict`` (``espn_mma_player_record``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        A frame with the :data:`MMA_RECORD_SCHEMA` columns: ``record`` as ESPN writes it (wins, losses, draws),
        ``win_percentage`` from 0 to 1, and the counts it is made of. ``ko_tko_*`` and ``submission_*`` are part
        of ``wins`` and ``losses``; the rest are decisions and disqualifications. Zero rows with the same columns
        for an empty or malformed payload.

    Example:
        Quick start::

            from sportsdataverse.mma import espn_mma_player_record, parse_mma_record
            raw = espn_mma_player_record(athlete_id=4049391, league="ufc", return_parsed=False)
            df = parse_mma_record(raw)
            print(df.select("record", "ko_tko_wins", "submission_wins"))
    """
    rows = []
    for item in _dicts(_dict(payload).get("items")):
        stats = {s.get("name"): s.get("value") for s in _dicts(item.get("stats"))}
        rows.append(
            {
                "athlete_id": _ref_int(item, "athletes"),
                "record_type": _text(item.get("type")),
                "record_name": _text(item.get("displayName")),
                "record": _text(item.get("summary")),
                "win_percentage": _number(item.get("value")),
                **{name: _int(stats.get(key)) for name, key in _RECORD_STATS.items()},
            }
        )
    return _frame(rows, MMA_RECORD_SCHEMA, return_as_pandas)
