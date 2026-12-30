"""SPADL actions and minutes played from the open Wyscout event data (port of socceraction's converter).

Ported to polars from socceraction ``spadl/wyscout.py`` and ``data/wyscout/loader.py``
(https://github.com/ML-KULeuven/socceraction, commit 93a1242).

MIT License. Copyright (c) 2019 KU Leuven Machine Learning Research Group.
Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
associated documentation files (the "Software"), to deal in the Software without restriction,
including without limitation the rights to use, copy, modify, merge, publish, distribute,
sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions: The above copyright notice and this
permission notice shall be included in all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES
OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

Departures from the original: every action attacks left to right, as in :func:`soccer_spadl`, so no home team is
needed; Wyscout's player ``0`` (nobody) is null; a frame may hold any number of matches.

Why not :func:`soccer_spadl` on kloppy's Wyscout reader: it has no take-ons, goal kicks or own goals from these files,
and turns every ground duel into a tackle (246 in the 2018 World Cup final, where the original has 9).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse.soccer.spadl import (
    _BODYPART,
    _RESULT,
    _TYPE,
    ACTIONTYPES,
    BODYPARTS,
    FIELD_LENGTH,
    FIELD_WIDTH,
    MIN_DRIBBLE_LENGTH,
    RESULTS,
    SPADL_COLUMNS,
    _add_dribbles,
    _empty,
    _fix_clearances,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["soccer_wyscout_minutes", "soccer_wyscout_spadl"]

_PERIODS = {"1H": 1, "2H": 2, "E1": 3, "E2": 4, "P": 5}
_TAGS = {
    101: "goal",
    102: "own_goal",
    401: "left_foot",
    402: "right_foot",
    403: "head_body",
    503: "take_on_left",
    504: "take_on_right",
    801: "high",
    1001: "fairplay",
    1302: "missed_ball",
    1401: "interception",
    1601: "sliding_tackle",
    1701: "red_card",
    1702: "yellow_card",
    1703: "second_yellow_card",
    1801: "accurate",
    1802: "not_accurate",
    2101: "blocked",
}
# where a shot went, from its position tag: (tags, end x, end y) in percent of the pitch; a later row wins
_SHOT_ENDS: tuple[tuple[tuple[int, ...], float], ...] = (
    ((1201, 1203, 1207), 50.0),  # goal, center
    ((1202, 1206, 1209), 55.0),  # goal, right
    ((1204, 1205, 1208), 45.0),  # goal, left
    ((1214, 1221), 50.0),  # over the bar, or on it
    ((1210, 1213, 1216), 60.0),  # out, right
    ((1211, 1212, 1215), 40.0),  # out, left
    ((1218, 1219, 1222), 55.38),  # post, left (the original's values)
    ((1217, 1220, 1223), 44.62),  # post, right
)
_DUEL, _FOUL, _OFFSIDE, _PASS, _SAVE, _SHOT = 1, 2, 6, 8, 9, 10  # Wyscout event types


def _next(column: str, n: int = 1) -> pl.Expr:
    return pl.col(column).shift(-n).over("game_id")


def _true(expr: pl.Expr) -> pl.Expr:
    return expr.fill_null(False)


def _table(events: Iterable[Mapping[str, Any]]) -> pl.DataFrame:
    rows: dict[str, list[Any]] = {
        c: []
        for c in (
            "game_id", "event_id", "period_id", "milliseconds", "team_id", "player_id", "type_id", "subtype_id",
            "start_x", "start_y", "end_x", "end_y", "tags",
        )
    }  # fmt: skip
    for e in events:
        spots = e.get("positions") or []
        first = spots[0] if 0 < len(spots) <= 2 else {}
        last = spots[-1] if 0 < len(spots) <= 2 else {}
        player = e.get("playerId")
        rows["game_id"].append(str(e["matchId"]))
        rows["event_id"].append(str(e["id"]))
        rows["period_id"].append(_PERIODS[e["matchPeriod"]])
        rows["milliseconds"].append(float(e["eventSec"]) * 1000)
        rows["team_id"].append(str(e["teamId"]))
        rows["player_id"].append(str(player) if player else None)
        rows["type_id"].append(int(e.get("eventId") or 0))
        rows["subtype_id"].append(int(e.get("subEventId") or 0))
        rows["start_x"].append(first.get("x"))
        rows["start_y"].append(first.get("y"))
        rows["end_x"].append(last.get("x"))
        rows["end_y"].append(last.get("y"))
        rows["tags"].append([int(t["id"]) for t in e.get("tags") or []])
    schema: dict[str, Any] = {
        "game_id": pl.Utf8, "event_id": pl.Utf8, "period_id": pl.Int64, "milliseconds": pl.Float64,
        "team_id": pl.Utf8, "player_id": pl.Utf8, "type_id": pl.Int64, "subtype_id": pl.Int64,
        "start_x": pl.Float64, "start_y": pl.Float64, "end_x": pl.Float64, "end_y": pl.Float64,
        "tags": pl.List(pl.Int64),
    }  # fmt: skip
    df = pl.DataFrame(rows, schema=schema)
    return df.with_columns(pl.col("tags").list.contains(tag).alias(name) for tag, name in _TAGS.items())


def _shot_ends(df: pl.DataFrame) -> pl.DataFrame:
    shot = pl.col("subtype_id").is_in([33, 100])
    end_x, end_y = pl.col("end_x"), pl.col("end_y")
    for tags, y in _SHOT_ENDS:
        here = shot & pl.any_horizontal(pl.col("tags").list.contains(t) for t in tags)
        end_x = pl.when(here).then(100.0).otherwise(end_x)
        end_y = pl.when(here).then(y).otherwise(end_y)
    blocked = pl.col("blocked") & (shot | (pl.col("type_id") == _PASS))
    return df.with_columns(
        end_x=pl.when(blocked).then("start_x").otherwise(end_x), end_y=pl.when(blocked).then("start_y").otherwise(end_y)
    )


def _duels(df: pl.DataFrame) -> pl.DataFrame:
    """A duel that puts the ball out is a failed pass, one with a take-on a take-on; the other duels go."""
    out = _true(
        (pl.col("type_id") == _DUEL)
        & (_next("type_id") == _DUEL)
        & (_next("subtype_id", 2) == 50)
        & (pl.col("period_id") == _next("period_id", 2))
    )
    won = out & _true(pl.col("team_id") != _next("team_id", 2))
    won_next = out & _true(_next("team_id") != _next("team_id", 2))
    on_foot = (won & (pl.col("subtype_id") != 10)) | (won_next & _true(_next("subtype_id") != 10))
    df = df.with_columns(
        _won=won | won_next, _foot=on_foot, _x=100 - _next("start_x", 2), _y=100 - _next("start_y", 2)
    ).with_columns(
        type_id=pl.when("_won").then(_PASS).otherwise("type_id"),
        subtype_id=pl.when("_foot").then(85).when("_won").then(82).otherwise("subtype_id"),
        accurate=pl.col("accurate") & ~pl.col("_won"),
        not_accurate=pl.col("not_accurate") | pl.col("_won"),
        end_x=pl.when("_won").then("_x").otherwise("end_x"),
        end_y=pl.when("_won").then("_y").otherwise("end_y"),
    )
    keep = ((pl.col("subtype_id") == 11) & (pl.col("take_on_left") | pl.col("take_on_right"))) | pl.col(
        "sliding_tackle"
    )
    df = df.with_columns(type_id=pl.when(keep).then(0).otherwise("type_id"))
    return df.filter(pl.col("type_id") != _DUEL).drop("_won", "_foot", "_x", "_y")


def _interceptions(df: pl.DataFrame) -> pl.DataFrame:
    """A pass, clearance or touch that is also an interception becomes two events, the interception first."""
    extra = df.filter(
        pl.col("interception") & ((pl.col("type_id") == _PASS) | pl.col("subtype_id").is_in([70, 71]))
    ).with_columns(
        *(pl.lit(name == "interception").alias(name) for name in _TAGS.values()),
        type_id=pl.lit(0, dtype=pl.Int64),
        subtype_id=pl.lit(0, dtype=pl.Int64),
        end_x=pl.col("start_x"),
        end_y=pl.col("start_y"),
    )
    return pl.concat([extra, df]).sort(["_game", "period_id", "milliseconds"], maintain_order=True)


def _offsides(df: pl.DataFrame) -> pl.DataFrame:
    offside = _true((_next("type_id") == _OFFSIDE) & (pl.col("type_id") == _PASS))
    return df.with_columns(offside=offside).filter(pl.col("type_id") != _OFFSIDE)


def _touches(df: pl.DataFrame) -> pl.DataFrame:
    """A touch that ends where another player starts is a pass."""
    passed = _true(
        (pl.col("subtype_id") == 72)
        & ~pl.col("interception")
        & ~pl.col("missed_ball")
        & (pl.col("player_id").fill_null("0") != _next("player_id").fill_null("0"))
        & ((pl.col("end_x") - _next("start_x")).abs() < MIN_DRIBBLE_LENGTH)
        & ((pl.col("end_y") - _next("start_y")).abs() < MIN_DRIBBLE_LENGTH)
    )
    same_team = _true(pl.col("team_id") == _next("team_id"))
    return df.with_columns(
        type_id=pl.when(passed).then(_PASS).otherwise("type_id"),
        subtype_id=pl.when(passed).then(85).otherwise("subtype_id"),
        accurate=pl.when(passed).then(same_team).otherwise("accurate"),
        not_accurate=pl.when(passed).then(~same_team).otherwise("not_accurate"),
    )


def _simulations(df: pl.DataFrame) -> pl.DataFrame:
    """A dive is a failed take-on, unless one was already recorded just before it."""

    def before(column: str) -> pl.Expr:
        return _true(pl.col(column).shift(1).over("game_id"))

    dive = pl.col("subtype_id") == 25
    recorded = before("take_on_left") | (before("take_on_right") & before("not_accurate"))
    df = df.with_columns(_dive=dive & ~recorded, _drop=dive & recorded)
    df = df.with_columns(
        type_id=pl.when("_dive").then(0).otherwise("type_id"),
        subtype_id=pl.when("_dive").then(0).otherwise("subtype_id"),
        accurate=pl.col("accurate") & ~pl.col("_dive"),
        not_accurate=pl.col("not_accurate") | pl.col("_dive"),
        take_on_left=pl.col("take_on_left") | pl.col("_dive"),
    )
    return df.filter(~pl.col("_drop")).drop("_dive", "_drop")


def _names() -> dict[str, pl.Expr]:
    """The type, result and body part of each event, first match first."""
    kind, sub = pl.col("type_id"), pl.col("subtype_id")
    body = (
        pl.when(sub.is_in([81, 36, 21, 90, 91])).then(pl.lit("other"))
        .when(sub == 82).then(pl.lit("head"))
        .when((kind == _SHOT) & pl.col("head_body")).then(pl.lit("head/other"))
        .when("left_foot").then(pl.lit("foot_left"))
        .when("right_foot").then(pl.lit("foot_right"))
        .otherwise(pl.lit("foot"))
    )  # fmt: skip
    action = (
        pl.when("fairplay").then(pl.lit("non_action"))
        .when("own_goal").then(pl.lit("bad_touch"))
        .when((kind == _PASS) & (sub == 80)).then(pl.lit("cross"))
        .when(kind == _PASS).then(pl.lit("pass"))
        .when(sub == 36).then(pl.lit("throw_in"))
        .when((sub == 30) & pl.col("high")).then(pl.lit("corner_crossed"))
        .when(sub == 30).then(pl.lit("corner_short"))
        .when(sub == 32).then(pl.lit("freekick_crossed"))
        .when(sub == 31).then(pl.lit("freekick_short"))
        .when(sub == 34).then(pl.lit("goalkick"))
        .when((kind == _FOUL) & ~sub.is_in([22, 23, 24, 26])).then(pl.lit("foul"))
        .when(kind == _SHOT).then(pl.lit("shot"))
        .when(sub == 35).then(pl.lit("shot_penalty"))
        .when(sub == 33).then(pl.lit("shot_freekick"))
        .when(kind == _SAVE).then(pl.lit("keeper_save"))
        .when(sub == 71).then(pl.lit("clearance"))
        .when((sub == 72) & pl.col("not_accurate")).then(pl.lit("bad_touch"))
        .when(sub == 70).then(pl.lit("dribble"))
        .when(pl.col("take_on_left") | pl.col("take_on_right")).then(pl.lit("take_on"))
        .when("sliding_tackle").then(pl.lit("tackle"))
        .when(pl.col("interception") & sub.is_in([0, 10, 11, 12, 13, 72])).then(pl.lit("interception"))
        .otherwise(pl.lit("non_action"))
    )  # fmt: skip
    result = (
        pl.when("offside").then(pl.lit("offside"))
        .when((kind == _FOUL) & pl.col("yellow_card")).then(pl.lit("yellow_card"))
        .when((kind == _FOUL) & (pl.col("second_yellow_card") | pl.col("red_card"))).then(pl.lit("red_card"))
        .when(kind == _FOUL).then(pl.lit("fail"))
        .when("goal").then(pl.lit("success"))
        .when("own_goal").then(pl.lit("owngoal"))
        .when(sub.is_in([100, 33, 35])).then(pl.lit("fail"))
        .when("accurate").then(pl.lit("success"))
        .when("not_accurate").then(pl.lit("fail"))
        .otherwise(pl.lit("success"))
    )  # fmt: skip
    return {"type_name": action, "result_name": result, "bodypart_name": body}


def _fix_actions(df: pl.DataFrame) -> pl.DataFrame:
    """Meters, and the starts, ends and results Wyscout leaves out or turns around."""
    x = {c: (pl.col(c) * FIELD_LENGTH / 100).clip(0, FIELD_LENGTH) for c in ("start_x", "end_x")}
    y = {c: ((100 - pl.col(c)) * FIELD_WIDTH / 100).clip(0, FIELD_WIDTH) for c in ("start_y", "end_y")}
    df = df.with_columns(**x, **y)
    goalkick, foul = pl.col("type_name") == "goalkick", pl.col("type_name") == "foul"
    save = pl.col("type_name") == "keeper_save"
    kept = _true(pl.col("team_id") == _next("team_id"))
    save_x, save_y = FIELD_LENGTH - pl.col("end_x"), FIELD_WIDTH - pl.col("end_y")
    df = df.with_columns(
        start_x=pl.when(goalkick).then(5.0).when(save).then(save_x).otherwise("start_x"),
        start_y=pl.when(goalkick).then(34.0).when(save).then(save_y).otherwise("start_y"),
        end_x=pl.when(foul).then("start_x").when(save).then(save_x).otherwise("end_x"),
        end_y=pl.when(foul).then("start_y").when(save).then(save_y).otherwise("end_y"),
        result_name=pl.when(goalkick & kept)
        .then(pl.lit("success"))
        .when(goalkick)
        .then(pl.lit("fail"))
        .otherwise("result_name"),
    )

    def before(column: str) -> pl.Expr:
        return pl.col(column).shift(1).over("game_id")

    beaten = _true(  # the save Wyscout records on a goal
        save
        & (before("time_seconds") + 10 > pl.col("time_seconds"))
        & before("type_name").is_in(["shot", "shot_penalty", "shot_freekick"])
        & (before("result_name") == "success")
    )
    return df.filter(~beaten)


def soccer_wyscout_spadl(
    events: Iterable[Mapping[str, Any]], *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Convert the open Wyscout events of one or more matches to SPADL actions.

    The data is every match of the 2017-18 season of five European leagues, the 2018 World Cup and Euro 2016
    (https://doi.org/10.6084/m9.figshare.c.4415000, CC BY 4.0: credit Pappalardo and others, 2019).

    Args:
        events: Wyscout events as in the files ``events_<competition>.json``: mappings with ``matchId``, ``eventId``,
            ``subEventId``, ``tags``, ``positions`` and so on. Any number of matches, each in its own order.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        The columns of :func:`soccer_spadl`, one row per action. Every action attacks left to right. No events give a
        zero-row frame.

    Raises:
        KeyError: An event has no ``matchId``, ``matchPeriod`` or ``teamId``, or a period Wyscout does not name.

    Example:
        Quick start::

            import json
            from sportsdataverse.soccer import soccer_wyscout_spadl
            events = json.load(open("events_World_Cup.json"))
            actions = soccer_wyscout_spadl(events)

        Pipeline next step (one line)::

            actions.group_by("type_name").len().sort("len", descending=True)

    See Also:
        * `socceraction`_ -- the original converter (MIT), ported here

    .. _socceraction: https://github.com/ML-KULeuven/socceraction
    """
    df = _table(events)
    if df.is_empty():
        out = _empty()
        return out.to_pandas() if return_as_pandas else out
    # one match after the other, by id, and the events of each in the order they came in
    df = df.with_columns(_game=pl.col("game_id").rank("dense")).sort("_game", maintain_order=True)
    df = _simulations(_touches(_offsides(_interceptions(_duels(_shot_ends(df))))))
    df = (
        df.with_columns(time_seconds=pl.col("milliseconds") / 1000, **_names())
        .rename({"event_id": "original_event_id"})
        .filter(pl.col("type_name") != "non_action")
        .drop("type_id", "subtype_id")
    )
    df = _fix_actions(df).with_columns(
        type_id=pl.col("type_name").replace_strict(_TYPE, return_dtype=pl.Int64),
        result_id=pl.col("result_name").replace_strict(_RESULT, return_dtype=pl.Int64),
        bodypart_id=pl.col("bodypart_name").replace_strict(_BODYPART, return_dtype=pl.Int64),
    )
    number = pl.int_range(pl.len()).over("game_id").cast(pl.Int64)
    df = _add_dribbles(_fix_clearances(df).with_columns(action_id=number)).with_columns(action_id=number)
    out = df.with_columns(
        type_name=pl.col("type_id").replace_strict(dict(enumerate(ACTIONTYPES)), return_dtype=pl.Utf8),
        result_name=pl.col("result_id").replace_strict(dict(enumerate(RESULTS)), return_dtype=pl.Utf8),
        bodypart_name=pl.col("bodypart_id").replace_strict(dict(enumerate(BODYPARTS)), return_dtype=pl.Utf8),
    ).select(list(SPADL_COLUMNS))
    return out.to_pandas() if return_as_pandas else out


def _expand(minute: int, periods: list[int]) -> int:
    """The match clock with the stoppage time of the periods before it."""
    regular = (45, 45, 15, 15, 0)
    out = minute
    for i in range(len(periods) - 1):
        if minute <= sum(regular[: i + 1]):
            break
        out += periods[i] - regular[i]
    return out


def soccer_wyscout_minutes(
    matches: Iterable[Mapping[str, Any]], actions: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Minutes each player played in the open Wyscout matches, stoppage time included.

    Args:
        matches: Wyscout matches as in the files ``matches_<competition>.json``.
        actions: The :func:`soccer_wyscout_spadl` actions of the same matches, which give the length of each period.
            A match with no action there is left out. Substitutions beyond the observed duration
            do not add minutes or players.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per player and match: ``game_id``, ``team_id``, ``player_id``, ``is_starter`` and ``minutes_played``.

    Example:
        Quick start::

            import json
            from sportsdataverse.soccer import soccer_wyscout_minutes, soccer_wyscout_spadl
            actions = soccer_wyscout_spadl(json.load(open("events_World_Cup.json")))
            minutes = soccer_wyscout_minutes(json.load(open("matches_World_Cup.json")), actions)

        Pipeline next step (one line)::

            minutes.group_by("player_id").agg(pl.col("minutes_played").sum())

    See Also:
        * `socceraction`_ -- the original (MIT), ported here

    .. _socceraction: https://github.com/ML-KULeuven/socceraction
    """
    ends = (
        actions.filter(pl.col("period_id") < 5)
        .group_by("game_id", "period_id")
        .agg(pl.col("time_seconds").max())
        .sort("game_id", "period_id")
    )
    lengths: dict[str, list[int]] = {}
    for game, _, seconds in ends.iter_rows():
        lengths.setdefault(game, []).append(round(seconds / 60))
    rows: list[tuple[str, str, str, bool, int]] = []
    for match in matches:
        game = str(match["wyId"])
        if game not in lengths:
            continue
        periods = lengths[game]
        duration = sum(periods)
        for team in match["teamsData"].values():
            formation = team.get("formation") or {}
            lineup, bench = formation.get("lineup") or [], formation.get("bench") or []
            off = {p["playerId"]: duration for p in lineup}
            on = dict.fromkeys(off, 0)
            swaps = formation.get("substitutions") or []
            for swap in swaps if isinstance(swaps, list) else []:  # Wyscout writes "null" for none
                minute = _expand(int(swap["minute"]), periods)
                # A partial action feed can end before the substitutions in the match sheet.
                if minute > duration:
                    continue
                off[swap["playerOut"]] = minute
                on[swap["playerIn"]], off[swap["playerIn"]] = minute, duration
            for p in [*lineup, *bench]:
                if p["playerId"] in off and str(p.get("redCards") or "0") != "0":
                    off[p["playerId"]] = min(off[p["playerId"]], _expand(int(p["redCards"]), periods))
            starters = {p["playerId"] for p in lineup}
            rows += [
                (game, str(team["teamId"]), str(p), p in starters, max(off[p] - on[p], 0)) for p in on if p in off and p
            ]
    out = pl.DataFrame(
        rows,
        schema={
            "game_id": pl.Utf8,
            "team_id": pl.Utf8,
            "player_id": pl.Utf8,
            "is_starter": pl.Boolean,
            "minutes_played": pl.Int64,
        },
        orient="row",
    )
    return out.to_pandas() if return_as_pandas else out
