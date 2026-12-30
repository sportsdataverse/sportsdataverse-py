"""The clock of a G League period played to a target score, which is not timed.

That is every overtime since 2022-23, and the fourth quarter of 31 cup games of 2022-23 (2052200241 to
2052200271). stats.nba.com publishes such a period in one of two ways:

* every play at ``PT00M00.00S`` (nearly all of them): when a play happened is unknown, only its order is;
* a clock that starts at ``PT99M00.00S`` and runs down until the winning score: the time between plays is right,
  and once the period is over so is the time that was left at each.

The possession engine reads "the same clock" as "the same moment" (a foul and its free throws, a shot and its
and-1), so it merges the possessions of the first kind and moves its substitutions across them. This module
numbers the moments of an untimed period from the order of its plays, for the engine's own use: the published
``seconds_remaining`` is null there, never one of these numbers.

The 2:00 overtimes of 2020-21 and 2021-22 are timed and need none of this.
"""

from __future__ import annotations

from collections.abc import Sequence
from itertools import groupby
from operator import itemgetter
from typing import Any

import polars as pl

#: The first period that can be played to a target score, and the highest clock of a timed quarter and overtime.
_LAST_QUARTER = 4
_LONGEST_QUARTER, _LONGEST_OVERTIME = 720.0, 300.0

#: The working clock starts here and drops a minute at each moment. That keeps it clear of every rule that reads
#: seconds: "the last 2 (or 3) seconds of a period", which a period without an end time does not have, and "within
#: 5 seconds of the last free throw", which holds inside a moment and never across two.
_FIRST_MOMENT = 1_000_000.0
_NEXT_MOMENT = 60.0

#: Rows that never open a moment: the clock is stopped, so they belong to the play before them.
_DEAD_BALL_EVENTS = frozenset(("free_throw", "substitution", "timeout", "replay", "other"))

#: What :func:`working_clock` reads of a row.
_MOMENT_COLUMNS = ("period", "event_type", "sub_type", "action_number", "person_id", "team_id")

#: A trip of one free throw worth one point, which is what follows a made shot.
_ONE_SHOT = ("Free Throw 1 of 1", "Free Throw 1PT")


def is_g_league_game(game_id: object) -> bool:
    """Whether a stats.nba.com game id is a G League one (its cup and tip-off games, ``205...``, included)."""
    return str(game_id or "").startswith("20")


def working_clock(rows: Sequence[dict[str, Any]]) -> list[float]:
    """A decreasing clock for the plays of one untimed period, equal for the plays of one moment.

    A play shares the moment of the play before it when a timed game would give both the same clock: a dead-ball
    row, a row paired with the last (a steal and its turnover share an ``action_number``), the turnover of the
    player who just fouled, a shot-clock or kicked-ball turnover after a rebound, a team rebound between free
    throws, and every row from a made shot to its and-1 free throw.

    Args:
        rows: The period's plays in game order, each with ``event_type``, ``sub_type``, ``action_number``,
            ``person_id`` and ``team_id``.

    Returns:
        One number per row.
    """
    out: list[float] = []
    clock = _FIRST_MOMENT
    and_one = _and_one_rows(rows)
    for i in range(len(rows)):
        if i and i not in and_one and not _shares_moment(rows, i):
            clock -= _NEXT_MOMENT
        out.append(clock)
    return out


def _shares_moment(rows: Sequence[dict[str, Any]], i: int) -> bool:
    row, previous = rows[i], rows[i - 1]
    kind, before = row.get("event_type"), previous.get("event_type")
    if kind in _DEAD_BALL_EVENTS:
        return True
    if row.get("action_number") is not None and row["action_number"] == previous.get("action_number"):
        return True
    subtype = (row.get("sub_type") or "").lower()
    if kind == "turnover":
        return (before == "foul" and row.get("person_id") == previous.get("person_id")) or (
            before == "rebound" and subtype.startswith(("shot clock", "kicked ball"))
        )
    if kind == "rebound":
        return before == "free_throw" and not row.get("team_id")  # a team's rebound: its row has no team_id
    return False


def _and_one_rows(rows: Sequence[dict[str, Any]]) -> set[int]:
    """The rows from a made shot to its team's one free throw: a foul on the shot, or on a teammate as it fell."""
    inside: set[int] = set()
    for i, shot in enumerate(rows):
        if shot.get("event_type") != "made_shot":
            continue
        for j in range(i + 1, len(rows)):
            row = rows[j]
            kind = row.get("event_type")
            if kind == "free_throw":
                if row.get("sub_type") in _ONE_SHOT and row.get("team_id") == shot.get("team_id"):
                    inside |= set(range(i + 1, j + 1))
                break
            placeholder = kind == "turnover" and not (row.get("sub_type") or "").strip()  # the feed's "No Turnover"
            if kind not in _DEAD_BALL_EVENTS | {"foul", "violation"} and not placeholder:
                break
    return inside


def set_untimed_clock(df: pl.DataFrame) -> pl.DataFrame:
    """Give a G League game's untimed periods a clock the event-order repairs can group plays by.

    A fourth quarter or overtime whose plays are all at 0:00 gets :func:`working_clock`, in ``seconds_remaining``
    and, as text, in ``clock``; the feed's own ``clock`` waits in ``_feed_clock`` for :func:`restore_feed_clock`.
    One that counts down from above its longest timed clock (12:00 or 5:00) has its last clock taken off once its
    end row is in, so its ``seconds_remaining`` is the time that was left to play; until then that is unknown, as
    with no clock. Every other period, and every other league, is returned as it came.
    """
    if not is_g_league_game(df["game_id"][0]):
        return df
    if "sub_type" not in df.columns:  # as add_v3_descriptors does for such a payload
        df = df.with_columns(sub_type=pl.lit(None, dtype=pl.Utf8))
    has_id = "action_id" in df.columns and df["action_id"].null_count() == 0  # the event order's own choice of key
    rows = (
        df.with_columns(_id="action_id" if has_id else "action_number")
        .sort("period", pl.col("_id").cast(pl.Int64), "action_number", "payload_position", nulls_last=True)
        .select("payload_position", "seconds_remaining", *_MOMENT_COLUMNS)
        .to_dicts()
    )
    seconds: dict[int, float] = {}
    untimed: set[int] = set()
    for period in sorted({r["period"] for r in rows if (r["period"] or 0) >= _LAST_QUARTER}):
        plays = [r for r in rows if r["period"] == period]
        clocks = [r["seconds_remaining"] for r in plays if r["seconds_remaining"] is not None]
        if not clocks:
            continue
        low, high = min(clocks), max(clocks)
        longest = _LONGEST_QUARTER if period == _LAST_QUARTER else _LONGEST_OVERTIME
        over = any(r["event_type"] == "period" and r["sub_type"] == "end" for r in plays)
        if (low == high == 0.0) or (high > longest and (low == high or not over)):
            untimed |= {r["payload_position"] for r in plays}
            seconds |= {r["payload_position"]: s for r, s in zip(plays, working_clock(plays), strict=True)}
        elif high > longest:
            seconds |= {
                r["payload_position"]: r["seconds_remaining"] - low for r in plays if r["seconds_remaining"] is not None
            }
    if not seconds:
        return df
    position = pl.col("payload_position")
    df = df.with_columns(
        position.replace_strict(seconds, default=pl.col("seconds_remaining"), return_dtype=pl.Float64).alias(
            "seconds_remaining"
        ),
        position.is_in(sorted(untimed)).alias("_untimed"),
        pl.col("clock").alias("_feed_clock"),
    )
    moment = pl.format("moment {}", pl.col("seconds_remaining"))
    return df.with_columns(pl.when(pl.col("_untimed")).then(moment).otherwise(pl.col("clock")).alias("clock"))


def restore_feed_clock(df: pl.DataFrame) -> pl.DataFrame:
    """Put the feed's ``clock`` back and leave ``seconds_remaining`` null where the time is unknown."""
    if "_feed_clock" not in df.columns:
        return df
    return df.with_columns(
        pl.col("_feed_clock").alias("clock"),
        pl.when(pl.col("_untimed")).then(None).otherwise(pl.col("seconds_remaining")).alias("seconds_remaining"),
    ).drop("_feed_clock", "_untimed")


def has_untimed_period(enhanced_pbp: pl.DataFrame) -> bool:
    """Whether an enhanced play-by-play holds a period whose plays have an order and no time."""
    if enhanced_pbp.is_empty() or not {"game_id", "period", "seconds_remaining"} <= set(enhanced_pbp.columns):
        return False
    if not is_g_league_game(enhanced_pbp["game_id"][0]):
        return False
    return bool(_untimed_periods(enhanced_pbp.select("game_id", "period", "seconds_remaining").to_dicts()))


def with_working_clock(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """An enhanced play-by-play's rows with :func:`working_clock` in place of each untimed period's null clock.

    The rows given are not changed. Those that get a working clock carry ``_untimed = True``, so a caller that
    writes their time out can write null.
    """
    periods = _untimed_periods(rows)
    if not periods:
        return rows
    out = list(rows)
    for at in periods.values():
        for i, clock in zip(at, working_clock([rows[i] for i in at]), strict=True):
            out[i] = {**rows[i], "seconds_remaining": clock, "_untimed": True}
    return out


def _untimed_periods(rows: Sequence[dict[str, Any]]) -> dict[int, list[int]]:
    """``{period: row positions}`` of the untimed periods among an enhanced play-by-play's rows."""
    if not rows or not is_g_league_game(rows[0].get("game_id")):
        return {}
    periods: dict[int, list[int]] = {}
    for i, row in enumerate(rows):
        if (row.get("period") or 0) >= _LAST_QUARTER:
            periods.setdefault(int(row["period"]), []).append(i)
    return {p: at for p, at in periods.items() if all(rows[i].get("seconds_remaining") is None for i in at)}


def working_seconds(enhanced_pbp: pl.DataFrame) -> pl.DataFrame:
    """The rows of one or more games that lie in untimed periods, with their working clock.

    Args:
        enhanced_pbp: ``enhanced_pbp_from_payload`` output, any row order.

    Returns:
        ``game_id``, ``order_index`` and ``_working`` (Float64), one row per such play.
    """
    late = enhanced_pbp.filter(
        pl.col("game_id").cast(pl.Utf8).str.starts_with("20"),
        pl.col("period") >= _LAST_QUARTER,
        pl.col("order_index").is_not_null(),
    )
    if late.is_empty():
        return enhanced_pbp.clear().select("game_id", "order_index", _working=pl.lit(None, dtype=pl.Float64))
    columns = [c for c in _MOMENT_COLUMNS if c in late.columns]
    rows = (
        late.sort("game_id", "order_index").select("game_id", "order_index", "seconds_remaining", *columns).to_dicts()
    )
    worked = [
        (r["game_id"], r["order_index"], r["seconds_remaining"])
        for _, game in groupby(rows, key=itemgetter("game_id"))
        for r in with_working_clock(list(game))
        if r.get("_untimed")
    ]
    schema = {"game_id": late.schema["game_id"], "order_index": late.schema["order_index"], "_working": pl.Float64}
    return pl.DataFrame(worked, schema=schema, orient="row")
