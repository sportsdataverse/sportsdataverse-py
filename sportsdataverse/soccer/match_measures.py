"""Passing, pressing and territory measures of a match, from SPADL actions.

Every function takes the frame :func:`~sportsdataverse.soccer.spadl.soccer_spadl` returns, so any provider
kloppy reads works, and one frame may hold several matches. The definitions are written fresh from their
usual public meaning and stated on each function; providers differ in the details, so compare values made
by the same function. The penalty shoot-out (period 5) is never counted.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import polars as pl

from sportsdataverse.soccer.spadl import FIELD_LENGTH, FIELD_WIDTH
from sportsdataverse.soccer.xthreat import MOVE_TYPES, XThreat, soccer_xthreat_rate

if TYPE_CHECKING:  # pragma: no cover
    import pandas as pd

__all__ = [
    "soccer_match_measures",
    "soccer_pass_network",
    "soccer_progressive_actions",
    "soccer_xthreat_timeline",
]

OPEN_PASSES: tuple[str, ...] = ("pass", "cross")
SET_PIECES: tuple[str, ...] = (
    "throw_in",
    "freekick_crossed",
    "freekick_short",
    "corner_crossed",
    "corner_short",
    "goalkick",
    "shot_penalty",
    "shot_freekick",
)
SHOTS: tuple[str, ...] = ("shot", "shot_penalty", "shot_freekick")
ALL_PASSES: tuple[str, ...] = OPEN_PASSES + tuple(t for t in SET_PIECES if t not in SHOTS)
ON_BALL: tuple[str, ...] = (*OPEN_PASSES, "dribble", "take_on", "shot", *SET_PIECES)
DEFENSIVE_ACTIONS: tuple[str, ...] = ("tackle", "interception", "foul")

PRESS_ZONE: float = 0.6 * FIELD_LENGTH  # the passing side's own 60 % of the pitch
FINAL_THIRD_X: float = 2 / 3 * FIELD_LENGTH
BOX_X: float = FIELD_LENGTH - 16.5
BOX_HALF_WIDTH: float = 20.16
HIGH_TURNOVER_DISTANCE: float = 40.0
PROGRESSIVE_GAIN: float = 9.144  # 10 yards
PROGRESSIVE_MIN_X: float = 0.4 * FIELD_LENGTH

_KEYS = ["game_id", "team_id"]
_COUNTS: tuple[str, ...] = (
    "passes",
    "passes_completed",
    "final_third_passes",
    "box_entries",
    "progressive_passes",
    "progressive_carries",
    "press_zone_defensive_actions",
    "high_turnovers",
    "high_turnover_shots",
    "high_turnover_goals",
)


def _is(*types: str) -> pl.Expr:
    return pl.col("type_name").is_in(list(types))


def _goal_distance(prefix: str) -> pl.Expr:
    dx, dy = FIELD_LENGTH - pl.col(f"{prefix}_x"), FIELD_WIDTH / 2 - pl.col(f"{prefix}_y")
    return (dx * dx + dy * dy).sqrt()


def _in_box(prefix: str) -> pl.Expr:
    y = pl.col(f"{prefix}_y")
    return (pl.col(f"{prefix}_x") >= BOX_X) & ((y - FIELD_WIDTH / 2).abs() <= BOX_HALF_WIDTH)


def _box_entry() -> pl.Expr:
    return _is(*MOVE_TYPES) & (pl.col("result_name") == "success") & ~_in_box("start") & _in_box("end")


def _progressive() -> pl.Expr:
    gained = _goal_distance("start") - _goal_distance("end") >= PROGRESSIVE_GAIN
    moved = _is(*MOVE_TYPES) & (pl.col("result_name") == "success")
    return ((moved & gained & (pl.col("start_x") >= PROGRESSIVE_MIN_X)) | _box_entry()).fill_null(False)


def _played(actions: pl.DataFrame) -> pl.DataFrame:
    """Actions of known teams outside the shoot-out, in match order."""
    kept = actions.filter((pl.col("period_id") <= 4) & pl.col("team_id").is_not_null())
    return kept.sort("game_id", "action_id", maintain_order=True)


def _spells(actions: pl.DataFrame) -> pl.DataFrame:
    """On-ball actions with ``spell``: a run of one team's actions.

    The other team's action, a set piece, a goal and the end of a period each end a spell.
    """
    ball = actions.filter(_is(*ON_BALL)).with_columns(_is(*SET_PIECES).alias("_dead"))
    period = ["game_id", "period_id"]
    changed = (pl.col("team_id") != pl.col("team_id").shift(1).over(period)).alias("_changed")
    scored = _is(*SHOTS) & (pl.col("result_name") == "success")
    ball = ball.with_columns(changed, scored.shift(1).over(period).fill_null(False).alias("_after_goal"))
    starts = pl.col("_changed").is_null() | pl.col("_changed") | pl.col("_dead") | pl.col("_after_goal")
    return ball.with_columns(starts.cum_sum().alias("spell"))


def _high_turnovers(actions: pl.DataFrame) -> pl.DataFrame:
    first = pl.col("_changed").first().fill_null(False) & ~pl.col("_dead").first()
    near = _goal_distance("start").first() <= HIGH_TURNOVER_DISTANCE
    shot = _is(*SHOTS)
    spells = (
        _spells(actions)
        .group_by(*_KEYS, "spell")
        .agg(
            (first & near).fill_null(False).alias("won"),
            shot.any().alias("shot"),
            (shot & (pl.col("result_name") == "success")).any().alias("goal"),
        )
        .filter(pl.col("won") == True)
    )
    return spells.group_by(_KEYS).agg(
        pl.len().alias("high_turnovers"),
        pl.col("shot").sum().alias("high_turnover_shots"),
        pl.col("goal").sum().alias("high_turnover_goals"),
    )


def soccer_progressive_actions(actions: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Flag the passes and carries that move the ball well towards goal.

    An action is progressive when it is a completed open-play pass, cross or carry that either ends at
    least 10 yards (9.144 m) nearer the center of the opponent's goal than it began, or goes into the
    penalty area from outside it. Actions that begin in the team's own 40 % of the pitch count only when
    they reach the penalty area.

    Args:
        actions: SPADL actions from :func:`soccer_spadl`.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        ``actions`` with ``goal_distance_gained`` (meters, negative when the ball went away from goal),
        ``is_box_entry`` and ``is_progressive``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.soccer import soccer_open_dataset, soccer_progressive_actions, soccer_spadl
            moves = soccer_progressive_actions(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
            print(moves.group_by("player_id").agg(pl.col("is_progressive").sum()).sort("is_progressive").tail())

    See Also:
        * :func:`soccer_match_measures` -- the same counts for each team
    """
    out = actions.with_columns(
        (_goal_distance("start") - _goal_distance("end")).alias("goal_distance_gained"),
        _box_entry().fill_null(False).alias("is_box_entry"),
        _progressive().alias("is_progressive"),
    )
    return out.to_pandas() if return_as_pandas else out


def soccer_match_measures(actions: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Passing, territory and pressing measures, one row for each team in each match.

    * **Passes** are open-play passes and crosses, completed or not. Set pieces are left out.
    * **Field tilt** is the team's share of both teams' passes that begin in the attacking third.
    * **PPDA** is the opponent's passes in its own 60 % of the pitch divided by the team's tackles,
      interceptions and fouls in that same area. Lower means more pressing.
    * A **high turnover** is a spell of possession won from the opponent in open play that begins within
      40 m of the opponent's goal. A spell ends when the other team plays the ball, at a set piece
      or at a goal.

    Args:
        actions: SPADL actions from :func:`soccer_spadl`; one frame may hold several matches.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per team and match, sorted by ``game_id`` and ``team_id``. ``ppda``, ``field_tilt`` and
        ``pass_share`` are null when their denominator is zero. No actions gives a zero-row frame with
        the same columns.

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_match_measures, soccer_open_dataset, soccer_spadl
            measures = soccer_match_measures(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
            print(measures.select("team_id", "field_tilt", "ppda", "high_turnovers"))

    See Also:
        * :func:`soccer_progressive_actions` -- the action-level flags behind the progressive counts
        * :func:`soccer_pass_network` -- who passed to whom
    """
    played = _played(actions)
    passes, done = _is(*OPEN_PASSES), pl.col("result_name") == "success"
    pressed = _is(*DEFENSIVE_ACTIONS) & (pl.col("start_x") >= FIELD_LENGTH - PRESS_ZONE)
    teams = played.group_by(_KEYS).agg(
        passes.sum().alias("passes"),
        (passes & done).sum().alias("passes_completed"),
        (passes & (pl.col("start_x") >= FINAL_THIRD_X)).sum().alias("final_third_passes"),
        _box_entry().sum().alias("box_entries"),
        (_progressive() & passes).sum().alias("progressive_passes"),
        (_progressive() & _is("dribble")).sum().alias("progressive_carries"),
        (passes & (pl.col("start_x") <= PRESS_ZONE)).sum().alias("_own_zone_passes"),
        pressed.sum().alias("press_zone_defensive_actions"),
    )
    teams = teams.join(_high_turnovers(played), on=_KEYS, how="left")

    def both(column: str) -> pl.Expr:
        return pl.col(column).sum().over("game_id")

    def ratio(top: pl.Expr, bottom: pl.Expr) -> pl.Expr:
        return pl.when(bottom > 0).then(top / bottom)

    allowed = both("_own_zone_passes").cast(pl.Int64) - pl.col("_own_zone_passes").cast(pl.Int64)
    out = teams.with_columns(
        ratio(pl.col("passes"), both("passes")).alias("pass_share"),
        ratio(pl.col("final_third_passes"), both("final_third_passes")).alias("field_tilt"),
        allowed.alias("opponent_press_zone_passes"),
        ratio(allowed, pl.col("press_zone_defensive_actions")).alias("ppda"),
        *(pl.col(c).fill_null(0).cast(pl.Int64) for c in _COUNTS),
    )
    order = [
        *_KEYS,
        "passes",
        "passes_completed",
        "pass_share",
        "progressive_passes",
        "progressive_carries",
        "final_third_passes",
        "field_tilt",
        "box_entries",
        "opponent_press_zone_passes",
        "press_zone_defensive_actions",
        "ppda",
        "high_turnovers",
        "high_turnover_shots",
        "high_turnover_goals",
    ]
    out = out.select(order).sort(_KEYS)
    return out.to_pandas() if return_as_pandas else out


def _before_first_substitute(actions: pl.DataFrame) -> pl.DataFrame:
    """Each team's actions before its twelfth player first acts, without the pass that found that player."""
    debuts = actions.drop_nulls("player_id").group_by(*_KEYS, "player_id").agg(pl.col("action_id").min())
    rank = pl.col("action_id").rank("ordinal").over(_KEYS)
    cut = debuts.filter(rank == 12).select(*_KEYS, pl.col("action_id").alias("_cut"))
    kept = actions.join(cut, on=_KEYS, how="left", maintain_order="left")
    # Filtered feeds can skip action ids. Look up the actual next action in the
    # period so that a pass to the first substitute stays out of the network.
    next_id = pl.col("action_id").shift(-1).over("game_id", "period_id")
    finds_sub = (next_id == pl.col("_cut")) & (pl.col("_next_team") == pl.col("team_id"))
    before = (pl.col("action_id") < pl.col("_cut")) & ~finds_sub.fill_null(False)
    return kept.filter(pl.col("_cut").is_null() | before).drop("_cut")


def soccer_pass_network(
    actions: pl.DataFrame, *, starters_only: bool = True, return_as_pandas: bool = False
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """Who passed to whom, and where each player passed and received.

    SPADL names no receiver, so the receiver of a completed pass is the teammate who makes the next
    action in the same period. A completed pass followed by an opponent's action (a tackle on the
    receiver, for example) or by the passer's own has no receiver and joins no link.

    Args:
        actions: SPADL actions from :func:`soccer_spadl`; one frame may hold several matches.
        starters_only: Stop each team's network when its twelfth player first acts, so average positions
            describe one eleven. ``False`` uses the whole match.
        return_as_pandas: Return pandas DataFrames instead of polars.

    Returns:
        Two frames: ``players`` (one row per player with ``passes`` completed, ``received`` and the
        average position ``x``, ``y`` of those touches) and ``links`` (one row per passer and receiver
        with ``passes``). Positions are meters on the 105 x 68 pitch, attacking left to right.

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_open_dataset, soccer_pass_network, soccer_spadl
            network = soccer_pass_network(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
            print(network["links"].sort("passes", descending=True).head())

    See Also:
        * :func:`soccer_match_measures` -- team totals from the same actions
    """
    played = _played(actions)
    period = ["game_id", "period_id"]
    following = played.with_columns(
        pl.col("player_id").shift(-1).over(period).alias("receiver_id"),
        pl.col("team_id").shift(-1).over(period).alias("_next_team"),
    )
    if starters_only:
        following = _before_first_substitute(following)
    done = following.filter(_is(*ALL_PASSES) & (pl.col("result_name") == "success"))
    linked = done.filter((pl.col("_next_team") == pl.col("team_id")) & (pl.col("receiver_id") != pl.col("player_id")))
    made = done.select(*_KEYS, "player_id", pl.col("start_x").alias("x"), pl.col("start_y").alias("y"), made=1)
    got = linked.select(
        *_KEYS, pl.col("receiver_id").alias("player_id"), pl.col("end_x").alias("x"), pl.col("end_y").alias("y"), made=0
    )
    touches = pl.concat([made, got]).drop_nulls("player_id")
    players = (
        touches.group_by(*_KEYS, "player_id")
        .agg(
            pl.col("made").sum().cast(pl.Int64).alias("passes"),
            (pl.col("made") == 0).sum().cast(pl.Int64).alias("received"),
            pl.col("x").mean(),
            pl.col("y").mean(),
        )
        .sort(*_KEYS, "player_id")
    )
    links = (
        linked.group_by(*_KEYS, pl.col("player_id").alias("passer_id"), "receiver_id")
        .agg(pl.len().cast(pl.Int64).alias("passes"))
        .sort(*_KEYS, "passer_id", "receiver_id")
    )
    if return_as_pandas:
        return {"players": players.to_pandas(), "links": links.to_pandas()}
    return {"players": players, "links": links}


def soccer_xthreat_timeline(
    actions: pl.DataFrame,
    *,
    minutes: int = 5,
    model: XThreat | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Expected Threat each team created through the match, in slices of ``minutes``.

    ``xt_created`` adds up the positive Expected Threat of completed passes, crosses and carries. Moves
    away from goal are not subtracted. Every slice from kick-off to the period's last action is present
    for both teams, so a quiet spell reads as zero.

    Args:
        actions: SPADL actions from :func:`soccer_spadl`; one frame may hold several matches.
        minutes: Length of a slice in minutes, at least 1.
        model: A fitted :class:`XThreat`; ``None`` uses the bundled grid.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per match, period, slice and team: ``minute`` (the slice's first minute, counted from
        the period's kick-off), ``xt_created``, ``shots`` and ``goals``. Own goals are not in ``goals``.

    Raises:
        ValueError: If ``minutes`` is below 1.

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_open_dataset, soccer_spadl, soccer_xthreat_timeline
            flow = soccer_xthreat_timeline(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))
            print(flow.pivot("team_id", index=["period_id", "minute"], values="xt_created"))

    See Also:
        * :func:`soccer_xthreat_rate` -- the action-level values added up here
    """
    if minutes < 1:
        raise ValueError(f"minutes must be at least 1, got {minutes}")
    rated = cast("pl.DataFrame", soccer_xthreat_rate(_played(actions), model))
    slice_no = (pl.col("time_seconds") / (60 * minutes)).floor().cast(pl.Int64)
    rated = rated.with_columns((slice_no * minutes).alias("minute"))
    key = ["game_id", "period_id", "minute", "team_id"]
    values = rated.group_by(key).agg(
        pl.col("xt_value").clip(lower_bound=0).sum().alias("xt_created"),
        _is(*SHOTS).sum().cast(pl.Int64).alias("shots"),
        (_is(*SHOTS) & (pl.col("result_name") == "success")).sum().cast(pl.Int64).alias("goals"),
    )
    slices = (
        rated.group_by("game_id", "period_id")
        .agg(pl.int_ranges(0, pl.col("minute").max() + 1, minutes).alias("minute"))
        .explode("minute")
    )
    grid = slices.join(rated.select(_KEYS).unique(), on="game_id")
    out = grid.join(values, on=key, how="left").with_columns(pl.col("xt_created", "shots", "goals").fill_null(0))
    out = out.select(*key, "xt_created", "shots", "goals").sort(key)
    return out.to_pandas() if return_as_pandas else out
