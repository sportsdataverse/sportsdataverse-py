"""What each action of a soccer match is worth, and player ratings from it (port of socceraction's VAEP and Atomic-VAEP).

Ported to polars from socceraction ``vaep/``, ``atomic/vaep/`` and ``atomic/spadl/base.py``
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

Departures from the original:

- Every window (the actions before, the ten actions of a target) stays within one period, and a penalty shoot-out
  is refused. The original lets a target reach over half-time.
- An own goal counts in the SPADL model too. The original looks for own goals among shots only, and no converter
  writes them there.
- The atomic feature of an interception is set for interceptions. The original looks for the second "interception" of
  its list of types, which no action has.
- The two features that repeat the one-hot action type and body part of an atomic action as a category are left out.
- The trees are fitted with log loss and stopped on matches the caller sets aside, not on a random quarter of the
  same matches' actions.

References: Decroos, T., Bransen, L., Van Haaren, J., Davis, J. "Actions Speak Louder than Goals: Valuing Player Actions
in Soccer", KDD 2019. Decroos, T., Robberechts, P., Davis, J. "Introducing Atomic-SPADL", 2020.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional, Union

import numpy as np
import polars as pl

from sportsdataverse.soccer.spadl import (
    _BODYPART,
    _RESULT,
    ACTIONTYPES,
    BODYPARTS,
    FIELD_LENGTH,
    FIELD_WIDTH,
    RESULTS,
    _add_dribbles,
)
from sportsdataverse.soccer.xthreat import NotFittedError

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["ATOMIC_ACTIONTYPES", "SoccerVAEP", "soccer_atomic_spadl", "soccer_player_rating"]

# "interception" is there twice in the original; its position in the list is the type id, so it stays
ATOMIC_ACTIONTYPES: tuple[str, ...] = (
    *ACTIONTYPES,
    "receival",
    "interception",
    "out",
    "offside",
    "goal",
    "owngoal",
    "yellow_card",
    "red_card",
    "corner",
    "freekick",
)
_ATOMIC = {name: ATOMIC_ACTIONTYPES.index(name) for name in ATOMIC_ACTIONTYPES}
_SHOTS = ("shot", "shot_freekick", "shot_penalty")
_PASSES = (
    "pass", "cross", "throw_in", "freekick_short", "freekick_crossed", "corner_crossed", "corner_short", "clearance",
    "goalkick",
)  # fmt: skip
_TAKEN = ("interception", "tackle", "keeper_punch", "keeper_save", "keeper_claim", "keeper_pick_up")

ACTIONS_AHEAD: int = 10  # a goal within this many actions, the action itself included, counts for it
STATES: int = 3  # the action and the two before it
SAME_PHASE_SECONDS: float = 10.0  # after a longer gap the chances start from zero
PENALTY_GOAL: float = 0.792453  # what a penalty is worth before it is taken
CORNER_GOAL: float = 0.046500  # what a corner is worth before it is taken
_PERIOD_START = {1: 0.0, 2: 2700.0, 3: 5400.0, 4: 6300.0}  # seconds
_PART = ["game_id", "period_id"]


# --- atomic SPADL -----------------------------------------------------------------------------------------------------
def _ids(names: tuple[str, ...]) -> list[int]:
    return [_ATOMIC[n] for n in names]


def _insert(df: pl.DataFrame, extra: pl.DataFrame) -> pl.DataFrame:
    """Put each row of ``extra`` right after the action whose number it carries."""
    out = pl.concat([df.with_columns(_after=0), extra.select(df.columns).with_columns(_after=1)])
    out = out.sort(["game_id", "period_id", "action_id", "_after"], maintain_order=True).drop("_after")
    return out.with_columns(action_id=pl.int_range(pl.len()).over("game_id").cast(pl.Int64))


def _at_the_end(df: pl.DataFrame, type_id: pl.Expr) -> pl.DataFrame:
    """The rows of ``df`` as actions of type ``type_id`` where the action ended."""
    return df.with_columns(
        type_id=type_id.cast(pl.Int64),
        start_x=pl.col("end_x"),
        start_y=pl.col("end_y"),
        result_id=pl.lit(None, pl.Int64),
    )


def _receptions(df: pl.DataFrame) -> pl.DataFrame:
    nxt = {c: pl.col(c).shift(-1).over(_PART) for c in ("team_id", "player_id", "type_id", "time_seconds")}
    df_next = df.with_columns(**{f"_n_{c}": e for c, e in nxt.items()})
    ended = df_next.filter(
        pl.col("type_id").is_in(_ids(_PASSES))
        & pl.col("_n_type_id").is_not_null()
        & ~pl.col("_n_type_id").is_in(_ids(_TAKEN))
    )
    same = pl.col("team_id") == pl.col("_n_team_id")
    offside = pl.col("result_id") == _RESULT["offside"]
    out = ((pl.col("_n_type_id") == _ATOMIC["goalkick"]) & ~same) | (pl.col("_n_type_id") == _ATOMIC["throw_in"])
    lost = ~same & ~out & ~offside
    extra = _at_the_end(
        ended,
        pl.when(offside).then(_ATOMIC["offside"]).when(out).then(_ATOMIC["out"]).when(same).then(_ATOMIC["receival"])
        .otherwise(_ATOMIC["interception"]),
    )  # fmt: skip
    # the one who takes the ball away attacks the other way: turn the pitch around for that team
    extra = ended.select(
        _lost=lost,
        _stays=out | offside,
        _team=pl.when(lost).then("_n_team_id").otherwise("team_id"),
        _time=(pl.col("time_seconds") + pl.col("_n_time_seconds")) / 2,
        _player=pl.when(out | offside).then("player_id").otherwise("_n_player_id"),
    ).hstack(extra)
    x = pl.when("_lost").then(FIELD_LENGTH - pl.col("start_x")).otherwise("start_x")
    y = pl.when("_lost").then(FIELD_WIDTH - pl.col("start_y")).otherwise("start_y")
    extra = extra.with_columns(
        start_x=x,
        end_x=x,
        start_y=y,
        end_y=y,
        team_id=pl.col("_team"),
        player_id=pl.col("_player"),
        time_seconds=pl.col("_time"),
        bodypart_id=pl.lit(_BODYPART["foot"], pl.Int64),
    )
    return _insert(df, extra)


def _shot_ends(df: pl.DataFrame) -> pl.DataFrame:
    shot = pl.col("type_id").is_in(_ids(_SHOTS))
    goal = shot & (pl.col("result_id") == _RESULT["success"]).fill_null(False)
    own = (pl.col("result_id") == _RESULT["owngoal"]).fill_null(False)
    restart = pl.col("type_id").shift(-1).over(_PART).is_in(_ids(("corner_crossed", "corner_short", "goalkick")))
    out = shot & restart.fill_null(False)
    kind = pl.when(own).then(_ATOMIC["owngoal"]).when(goal).then(_ATOMIC["goal"]).otherwise(_ATOMIC["out"])
    return _insert(df, _at_the_end(df.with_columns(_hit=goal | own | out, _kind=kind).filter("_hit"), pl.col("_kind")))


def _cards(df: pl.DataFrame) -> pl.DataFrame:
    yellow = pl.col("result_id") == _RESULT["yellow_card"]
    carded = df.filter(yellow | (pl.col("result_id") == _RESULT["red_card"]))
    return _insert(df, _at_the_end(carded, pl.when(yellow).then(_ATOMIC["yellow_card"]).otherwise(_ATOMIC["red_card"])))


def soccer_atomic_spadl(
    actions: pl.DataFrame, *, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Split SPADL actions into atomic actions, which have a place and a direction but no result.

    A pass becomes the pass and what came of it: a ``receival``, an ``interception``, or the ball ``out``. A shot that
    scores is followed by a ``goal``, and so on.

    Args:
        actions: SPADL actions of any number of matches from :func:`soccer_spadl` or :func:`soccer_wyscout_spadl`.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per atomic action, sorted by match and time. ``x`` and ``y`` are where it starts and ``dx`` and ``dy`` how far the ball goes,
        in meters. Its team always attacks left to right. No actions give a zero-row frame.

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_atomic_spadl, soccer_open_dataset, soccer_spadl
            atomic = soccer_atomic_spadl(soccer_spadl(soccer_open_dataset("statsbomb", 8658)))

        Pipeline next step (one line)::

            atomic.group_by("type_name").len().sort("len", descending=True)

    See Also:
        * `socceraction`_ -- the original (MIT), ported here

    .. _socceraction: https://github.com/ML-KULeuven/socceraction
    """
    number = pl.int_range(pl.len()).over("game_id").cast(pl.Int64)
    keep = [c for c in actions.columns if not c.endswith("_name")]
    df = _receptions(actions.select(keep).sort("game_id", "period_id", "action_id"))
    df = _add_dribbles(df).select(keep).with_columns(action_id=number)
    df = _cards(_shot_ends(df))
    kind = pl.col("type_id")
    out = df.select(
        "game_id",
        "original_event_id",
        "action_id",
        "period_id",
        "time_seconds",
        "team_id",
        "player_id",
        x=pl.col("start_x"),
        y=pl.col("start_y"),
        dx=pl.col("end_x") - pl.col("start_x"),
        dy=pl.col("end_y") - pl.col("start_y"),
        type_id=pl.when(kind.is_in(_ids(("corner_crossed", "corner_short"))))
        .then(_ATOMIC["corner"])
        .when(kind.is_in(_ids(("freekick_crossed", "freekick_short", "shot_freekick"))))
        .then(_ATOMIC["freekick"])
        .otherwise(kind)
        .cast(pl.Int64),
        bodypart_id=pl.col("bodypart_id"),
    ).with_columns(
        type_name=pl.col("type_id").replace_strict(dict(enumerate(ATOMIC_ACTIONTYPES)), return_dtype=pl.Utf8),
        bodypart_name=pl.col("bodypart_id").replace_strict(dict(enumerate(BODYPARTS)), return_dtype=pl.Utf8),
    )
    return out.to_pandas() if return_as_pandas else out


# --- features, targets and values -------------------------------------------------------------------------------------
def _goals(atomic: bool) -> tuple[pl.Expr, pl.Expr]:
    if atomic:
        return pl.col("type_name") == "goal", pl.col("type_name") == "owngoal"
    return (
        pl.col("type_name").is_in(list(_SHOTS)) & (pl.col("result_name") == "success"),
        pl.col("result_name") == "owngoal",
    )


def _bodypart_flags(i: int) -> dict[str, pl.Expr]:
    part = pl.col(f"_bodypart_id_{i}")
    groups = {
        "foot": ("foot", "foot_left", "foot_right"),
        "head": ("head",),
        "other": ("other",),
        "head/other": ("head", "other", "head/other"),
    }
    return {f"bodypart_{n}_a{i}": part.is_in([_BODYPART[g] for g in group]) for n, group in groups.items()}


def _polar(x: pl.Expr, y: pl.Expr, start: str, i: int) -> dict[str, pl.Expr]:
    dx, dy = (FIELD_LENGTH - x).abs(), (FIELD_WIDTH / 2 - y).abs()
    angle = pl.when((dx == 0) & (dy == 0)).then(0.0).otherwise(pl.arctan2(dy, dx))
    return {f"{start}dist_to_goal_a{i}": (dx**2 + dy**2).sqrt(), f"{start}angle_to_goal_a{i}": angle}


def _state(i: int, atomic: bool) -> dict[str, pl.Expr]:
    """The features of the ``i``-th action back, from the columns ``_<name>_<i>``."""

    def at(name: str) -> pl.Expr:
        return pl.col(f"_{name}_{i}")

    names = ATOMIC_ACTIONTYPES if atomic else ACTIONTYPES
    out = {f"actiontype_{n}_a{i}": at("type_id") == names.index(n) for n in names}
    if not atomic:
        out |= {f"result_{r}_a{i}": at("result_id") == k for k, r in enumerate(RESULTS)}
        out |= {
            f"actiontype_{n}_result_{r}_a{i}": (at("type_id") == j) & (at("result_id") == k)
            for j, n in enumerate(names)
            for k, r in enumerate(RESULTS)
        }
    out |= _bodypart_flags(i)
    out[f"period_id_a{i}"] = pl.col("period_id")
    out[f"time_seconds_a{i}"] = at("time_seconds")
    out[f"time_seconds_overall_a{i}"] = (
        pl.col("period_id").replace_strict(_PERIOD_START, return_dtype=pl.Float64) + at("time_seconds")
    )  # fmt: skip
    if atomic:
        x, y, dx, dy = at("x"), at("y"), at("dx"), at("dy")
        length = (dx**2 + dy**2).sqrt()
        out |= {f"x_a{i}": x, f"y_a{i}": y, **_polar(x, y, "", i)}
        out[f"mov_d_a{i}"] = length
        out[f"mov_angle_a{i}"] = pl.when(dy.abs() < 1e-9).then(0.0).otherwise(pl.arctan2(dy, dx))
        out[f"dx_a{i}"] = pl.when(length > 0).then(dx / length).otherwise(dx)
        out[f"dy_a{i}"] = pl.when(length > 0).then(dy / length).otherwise(dy)
        return out
    sx, sy, ex, ey = at("start_x"), at("start_y"), at("end_x"), at("end_y")
    out |= {f"start_x_a{i}": sx, f"start_y_a{i}": sy, f"end_x_a{i}": ex, f"end_y_a{i}": ey}
    out |= {**_polar(sx, sy, "start_", i), **_polar(ex, ey, "end_", i)}
    out |= {f"dx_a{i}": ex - sx, f"dy_a{i}": ey - sy, f"movement_a{i}": ((ex - sx) ** 2 + (ey - sy) ** 2).sqrt()}
    return out


def _features(actions: pl.DataFrame, atomic: bool) -> pl.DataFrame:
    """One row per action: the action and the two before it, seen by the team of the action, and the score."""
    spots = {"x": FIELD_LENGTH, "y": FIELD_WIDTH, "dx": 0.0, "dy": 0.0}
    if not atomic:
        spots = {"start_x": FIELD_LENGTH, "start_y": FIELD_WIDTH, "end_x": FIELD_LENGTH, "end_y": FIELD_WIDTH}
    plain = ["type_id", "bodypart_id", "time_seconds", "team_id", *([] if atomic else ["result_id"])]
    place = pl.int_range(pl.len()).over(_PART)
    back: list[pl.Expr] = []
    for i in range(STATES):
        # before the first action of a period there is only that action
        def at(name: str, i: int = i) -> pl.Expr:
            return (
                pl.when(place < i).then(pl.col(name).first().over(_PART)).otherwise(pl.col(name).shift(i).over(_PART))
            )

        other = at("team_id") != pl.col("team_id")
        back += [at(c).alias(f"_{c}_{i}") for c in plain]
        back += [pl.when(other).then(far - at(c)).otherwise(at(c)).alias(f"_{c}_{i}") for c, far in spots.items()]
    goal, own = _goals(atomic)
    first = pl.col("team_id") == pl.col("team_id").first().over("game_id")
    by_first, by_second = (goal & first) | (own & ~first), (goal & ~first) | (own & first)
    df = actions.with_columns(
        *back,
        _first=first,
        _score_1=(by_first.cum_sum() - by_first).over("game_id"),
        _score_2=(by_second.cum_sum() - by_second).over("game_id"),
    )
    out: dict[str, pl.Expr] = {}
    for i in range(STATES):
        out |= _state(i, atomic)
    for i in range(1, STATES):
        out[f"team_{i}"] = pl.col(f"_team_id_{i}") == pl.col("team_id")
        out[f"time_delta_{i}"] = pl.col("time_seconds") - pl.col(f"_time_seconds_{i}")
        if not atomic:
            dx, dy = pl.col(f"_end_x_{i}") - pl.col("start_x"), pl.col(f"_end_y_{i}") - pl.col("start_y")
            out |= {f"dx_a0{i}": dx, f"dy_a0{i}": dy, f"mov_a0{i}": (dx**2 + dy**2).sqrt()}
    team = pl.when("_first").then("_score_1").otherwise("_score_2").cast(pl.Float32)
    opponent = pl.when("_first").then("_score_2").otherwise("_score_1").cast(pl.Float32)
    out |= {"goalscore_team": team, "goalscore_opponent": opponent, "goalscore_diff": team - opponent}
    features = df.select(**out)
    return features.with_columns(
        pl.selectors.boolean().cast(pl.UInt8), pl.selectors.numeric().exclude(pl.UInt8).cast(pl.Float32)
    )


def _labels(actions: pl.DataFrame, atomic: bool) -> pl.DataFrame:
    goal, own = _goals(atomic)
    df = actions.select("game_id", "period_id", "team_id", _goal=goal, _own=own)
    scores, concedes = [], []
    for i in range(ACTIONS_AHEAD):
        g, o, team = (pl.col(c).shift(-i).over(_PART) for c in ("_goal", "_own", "team_id"))
        same = team == pl.col("team_id")
        scores.append((g & same) | (o & ~same))
        concedes.append((g & ~same) | (o & same))
    return df.select(
        scores=pl.any_horizontal(scores).fill_null(False), concedes=pl.any_horizontal(concedes).fill_null(False)
    )


def _values(actions: pl.DataFrame, p_scores: pl.Series, p_concedes: pl.Series, atomic: bool) -> pl.DataFrame:
    """What each action added for its team: the chance to score now less the chance before it, and the other way round."""

    def before(column: str) -> pl.Expr:
        return pl.col(column).shift(1).over(_PART).fill_null(pl.col(column))

    goal, own = _goals(atomic)
    df = actions.with_columns(p_scores=p_scores, p_concedes=p_concedes, _over=goal | own)
    same = before("team_id") == pl.col("team_id")
    scoring = pl.when(same).then(before("p_scores")).otherwise(before("p_concedes"))
    conceding = pl.when(same).then(before("p_concedes")).otherwise(before("p_scores"))
    # a goal ends it, and so, for SPADL, does a pause
    fresh = pl.col("_over").shift(1).over(_PART).fill_null(False)
    if not atomic:
        fresh |= (pl.col("time_seconds") - before("time_seconds")).abs() > SAME_PHASE_SECONDS
    scoring, conceding = pl.when(fresh).then(0.0).otherwise(scoring), pl.when(fresh).then(0.0).otherwise(conceding)
    if not atomic:
        kind = pl.col("type_name")
        scoring = (
            pl.when(kind == "shot_penalty").then(PENALTY_GOAL)
            .when(kind.is_in(["corner_crossed", "corner_short"])).then(CORNER_GOAL)
            .otherwise(scoring)
        )  # fmt: skip
    df = df.with_columns(offensive_value=pl.col("p_scores") - scoring, defensive_value=conceding - pl.col("p_concedes"))
    return df.with_columns(vaep_value=pl.col("offensive_value") + pl.col("defensive_value")).drop("_over")


class SoccerVAEP:
    """Value every action by how much it changes the chance to score and to concede in the next ten actions.

    With ``atomic=False`` the input is SPADL (VAEP), with ``atomic=True`` atomic SPADL (Atomic-VAEP). No fitted
    model comes with the package. Fit one on matches of the provider you will use it on: a model fitted on Wyscout data
    estimated 45% too many goals on StatsBomb data.

    Args:
        atomic: Whether the actions are atomic (:func:`soccer_atomic_spadl`).

    Example:
        Fit on your own matches, then value one (names of matches are up to you)::

            from sportsdataverse.soccer import SoccerVAEP
            model = SoccerVAEP().fit(actions, validation=more_actions)
            valued = model.rate(new_actions)

        Keep it for later::

            model.save("my_vaep")
            model = SoccerVAEP.load("my_vaep")

    See Also:
        * `socceraction`_ -- the original (MIT), ported here

    .. _socceraction: https://github.com/ML-KULeuven/socceraction
    """

    TARGETS: tuple[str, str] = ("scores", "concedes")

    def __init__(self, *, atomic: bool = False) -> None:
        self.atomic = atomic
        self.models: dict[str, Any] = {}

    def _checked(self, actions: pl.DataFrame) -> pl.DataFrame:
        if ("start_x" in actions.columns) == self.atomic:
            raise ValueError(
                "an atomic model needs soccer_atomic_spadl() actions"
                if self.atomic
                else "a SPADL model needs SPADL actions"
            )
        if (actions["period_id"] > 4).any():
            raise ValueError("leave the penalty shoot-out out: filter period_id < 5")
        steps = actions.select(
            pl.col("action_id").diff().over("game_id") <= 0, pl.col("period_id").diff().over("game_id") < 0
        )
        if any(steps[c].any() for c in steps.columns):
            raise ValueError("the actions of a match are out of order: sort by period_id and action_id")
        return actions

    def features(self, actions: pl.DataFrame) -> pl.DataFrame:
        """The model's inputs, one row per action.

        Args:
            actions: Actions of any number of matches, each in order.

        Returns:
            A frame of numbers under socceraction's feature names.

        Raises:
            ValueError: The actions are of the other kind, are out of order, or hold a penalty shoot-out.

        Example:
            Look at the inputs::

                SoccerVAEP().features(actions).columns
        """
        return _features(self._checked(actions), self.atomic)

    def labels(self, actions: pl.DataFrame) -> pl.DataFrame:
        """Whether the team of each action scores (``scores``) and concedes (``concedes``) within ten actions.

        Args:
            actions: Actions of any number of matches, each in order.

        Returns:
            Two boolean columns, one row per action.

        Raises:
            ValueError: The actions are of the other kind, are out of order, or hold a penalty shoot-out.

        Example:
            How often a goal follows::

                SoccerVAEP().labels(actions).mean()
        """
        return _labels(self._checked(actions), self.atomic)

    def fit(
        self,
        actions: pl.DataFrame,
        *,
        validation: Optional[pl.DataFrame] = None,
        max_depth: int = 3,
        learning_rate: float = 0.1,
        rounds: Union[int, dict[str, int]] = 100,
        patience: int = 25,
    ) -> SoccerVAEP:
        """Fit both models.

        Args:
            actions: Actions to fit on; 1,000 matches fit in a few minutes.
            validation: Actions of other matches. With them, a model stops growing once ``patience`` rounds in a row
                bring no better log loss there, and keeps its best round.
            max_depth: Depth of a tree.
            learning_rate: Weight of a tree.
            rounds: Number of trees, or the most there can be with ``validation``; one number, or one for each of
                ``scores`` and ``concedes``.
            patience: Rounds without improvement before it stops.

        Returns:
            The model itself.

        Raises:
            ValueError: The actions are of the other kind, are out of order, or hold a penalty shoot-out.

        Example:
            Fit::

                model = SoccerVAEP(atomic=True).fit(atomic, validation=other_atomic, max_depth=5, rounds=500)
        """
        import xgboost as xgb

        params = {
            "objective": "binary:logistic", "eval_metric": "logloss", "tree_method": "hist", "max_depth": max_depth,
            "learning_rate": learning_rate, "seed": 0,
        }  # fmt: skip
        labels = self.labels(actions)
        train = xgb.QuantileDMatrix(self.features(actions))
        held = held_labels = None
        if validation is not None:
            held, held_labels = xgb.QuantileDMatrix(self.features(validation), ref=train), self.labels(validation)
        for target in self.TARGETS:
            train.set_info(label=labels[target].cast(pl.Float32).to_numpy())
            more: dict[str, Any] = {}
            if held is not None and held_labels is not None:
                held.set_info(label=held_labels[target].cast(pl.Float32).to_numpy())
                more = {"evals": [(held, "validation")], "early_stopping_rounds": patience, "verbose_eval": False}
            booster = xgb.train(params, train, rounds if isinstance(rounds, int) else rounds[target], **more)
            if held is not None:
                booster = booster[: booster.best_iteration + 1]
            self.models[target] = booster
        return self

    def probabilities(self, actions: pl.DataFrame) -> pl.DataFrame:
        """The chance that the team of each action scores (``p_scores``) and concedes (``p_concedes``) soon.

        Args:
            actions: Actions of any number of matches, each in order.

        Returns:
            Two columns, one row per action.

        Raises:
            NotFittedError: The model is not fitted.
            ValueError: The actions are of the other kind, are out of order, or hold a penalty shoot-out.

        Example:
            Chances after each action::

                actions.hstack(model.probabilities(actions))
        """
        import xgboost as xgb

        if not self.models:
            raise NotFittedError("fit() the model or load() one first")
        if actions.is_empty():
            return pl.DataFrame(schema={"p_scores": pl.Float64, "p_concedes": pl.Float64})
        data = xgb.DMatrix(self.features(actions))
        return pl.DataFrame({f"p_{t}": self.models[t].predict(data).astype(np.float64) for t in self.TARGETS})

    def rate(self, actions: pl.DataFrame) -> pl.DataFrame:
        """Value each action.

        Args:
            actions: Actions of any number of matches, each in order.

        Returns:
            ``actions`` with ``p_scores``, ``p_concedes``, ``offensive_value``, ``defensive_value`` and their sum
            ``vaep_value``, in goals.

        Raises:
            NotFittedError: The model is not fitted.
            ValueError: The actions are of the other kind, are out of order, or hold a penalty shoot-out.

        Example:
            The most valuable actions::

                model.rate(actions).sort("vaep_value", descending=True).head()
        """
        p = self.probabilities(actions)
        return _values(self._checked(actions), p["p_scores"], p["p_concedes"], self.atomic)

    def save(self, path: Union[str, Path]) -> None:
        """Write the fitted model to a directory.

        Args:
            path: The directory; made if it is not there.

        Raises:
            NotFittedError: The model is not fitted.

        Example:
            Save::

                model.save("my_vaep")
        """
        if not self.models:
            raise NotFittedError("fit() the model or load() one first")
        folder = Path(path)
        folder.mkdir(parents=True, exist_ok=True)
        for target, booster in self.models.items():
            booster.save_model(folder / f"{target}.ubj")
        (folder / "vaep.json").write_text(json.dumps({"atomic": self.atomic}), encoding="utf-8")

    @classmethod
    def load(cls, path: Union[str, Path]) -> SoccerVAEP:
        """Read a model that :meth:`save` wrote.

        Args:
            path: The directory.

        Returns:
            The fitted model.

        Example:
            Load::

                model = SoccerVAEP.load("my_vaep")
        """
        import xgboost as xgb

        folder = Path(path)
        model = cls(atomic=bool(json.loads((folder / "vaep.json").read_text(encoding="utf-8"))["atomic"]))
        for target in cls.TARGETS:
            model.models[target] = xgb.Booster(model_file=folder / f"{target}.ubj")
        return model


# --- players ----------------------------------------------------------------------------------------------------------
def soccer_player_rating(
    values: pl.DataFrame, minutes: pl.DataFrame, *, min_minutes: float = 0, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Add up what each player's actions were worth, per 90 minutes.

    Read it with care. On the 2017-18 season of five leagues this rating repeated less well than goals and assists, and
    said less about the second half of the season (``docs/docs/architecture/soccer-player-rating.md``).

    Args:
        values: Valued actions from :meth:`SoccerVAEP.rate`, of any number of matches.
        minutes: Minutes played: ``game_id``, ``player_id`` and ``minutes_played``, one row per player and match (for the
            open Wyscout data, :func:`soccer_wyscout_minutes`). Only matches that both frames hold are counted.
        min_minutes: Leave out players with fewer minutes. Ratings of a few hundred minutes are mostly chance.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        One row per player, best first: ``player_id``, ``matches``, ``minutes``, ``actions``, the sums
        ``offensive_value``, ``defensive_value`` and ``vaep_value``, and each of the three ``_per_90``. A player who
        played and has no action gets zeros.

    Example:
        Quick start::

            from sportsdataverse.soccer import soccer_player_rating
            ratings = soccer_player_rating(model.rate(actions), minutes, min_minutes=900)

        Pipeline next step (one line)::

            ratings.select("player_id", "vaep_value_per_90").head(10)

    See Also:
        * `socceraction`_ -- the original (MIT), ported here

    .. _socceraction: https://github.com/ML-KULeuven/socceraction
    """
    parts = ["offensive_value", "defensive_value", "vaep_value"]
    if (
        minutes.schema["player_id"] != values.schema["player_id"]
        or minutes.schema["game_id"] != values.schema["game_id"]
    ):
        raise ValueError("game_id and player_id must have the same type in values and minutes")
    if minutes.select("game_id", "player_id").is_duplicated().any():
        raise ValueError("minutes has more than one row for a player and match")
    on = minutes.filter(pl.col("minutes_played") > 0).join(values.select("game_id").unique(), on="game_id", how="semi")
    played = on.group_by("player_id").agg(
        matches=pl.len().cast(pl.Int64), minutes=pl.col("minutes_played").sum().cast(pl.Float64)
    )
    done = (
        values.join(on, on=["game_id", "player_id"], how="semi")
        .group_by("player_id")
        .agg(actions=pl.len().cast(pl.Int64), *[pl.col(c).sum() for c in parts])
    )
    out = (
        played.filter(pl.col("minutes") >= min_minutes)
        .join(done, on="player_id", how="left")
        .with_columns(pl.col("actions", *parts).fill_null(0))
        .with_columns((pl.col(c) * 90 / pl.col("minutes")).alias(f"{c}_per_90") for c in parts)
        .sort("vaep_value_per_90", "player_id", descending=[True, False])
    )
    return out.to_pandas() if return_as_pandas else out
