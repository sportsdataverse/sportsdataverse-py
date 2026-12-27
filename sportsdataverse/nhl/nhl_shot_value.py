"""Shot-level value columns built on expected goals: flurries, score and venue, danger, outcomes, talent.

One row per shot attempt, from any play-by-play on the NHL contract (``load_nhl_pbp_full``, or
HockeyTech plays through ``pwhl.adapt_pwhl_pbp``), plus three things computed from those rows:

* :func:`nhl_shot_value_summary` -- the same columns summed per shooter, team, goalie or game.
* :func:`nhl_shooting_talent` -- how much better a shooter finishes than the average shooter, shrunk.
* :func:`nhl_deserve_to_win` -- each team's chance of winning a game from the shots it took.

The ideas are public hockey analysis (flurry and score adjustment, danger bands, "deserve to win");
MoneyPuck.com publishes columns of the same kind, and the definitions here were checked against its
free season files. Every formula and every fitted number is ours, from our own play-by-play
(``tools/fit_nhl_shot_value.py``); no MoneyPuck data is used or shipped.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from collections.abc import Sequence

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.nhl._impact_xg import score_shots
from sportsdataverse.nhl.nhl_shot_quality import SHOT_OUTCOMES, _penalty_shot
from sportsdataverse.nhl.nhl_xg import _named_goalies

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["nhl_deserve_to_win", "nhl_shooting_talent", "nhl_shot_value", "nhl_shot_value_summary"]

_UNBLOCKED = ["SHOT", "MISSED_SHOT", "GOAL"]
_ATTEMPTS = [*_UNBLOCKED, "BLOCKED_SHOT"]
#: Plays that end a flurry: the puck is dead, or the period is.
_DEAD = ["STOP", "FACEOFF", "PENALTY", "PERIOD_START", "PERIOD_END", "GAME_END"]
#: Rows that are not plays: the puck stays where it was, so "the next play" looks past them.
_NOT_PLAYS = ["CHANGE", "GOALIE_CHANGE", "DELAYED_PENALTY"]
_BLUE_LINE_X = 25.0
#: Seconds after a shot in which the next play still belongs to it (rebound, freeze, whistle).
_AFTERMATH_SECONDS = 3
#: Danger bands on the chance of scoring: low below the first number, high from the second.
DANGER_CUTS = (0.08, 0.20)

#: 5v5 score and venue weights: (both teams' rate) / (this side's rate) at a home lead of -3 or worse,
#: -2, -1, 0, 1, 2, 3 or better, so a team that trails (and shoots more) counts for less per shot.
#: Fitted by ``tools/fit_nhl_shot_value.py weights`` on 2021-22 to 2025-26.
SCORE_VENUE_WEIGHTS: dict[str, dict[str, tuple[float, ...]]] = {
    "attempts": {
        "home": (0.880, 0.895, 0.923, 0.975, 1.044, 1.081, 1.105),
        "away": (1.158, 1.133, 1.091, 1.026, 0.960, 0.931, 0.913),
    },
    "unblocked": {
        "home": (0.898, 0.914, 0.935, 0.974, 1.027, 1.062, 1.073),
        "away": (1.128, 1.103, 1.075, 1.028, 0.975, 0.945, 0.936),
    },
    "xg": {
        "home": (0.933, 0.934, 0.943, 0.967, 0.993, 1.011, 1.010),
        "away": (1.077, 1.076, 1.064, 1.036, 1.007, 0.990, 0.990),
    },
}

#: Shooting-talent prior per position group: (expected goals of evidence it is worth, its mean).
#: Fitted by ``tools/fit_nhl_shot_value.py talent`` on 2010-11 to 2024-25. On the three seasons held out in turn
#: (each fit on the ones before it) forwards' own talent beat the average forward's clearly in 2023-24 and 2024-25 and
#: not quite in 2025-26; defencemen's never did.
TALENT_PRIORS: dict[str, tuple[float, float]] = {"F": (62.0, 0.965), "D": (109.0, 1.010)}

#: Expected goals of the average rebound shot, what a chance of a rebound is worth to the player who made it.
#: Fitted by ``tools/fit_nhl_shot_value.py rebounds`` on 2023-24 to 2025-26.
REBOUND_XG = 0.116

#: Chances :func:`sportsdataverse.nhl.nhl_shot_quality` adds; null when the plays were scored by :func:`nhl_xg`.
_CHANCES = (*(f"x_{o}" for o in SHOT_OUTCOMES), "x_on_goal")

_SHOT_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "event_id": pl.Int64(),
    "season": pl.Int64(),
    "period": pl.Int64(),
    "period_type": pl.Utf8(),
    "game_seconds": pl.Int64(),
    "event_type": pl.Utf8(),
    "team_abbr": pl.Utf8(),
    "opponent_abbr": pl.Utf8(),
    "is_home": pl.Boolean(),
    "shooter_id": pl.Int64(),
    "goalie_id": pl.Int64(),
    "strength_state": pl.Utf8(),
    "empty_net": pl.Boolean(),
    "score_diff": pl.Int64(),
    "is_unblocked": pl.Boolean(),
    "is_on_goal": pl.Boolean(),
    "is_goal": pl.Boolean(),
    "xg": pl.Float64(),
    "danger": pl.Utf8(),
    "is_rebound": pl.Boolean(),
    "outcome": pl.Utf8(),
    "seconds_until_next_event": pl.Int64(),
    "flurry_id": pl.Int64(),
    "flurry_adjusted_xg": pl.Float64(),
    "attempt_weight": pl.Float64(),
    "unblocked_weight": pl.Float64(),
    "score_venue_adjusted_xg": pl.Float64(),
    "flurry_score_venue_adjusted_xg": pl.Float64(),
    **{c: pl.Float64() for c in _CHANCES},
    "created_xg": pl.Float64(),
    "score_venue_adjusted_created_xg": pl.Float64(),
    "flurry_score_venue_adjusted_created_xg": pl.Float64(),
    "rebound_xg_generated": pl.Float64(),
}
#: Credit for making rebounds instead of finishing them. Null when the plays carry no rebound chances.
_CREATED = ("created_xg", "score_venue_adjusted_created_xg", "flurry_score_venue_adjusted_created_xg")
_REQUIRED = (
    "game_id", "event_id", "season", "period", "period_type", "game_seconds", "event_type", "event_team_abbr",
    "home_abbr", "away_abbr", "x_fixed", "home_skaters", "away_skaters", "strength_state", "empty_net",
    "event_player_1_id", "home_goalie_id", "away_goalie_id",
)  # fmt: skip


def _as_play() -> pl.Expr:
    """``event_type`` as the rows around it see it: a penalty shot is a whistle, though the feed lists it first."""
    return pl.when("_ps").then(pl.lit("PENALTY")).otherwise(pl.col("event_type"))


def _outcomes(p: pl.DataFrame) -> pl.DataFrame:
    """What the next play says happened to the puck, per unblocked shot.

    ``rid``, ``outcome``, ``seconds_until_next_event`` and ``rebound_xg_generated`` (the xG of the rebound it left).
    """
    g = ["game_id", "period"]
    own = pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1.0).otherwise(-1.0)
    plays = p.with_columns(_chg=(pl.col("event_type") == "CHANGE").cum_sum().over("game_id")).filter(
        pl.col("event_type").is_in(_NOT_PLAYS).not_()
    )
    plays = plays.with_columns(
        _nt=_as_play().shift(-1).over(g),
        _nteam=pl.col("event_team_abbr").shift(-1).over(g),
        _nxg=pl.col("xg").shift(-1).over(g),
        _ndt=(pl.col("game_seconds").shift(-1).over(g) - pl.col("game_seconds")),
        _nr=pl.col("reason").shift(-1).over(g).fill_null(""),
        _nchg=pl.col("_chg").shift(-1).over(g) - pl.col("_chg"),
        # the next play with a location; a whistle has none
        _nx=pl.col("x_fixed").shift(-1).fill_null(strategy="backward").over(g) * own,
    )
    near = pl.col("_ndt") <= _AFTERMATH_SECONDS
    dead = pl.col("_nt").is_in(["STOP", "PENALTY", "FACEOFF"])
    over = pl.col("_nt").is_null() | pl.col("_nt").is_in(["PERIOD_END", "GAME_END"])
    outcome = (
        pl.when(pl.col("event_type") == "GOAL")
        .then(pl.lit("goal"))
        .when("_ps")
        .then(pl.lit("stopped"))
        .when(pl.col("_nt").is_in(_UNBLOCKED) & (pl.col("_nteam") == pl.col("event_team_abbr")) & near)
        .then(pl.lit("rebound"))
        .when((pl.col("_nt") == "STOP") & pl.col("_nr").str.contains("goalie-stopped|puck-frozen") & near)
        .then(pl.lit("frozen"))
        .when(over | (dead & near))
        .then(pl.lit("stopped"))
        .when((pl.col("_nx") > _BLUE_LINE_X) & (pl.col("_nchg") == 0))
        .then(pl.lit("in_zone"))
        .otherwise(pl.lit("out_of_zone"))
    )
    shots = plays.filter(pl.col("event_type").is_in(_UNBLOCKED))
    return shots.select(
        "rid", "_nxg", outcome=outcome, seconds_until_next_event=pl.when(pl.col("_ndt") >= 0).then("_ndt")
    ).select(
        pl.all().exclude("_nxg"),
        rebound_xg_generated=pl.when(pl.col("outcome") == "rebound").then("_nxg").otherwise(0.0),
    )


def _flurries(p: pl.DataFrame) -> pl.DataFrame:
    """``rid``, ``flurry_id`` and ``unscored`` (chance the flurry had not scored yet) per scored shot.

    A flurry is one team's run of unblocked shots with the puck alive and in the zone: it ends at a whistle, a goal, a
    penalty shot, a shot by the other team, or any other play located outside the attacking zone. The team's own shot
    from outside it carries on, since what follows is still one chance to score. It has no time limit, because a team
    can hold the zone for a minute and still score only once.
    """
    g = ["game_id", "period"]
    is_shot = pl.col("event_type").is_in(_UNBLOCKED) & pl.col("xg").is_not_null()
    # a shot without an xG gets no flurry of its own, but is still a play that can end one
    q = p.filter(pl.col("event_type").is_in(_NOT_PLAYS).not_())
    q = q.with_columns(
        _shot=is_shot,
        _dead=_as_play().is_in(_DEAD),
        _own=pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1.0).otherwise(-1.0),
    ).with_columns(
        _side=pl.when("_shot").then("_own").forward_fill().over(g),
        _goal=pl.when("_shot").then(pl.col("event_type") == "GOAL").forward_fill().over(g),
    )
    # against the team that took the last shot, before this row
    q = q.with_columns(_last=pl.col("_side").shift(1).over(g), _scored=pl.col("_goal").shift(1).over(g))
    left = pl.col("_shot").not_() & (pl.col("x_fixed") * pl.col("_last") < _BLUE_LINE_X).fill_null(False)
    # the other team's shot ends it also without an xG, which it lacks when the feed gives no location
    theirs = pl.col("_shot").not_() & pl.col("event_type").is_in(_UNBLOCKED) & (pl.col("_own") != pl.col("_last"))
    left = left | theirs.fill_null(False)
    q = q.with_columns(_brk=(pl.col("_dead") | left).cast(pl.Int64).cum_sum().over(g))
    s = q.filter("_shot").with_columns(_pbrk=pl.col("_brk").shift(1).over(g))
    new = (
        pl.col("_last").is_null() | pl.col("_scored") | (pl.col("_last") != pl.col("_own")) | (pl.col("_brk") != pl.col("_pbrk"))
    ).fill_null(True)  # fmt: skip
    s = s.with_columns(flurry_id=new.cast(pl.Int64).cum_sum())
    miss = (-pl.col("xg").clip(0.0, 1.0 - 1e-9)).log1p()
    return s.select("rid", "flurry_id", unscored=(miss.cum_sum() - miss).over("flurry_id").exp())


def _weight(kind: str) -> pl.Expr:
    """Score and venue weight of one shot at 5v5 with both goalies in; 1.0 everywhere else."""
    w = SCORE_VENUE_WEIGHTS[kind]
    lead = pl.col("_home_lead").clip(-3, 3)
    home = lead.replace_strict(dict(zip(range(-3, 4), w["home"], strict=True)), return_dtype=pl.Float64)
    away = lead.replace_strict(dict(zip(range(-3, 4), w["away"], strict=True)), return_dtype=pl.Float64)
    return pl.when("_five").then(pl.when("is_home").then(home).otherwise(away)).otherwise(1.0)


def nhl_shot_value(
    pbp: pl.DataFrame,
    *,
    xg_scored: bool = False,
    model_dir: str | None = None,
    league: str = "nhl",
    xg_model: str | None = None,
    players: pl.DataFrame | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per shot attempt with danger, rebound, outcome, flurry-adjusted and score-adjusted xG.

    * ``flurry_adjusted_xg`` is the chance that this shot scores *and* nothing earlier in the same
      flurry did. Three rebounds in a row can score once, so their plain xG overstates the sequence.
    * ``attempt_weight`` / ``unblocked_weight`` / ``score_venue_adjusted_xg`` correct 5v5 shots for
      score and venue: trailing teams and home teams shoot more whoever they are. Other strengths and
      empty nets keep a weight of 1.
    * ``danger`` is ``low`` below 8% xG, ``high`` from 20%, ``medium`` between.
    * ``outcome`` is what happened to the puck: ``goal``, ``rebound`` (same team shoots within 3
      seconds), ``frozen`` (the goalie holds it), ``stopped`` (any other whistle within 3 seconds, or
      the period ends), ``in_zone`` (next play in the same end with no line change) or ``out_of_zone``.
    * ``x_rebound`` to ``x_on_goal`` are the chances of those outcomes before the shot, carried over from
      ``nhl_shot_quality``. ``created_xg`` uses them to credit the player who earns a rebound instead of the
      one who taps it in: a rebound shot counts 0, and every shot adds its chance of a rebound times what the
      average rebound is worth. All of them, and the two adjusted versions of ``created_xg``, are null when
      ``pbp`` was scored any other way.
    * ``rebound_xg_generated`` is the xG of the rebound the shot really left, 0 when it left none and null when the
      rebound has no xG.
    * ``seconds_until_next_event`` runs to the next play or the end of the period; line changes and
      delayed-penalty signals don't count.

    Shootouts are left out. A penalty shot is its own flurry and never a rebound. A blocked shot has no xG and only the
    attempt columns.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame in file order, whole games. Pass every row, line
            changes included: ``outcome`` reads them.
        xg_scored: ``pbp`` already carries the ``xg`` to use, so don't score it again.
        model_dir: local models for the scorer ``xg_model`` names.
        league: ``"nhl"`` or ``"pwhl"``.
        xg_model: ``"v2"`` scores with :func:`nhl_shot_quality` (NHL only), ``"v1"`` with :func:`nhl_xg`.
            ``None`` is ``"v2"`` for the NHL and ``"v1"`` for the PWHL.
        players: ``load_nhl_rosters``-shaped, for the ``"v2"`` model: shooters' positions and shooting sides.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per attempt, in file order. Empty input gives a zero-row frame.

    Raises:
        ValueError: ``pbp`` lacks a column the calculation needs.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value
            shots = nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True)
            print(shots.shape)

        The highest flurry-adjusted totals::

            shots.group_by("team_abbr").agg(pl.col("flurry_adjusted_xg").sum()).sort("flurry_adjusted_xg")

        See Also:
            * `fastRhockey`_ -- hockey in R
            * `MoneyPuck`_ -- the same kind of columns from its own model

        .. _fastRhockey: https://fastRhockey.sportsdataverse.org
        .. _MoneyPuck: https://moneypuck.com/data.htm
    """
    empty = pl.DataFrame(schema=_SHOT_SCHEMA)
    if pbp.height == 0:
        return _as_pandas(empty) if return_as_pandas else empty
    p = score_shots(pbp, xg_scored=xg_scored, xg_model=xg_model, players=players, model_dir=model_dir, league=league)
    missing = [c for c in (*_REQUIRED, "xg") if c not in p.columns]
    if missing:
        raise ValueError(f"pbp lacks {missing}, which nhl_shot_value needs")
    p = p.with_columns(
        [pl.lit(None, dtype=pl.Utf8).alias(c) for c in ("reason", "secondary_type") if c not in p.columns]
    )
    out = _values(*_attempt_rows(_named_goalies(p)))
    return _as_pandas(out) if return_as_pandas else out


def _shooting_first() -> pl.Expr:
    """``strength_state`` with the shooting team's skaters first.

    The NHL files put the team the event is logged to first, the blocker's on a blocked shot; the PWHL's put the home
    team first.
    """
    ours = pl.when("is_home").then("home_skaters").otherwise("away_skaters")
    theirs = pl.when("is_home").then("away_skaters").otherwise("home_skaters")
    backwards = pl.col("strength_state") == pl.format("{}v{}", theirs, ours)
    return pl.when(backwards).then(pl.format("{}v{}", ours, theirs)).otherwise("strength_state")


def _attempt_rows(p: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The plays outside shootouts, numbered, and their shot attempts seen from the shooting side."""
    p = p.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in _CHANCES if c not in p.columns])
    ids = ["game_id", "event_id", "season", "period", "game_seconds", "home_skaters", "away_skaters"]
    ids += ["event_player_1_id", "home_goalie_id", "away_goalie_id"]
    p = (
        p.select(*_REQUIRED, "xg", "reason", *_CHANCES, _ps=_penalty_shot())
        .filter(pl.col("game_id").is_not_null() & (pl.col("period_type") != "SHOOTOUT").fill_null(True))
        .with_columns(
            pl.col(ids).cast(pl.Int64, strict=False), pl.col("xg").cast(pl.Float64), pl.col("x_fixed").cast(pl.Float64)
        )
        .with_row_index("rid")
    )
    by_home = pl.col("event_team_abbr") == pl.col("home_abbr")
    goal = (pl.col("event_type") == "GOAL").cast(pl.Int64) * pl.when(by_home).then(1).otherwise(-1)
    # a block is logged to the blocker's team, so the other team shot; a teammate block is the shooter's own
    flip = (pl.col("event_type") == "BLOCKED_SHOT") & (pl.col("reason") != "teammate-blocked").fill_null(True)
    scored = p.with_columns(_home_lead=(goal.cum_sum() - goal).over("game_id"))
    s = (
        scored.filter(pl.col("event_type").is_in(_ATTEMPTS) & pl.col("event_team_abbr").is_not_null())
        .with_columns(is_home=by_home != flip)
        .with_columns(
            team_abbr=pl.when("is_home").then("home_abbr").otherwise("away_abbr"),
            opponent_abbr=pl.when("is_home").then("away_abbr").otherwise("home_abbr"),
            shooter_id=pl.col("event_player_1_id"),
            goalie_id=pl.when("is_home").then("away_goalie_id").otherwise("home_goalie_id"),
            empty_net=pl.col("empty_net").cast(pl.Boolean).fill_null(False),
            score_diff=pl.when("is_home").then("_home_lead").otherwise(-pl.col("_home_lead")),
            is_unblocked=pl.col("event_type") != "BLOCKED_SHOT",
            is_on_goal=pl.col("event_type").is_in(["SHOT", "GOAL"]),
            is_goal=pl.col("event_type") == "GOAL",
            strength_state=_shooting_first(),
            _five=((pl.col("strength_state") == "5v5") & (pl.col("empty_net").cast(pl.Boolean).fill_null(False).not_()) & pl.col("_ps").not_()).fill_null(False),
        )
        .join(_flurries(p), on="rid", how="left")
        .join(_outcomes(p), on="rid", how="left")
        .sort("rid")
    )  # fmt: skip
    return p, s


def _values(p: pl.DataFrame, s: pl.DataFrame) -> pl.DataFrame:
    """Danger, rebounds, weights and the adjusted expected goals of the attempts ``s`` in the plays ``p``."""
    prev = _previous_shot_seconds(p)
    s = s.join(prev, on="rid", how="left").with_columns(
        xg=pl.when("is_unblocked").then("xg"),
        danger=pl.when(pl.col("is_unblocked") & pl.col("xg").is_not_null()).then(
            pl.when(pl.col("xg") < DANGER_CUTS[0])
            .then(pl.lit("low"))
            .when(pl.col("xg") < DANGER_CUTS[1])
            .then(pl.lit("medium"))
            .otherwise(pl.lit("high"))
        ),
        is_rebound=pl.when("is_unblocked").then((pl.col("_since") <= _AFTERMATH_SECONDS).fill_null(False)),
        attempt_weight=_weight("attempts"),
        unblocked_weight=pl.when("is_unblocked").then(_weight("unblocked")),
        _xw=_weight("xg"),
    )
    return (
        s.with_columns(flurry_adjusted_xg=pl.col("xg") * pl.col("unscored"))
        .with_columns(
            score_venue_adjusted_xg=pl.col("xg") * pl.col("_xw"),
            flurry_score_venue_adjusted_xg=pl.col("flurry_adjusted_xg") * pl.col("_xw"),
            created_xg=pl.when("is_rebound").then(0.0).otherwise(pl.col("xg")) + pl.col("x_rebound") * REBOUND_XG,
        )
        .with_columns(score_venue_adjusted_created_xg=pl.col("created_xg") * pl.col("_xw"))
        .with_columns(
            flurry_score_venue_adjusted_created_xg=pl.col("score_venue_adjusted_created_xg") * pl.col("unscored")
        )
        .sort("rid")
        .select([pl.col(c).cast(t) for c, t in _SHOT_SCHEMA.items()])
    )


def _previous_shot_seconds(p: pl.DataFrame) -> pl.DataFrame:
    """``rid`` and ``_since``: seconds since the same team's unblocked shot, when that was the last play."""
    g = ["game_id", "period"]
    plays = p.filter(pl.col("event_type").is_in(_NOT_PLAYS).not_()).with_columns(
        _pt=_as_play().shift(1).over(g),
        _pteam=pl.col("event_team_abbr").shift(1).over(g),
        _dt=pl.col("game_seconds") - pl.col("game_seconds").shift(1).over(g),
    )
    own = (
        ~pl.col("_ps") & pl.col("_pt").is_in(["SHOT", "MISSED_SHOT"]) & (pl.col("_pteam") == pl.col("event_team_abbr"))
    )
    return plays.filter(pl.col("event_type").is_in(_UNBLOCKED)).select("rid", _since=pl.when(own).then("_dt"))


def nhl_shot_value_summary(
    shots: pl.DataFrame,
    by: str | Sequence[str] = "shooter_id",
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Sum :func:`nhl_shot_value` rows per shooter, team, goalie, game or any other of its columns.

    Args:
        shots: :func:`nhl_shot_value` output. Filter it first for one strength state or season type.
        by: grouping column or columns, for example ``"shooter_id"``, ``["season", "team_abbr"]`` or
            ``"goalie_id"`` (the totals are then what the goalie faced). Rows with a null in the first
            column are dropped, so ``"goalie_id"`` leaves out empty nets.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per group, most xG first.

    Raises:
        ValueError: a ``by`` column is not in ``shots``, or is one of the values summed.

    Example:
        Quick start::

            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_shot_value_summary
            shots = nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True)
            nhl_shot_value_summary(shots, ["season", "shooter_id"]).head()
    """
    keys = [by] if isinstance(by, str) else list(by)
    missing = [k for k in keys if k not in shots.columns]
    if not keys or missing:
        raise ValueError(f"by must name one or more columns of the shots frame, not {missing}")
    summed = [k for k in keys if k in ("xg", "flurry_adjusted_xg", "score_venue_adjusted_xg", "flurry_score_venue_adjusted_xg", "rebound_xg_generated", *_CREATED, *_CHANCES)]  # fmt: skip
    if summed:
        raise ValueError(f"{summed} is what gets summed: group by who, where or when instead")
    xg, un = pl.col("xg"), pl.col("is_unblocked")
    bands = [e for d in ("low", "medium", "high") for e in _band(d)]
    outcomes = [
        _count(pl.col("outcome") == o).alias(n)
        for o, n in (
            ("rebound", "rebounds_generated"),
            ("frozen", "shots_frozen"),
            ("stopped", "shots_play_stopped"),
            ("in_zone", "shots_continued_in_zone"),
            ("out_of_zone", "shots_continued_out_of_zone"),
        )
    ]
    out = (
        shots.filter(pl.col(keys[0]).is_not_null())
        .group_by(keys)
        .agg(
            pl.len().cast(pl.Int64).alias("shot_attempts"),
            _count(un).alias("unblocked_attempts"),
            _count(pl.col("is_on_goal")).alias("shots_on_goal"),
            _count(pl.col("is_goal")).alias("goals"),
            xg.sum(),
            pl.col("flurry_adjusted_xg").sum(),
            pl.col("score_venue_adjusted_xg").sum(),
            pl.col("flurry_score_venue_adjusted_xg").sum(),
            pl.col("attempt_weight").sum().alias("score_venue_adjusted_attempts"),
            pl.col("unblocked_weight").sum().alias("score_venue_adjusted_unblocked"),
            _count(pl.col("is_rebound")).alias("rebound_shots"),
            _count(pl.col("is_rebound") & pl.col("is_goal")).alias("rebound_goals"),
            xg.filter(pl.col("is_rebound")).sum().alias("rebound_xg"),
            pl.col("rebound_xg_generated").sum(),
            *bands,
            *outcomes,
            # all null means the plays carry no chances; a sum of nulls would read as 0
            *[pl.when(pl.col(c).count() > 0).then(pl.col(c).sum()).alias(c) for c in (*_CHANCES, *_CREATED)],
        )
        .sort("xg", *keys, descending=[True, *[False] * len(keys)])
    )
    return _as_pandas(out) if return_as_pandas else out


def _count(e: pl.Expr) -> pl.Expr:
    return e.fill_null(False).sum().cast(pl.Int64)


def _band(d: str) -> list[pl.Expr]:
    here = pl.col("danger") == d
    return [
        _count(here).alias(f"{d}_danger_shots"),
        pl.col("xg").filter(here).sum().alias(f"{d}_danger_xg"),
        _count(here & pl.col("is_goal")).alias(f"{d}_danger_goals"),
    ]


def _positions(positions: pl.DataFrame) -> pl.DataFrame:
    """``player_id`` / ``pos`` (F, D or G), one row per player whose position is known."""
    column = next((c for c in ("position", "position_code") if c in positions.columns), None)
    if column is None or "player_id" not in positions.columns:
        raise ValueError("positions needs player_id and position (or the roster loader's position_code)")
    known = positions.select(pl.col("player_id").cast(pl.Int64), last=pl.col(column).cast(pl.Utf8).str.to_uppercase())
    last = pl.col("last")
    pos = pl.when(last == "G").then(pl.lit("G")).when(last.str.ends_with("D")).then(pl.lit("D")).otherwise(pl.lit("F"))
    return known.drop_nulls().select("player_id", pos=pos).unique("player_id", keep="last", maintain_order=True)


def nhl_shooting_talent(
    shots: pl.DataFrame,
    positions: pl.DataFrame | None = None,
    *,
    priors: dict[str, tuple[float, float]] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Each shooter's finishing talent: goals per expected goal, shrunk to their position's average.

    Goals are treated as Poisson with mean ``talent * xg`` and talent as Gamma around the position
    average, so ``talent = (goals + k) / (xg + k / mean)``. ``k`` is how many expected goals of evidence
    the average is worth (62 for forwards, 109 for defencemen): a season is a fraction of that, so
    one hot year moves the number little. Checked on seasons it had not seen, a forward's own talent predicted their
    goals better than the average forward's did in 2023-24 and 2024-25 and about as well in 2025-26. A defenceman's
    never did, so read theirs as the average.

    Args:
        shots: :func:`nhl_shot_value` output, ideally several seasons. Empty-net shots are left out.
        positions: a frame with ``player_id`` and ``position``, or ``position_code`` as ``load_nhl_rosters`` names it
            (``"D"``, ``"LD"`` or ``"RD"`` for defencemen; goalies are dropped; anyone else, or everyone when
            ``None``, uses the forward average).
        priors: ``{"F": (k, mean), "D": (k, mean)}`` to use instead of the fitted NHL ones.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per shooter, best talent first. ``talent_adjusted_xg`` is ``xg * talent``.

    Raises:
        ValueError: ``positions`` lacks a column the calculation needs.

    Example:
        Quick start::

            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shooting_talent, nhl_shot_value
            shots = nhl_shot_value(load_nhl_pbp_full([2024, 2025, 2026]), xg_scored=True)
            nhl_shooting_talent(shots).head(10)
    """
    use = {**TALENT_PRIORS, **(priors or {})}
    t = (
        shots.filter(
            pl.col("shooter_id").is_not_null() & pl.col("xg").is_not_null() & (pl.col("empty_net") == False)  # noqa: E712
        )
        .group_by("shooter_id")
        .agg(
            pl.len().cast(pl.Int64).alias("unblocked_attempts"),
            pl.col("is_goal").sum().cast(pl.Int64).alias("goals"),
            pl.col("xg").sum(),
        )
    )
    if positions is None:
        t = t.with_columns(position_group=pl.lit("F"))
    else:
        who = _positions(positions).rename({"player_id": "shooter_id", "pos": "position_group"})
        t = t.join(who, on="shooter_id", how="left").with_columns(pl.col("position_group").fill_null("F"))
        t = t.filter(pl.col("position_group") != "G")
    k = pl.col("position_group").replace_strict({p: v[0] for p, v in use.items()}, return_dtype=pl.Float64)
    mean = pl.col("position_group").replace_strict({p: v[1] for p, v in use.items()}, return_dtype=pl.Float64)
    evidence = pl.col("xg") + k / mean
    out = (
        t.with_columns(
            goals_above_expected=pl.col("goals") - pl.col("xg"),
            talent=(pl.col("goals") + k) / evidence,
            talent_se=(pl.col("goals") + k).sqrt() / evidence,
        )
        .with_columns(talent_adjusted_xg=pl.col("xg") * pl.col("talent"))
        .select(
            "shooter_id", "position_group", "unblocked_attempts", "goals", "xg", "goals_above_expected", "talent",
            "talent_se", "talent_adjusted_xg",
        )
        .sort("talent", "shooter_id", descending=[True, False])
    )  # fmt: skip
    return _as_pandas(out) if return_as_pandas else out


_DTW_SCHEMA: dict[str, pl.DataType] = {
    "game_id": pl.Int64(),
    "home_abbr": pl.Utf8(),
    "away_abbr": pl.Utf8(),
    "home_xg": pl.Float64(),
    "away_xg": pl.Float64(),
    "home_flurry_adjusted_xg": pl.Float64(),
    "away_flurry_adjusted_xg": pl.Float64(),
    "home_goals": pl.Int64(),
    "away_goals": pl.Int64(),
    "home_win_prob": pl.Float64(),
    "tie_prob": pl.Float64(),
    "away_win_prob": pl.Float64(),
    "home_deserve_to_win": pl.Float64(),
}


def _goal_distribution(chances: list[float]) -> np.ndarray:
    """P(0, 1, 2, ... goals) from independent chances, one per flurry."""
    dist = np.ones(1)
    for c in chances:
        dist = np.convolve(dist, [1.0 - c, c])
    return dist


def nhl_deserve_to_win(shots: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """How often each team would win a game if its shots were taken again, by exact calculation.

    Each flurry scores at most once, with the chance that any of its shots goes in. A team's goals are
    the sum of those independent yes/no draws, so the score distribution is computed exactly instead
    of simulated. ``home_deserve_to_win`` is the chance of leading after regulation plus half the
    chance of a tie. Only regulation shots at a goalie count: empty-net and overtime shots
    depend on the score, not the other way round.

    It describes the shots, not the future: over 2025-26 and 2026-27 to date, the team above 50% won
    about 57% of games, and a side at 84% won about 68%, because goaltending and trailing teams'
    extra shots are not in it.

    Args:
        shots: :func:`nhl_shot_value` output, whole games.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: one row per game with a shot, in the order the games appear.

    Example:
        Quick start::

            from sportsdataverse.nhl import load_nhl_pbp_full, nhl_deserve_to_win, nhl_shot_value
            games = nhl_deserve_to_win(nhl_shot_value(load_nhl_pbp_full([2026]), xg_scored=True))
            games.sort("home_deserve_to_win").head()
    """
    rows = []
    use = pl.col("xg").is_not_null() & (pl.col("empty_net") == False) & (pl.col("period") <= 3)  # noqa: E712
    for (game_id,), g in shots.group_by("game_id", maintain_order=True):
        side: dict[bool, dict[str, float]] = {}
        dist = {}
        for home in (True, False):
            mine = g.filter(pl.col("is_home") == home)
            q = mine.filter(use)
            chances = q.group_by("flurry_id", maintain_order=True).agg(c=1.0 - (1.0 - pl.col("xg")).product())["c"]
            dist[home] = _goal_distribution(chances.to_list())
            side[home] = {
                "xg": q["xg"].sum(),
                "flurry": q["flurry_adjusted_xg"].sum(),
                "goals": int(mine["is_goal"].sum()),
            }
        joint = np.outer(dist[True], dist[False])
        win, tie, loss = np.tril(joint, -1).sum(), np.trace(joint), np.triu(joint, 1).sum()
        first = g.row(0, named=True)
        teams = (first["team_abbr"], first["opponent_abbr"])
        home_abbr, away_abbr = teams if first["is_home"] else teams[::-1]
        rows.append(
            (
                game_id, home_abbr, away_abbr, side[True]["xg"], side[False]["xg"], side[True]["flurry"],
                side[False]["flurry"], side[True]["goals"], side[False]["goals"], win, tie, loss, win + tie / 2,
            )
        )  # fmt: skip
    out = pl.DataFrame(rows, schema=_DTW_SCHEMA, orient="row")
    return _as_pandas(out) if return_as_pandas else out
