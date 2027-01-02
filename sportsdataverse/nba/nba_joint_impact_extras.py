"""More steps for the joint impact rating, NBA only and off by default.

They follow :mod:`~sportsdataverse.nba.nba_joint_impact_steps`, and each can be used or skipped by itself:

* :func:`game_decided` says how nearly over a game is before each possession, so that a blowout can count less.
* :func:`free_throw_trip_points` is what the second and third shot of a trip to the line add to a shooter's usual rate.
* :func:`coached_seasons` says who starts a season under another coach of the same team.
* :func:`goaltending_rates` counts goaltending calls, which the block total hides.
* :func:`preseason_forecast` reads the preseason's lineups before opening night.

No published file reads any of this. How much each step did for next season's games is in
``tools/models/joint_impact/every_step.py``.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_joint_impact import (
    _RESPONSES,
    _WEIGHTS,
    JOINT_IMPACT_PARAMS,
    JointImpactParams,
    _enter,
    _Equations,
    _equations,
    _moved,
    _roll,
)
from sportsdataverse.nba.nba_joint_impact_inputs import FREE_THROW_PAD, LUCK_DECAY, LUCK_SEASONS

#: Standard deviation of a 48-minute game's final margin, in points. A priori.
MARGIN_SD: float = 13.0

#: Defensive possessions of the league's rate added to each player's own goaltending rate. A priori.
GOALTENDING_PAD: float = 1500.0

_KEYS = ["game_id", "period", "possession_number"]


def _game_id(column: str = "game_id") -> pl.Expr:
    return pl.col(column).cast(pl.Utf8).str.zfill(10)


def game_decided(possessions: pl.DataFrame, *, periods: int = 4, period_seconds: int = 720) -> pl.DataFrame:
    """How nearly over the game is before each possession: 0 when tied, near 1 for a big lead late.

    With ``z`` the lead over the standard deviation of what the rest of the game can still add, it is
    ``1 - exp(-z**2 / 2)``. Ten points with a quarter to go is 0.69, the same ten after one quarter 0.33.

    Args:
        possessions: Rows with ``game_id``, ``period``, ``possession_number``, ``start_seconds_remaining`` (in the
            period), ``points`` and ``offense_team_id``. Give whole games, or the lead is wrong.
        periods: Periods in a game without overtime. The WNBA played two halves through 2005.
        period_seconds: Seconds in one of them: 720 in the NBA, 600 in the WNBA, 1200 in its halves.

    Returns:
        ``possessions`` in its own order with ``decided``. ``blowout_share`` reads it.

    Example:
        Let a decided possession count half::

            rows = game_decided(possessions)
            p = replace(JOINT_IMPACT_PARAMS["00"], blowout_share=0.5)
            ratings, state = joint_impact_season(rows, box_prior, ages, 2026, params=p)
    """
    first = pl.col("offense_team_id") == pl.col("offense_team_id").first().over("game_id")
    signed = pl.when(first).then(pl.col("points")).otherwise(-pl.col("points")).cast(pl.Float64).fill_null(0.0)
    left = (
        pl.col("start_seconds_remaining") + period_seconds * (periods - pl.col("period")).clip(lower_bound=0)
    ).fill_null(0.0)
    spread = MARGIN_SD * (left.clip(lower_bound=30.0) / (periods * period_seconds)).sqrt()
    return (
        possessions.with_row_index("_row")
        .sort("game_id", "period", "possession_number", maintain_order=True)
        .with_columns(_lead=signed.cum_sum().over("game_id") - signed)
        .with_columns(decided=1.0 - (-0.5 * (pl.col("_lead") / spread) ** 2).exp())
        .sort("_row")
        .drop("_row", "_lead")
    )


def _trips(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per regular-season free throw that isn't a technical one, with its number in the trip."""
    return plays.filter(
        pl.col("action_type").str.to_lowercase().str.contains("free throw", literal=True)
        & (pl.col("is_technical").fill_null(False) == False)
        & (_game_id().str.slice(2, 1) == "2")
        & pl.col("ft_number").is_not_null()
    ).select(
        _game_id(),
        pl.col("period", "possession_number", "person_id").cast(pl.Int64),
        pl.col("ft_number", "ft_attempts").cast(pl.Int64),
        made=(pl.col("description").str.starts_with("MISS") == False).cast(pl.Float64),
    )


def free_throw_trip_points(possessions: pl.DataFrame, plays: Mapping[int, pl.DataFrame], season: int) -> pl.DataFrame:
    """Points each possession's free throws are expected to add, or cost, because of their number in the trip.

    The second of two goes in about five points in a hundred more often than the first. Who is fouled how says nothing
    about the players on the floor, so ``trip_share`` can take this out. The effect of each number (first of one, second
    of two and so on) is the league's makes less the shooters' usual rates over the three seasons before.

    ``free_throw_luck`` is measured against the shooter's usual rate for any free throw, so it holds this effect too. With
    both in use ``free_throw_share + trip_share`` of it is taken out: to take it out once, their sum should be 1.

    Args:
        possessions: The season's rows with ``game_id``, ``period`` and ``possession_number``.
        plays: Play-by-play rows by ending year, as for
            :func:`~sportsdataverse.nba.nba_joint_impact_inputs.free_throw_luck`, with ``ft_number``, ``ft_attempts`` and
            ``is_technical`` too. Without an earlier season the effect is the season's own.
        season: The season's ending year.

    Returns:
        ``possessions`` in its own order with ``trip_points``, 0 without a free throw, and 0 throughout when ``plays`` has
        no regular-season free throw at all.

    Raises:
        ValueError: If ``plays`` has no rows for ``season``.

    Example:
        Beside the luck of the same free throws::

            rows = free_throw_trip_points(free_throw_luck(possessions, plays, 2026), plays, 2026)
    """
    if season not in plays:
        raise ValueError(f"plays has no season {season}")
    taken = {y: _trips(plays[y]) for y in range(season - LUCK_SEASONS, season + 1) if y in plays}
    past = [y for y in taken if y < season and taken[y].height] or [season]
    every = pl.concat([taken[y].with_columns(w=pl.lit(LUCK_DECAY ** (season - y))) for y in past])
    league = float((every["made"] * every["w"]).sum() / every["w"].sum()) if every.height else 0.0
    usual = every.group_by("person_id").agg(
        usual=((pl.col("made") * pl.col("w")).sum() + FREE_THROW_PAD * league) / (pl.col("w").sum() + FREE_THROW_PAD)
    )
    number = ["ft_number", "ft_attempts"]
    effect = (
        every.join(usual, on="person_id")
        .group_by(number)
        .agg(effect=((pl.col("made") - pl.col("usual")) * pl.col("w")).sum() / pl.col("w").sum())
    )
    points = taken[season].join(effect, on=number, how="left").group_by(_KEYS).agg(trip_points=pl.col("effect").sum())
    own = [f"_{c}" for c in _KEYS]
    return (
        possessions.drop("trip_points", strict=False)
        .with_columns(_game_id().alias("_game_id"), *(pl.col(c).cast(pl.Int64).alias(f"_{c}") for c in _KEYS[1:]))
        .join(points.rename(dict(zip(_KEYS, own, strict=True))), on=own, how="left", maintain_order="left")
        .drop(own)
        .with_columns(pl.col("trip_points").fill_null(0.0))
    )


def coached_seasons(games: pl.DataFrame, coaches: pl.DataFrame) -> pl.DataFrame:
    """The seasons each player began under another coach of the team he ended the season before with.

    Args:
        games: One row per player-game: ``player_id``, ``team_id``, ``season`` and ``game_date``.
        coaches: One row per run of games of a head coach: ``season``, ``team_id``, ``coach_id`` and ``first_date``.

    Returns:
        ``player_id`` and ``coached_seasons``, a list of ending years, for every player of ``games``. A player who
        changed teams isn't listed for it: :func:`~sportsdataverse.nba.nba_joint_impact_steps.moved_seasons` has him.

    Example:
        Both lists in the ``players`` frame::

            players = bio.join(moved_seasons(games), on="player_id", how="left")
            players = players.join(coached_seasons(games, coaches), on="player_id", how="left")
    """
    runs = (
        coaches.select(pl.col("team_id", "season").cast(pl.Int64), pl.col("coach_id").cast(pl.Utf8), "first_date")
        .sort("team_id", "season", "first_date")
        .group_by("team_id", "season", maintain_order=True)
        .agg(opened=pl.col("coach_id").first(), closed=pl.col("coach_id").last())
    )
    before = runs.select("team_id", pl.col("season") + 1, "closed")
    changed = runs.select("team_id", "season", "opened").join(before, on=["team_id", "season"])
    changed = changed.filter(pl.col("opened") != pl.col("closed")).select("team_id", "season", coached=pl.lit(True))
    teams = (
        games.select(pl.col("player_id", "team_id", "season").cast(pl.Int64), "game_date")
        .sort("player_id", "game_date", maintain_order=True)
        .group_by("player_id", "season", maintain_order=True)
        .agg(team_id=pl.col("team_id").first(), last=pl.col("team_id").last())
        .sort("player_id", "season")
        .with_columns(
            stayed=(pl.col("team_id") == pl.col("last").shift(1).over("player_id"))
            & (pl.col("season") == pl.col("season").shift(1).over("player_id") + 1)
        )
        .join(changed, on=["team_id", "season"], how="left", maintain_order="left")
    )
    hit = pl.col("stayed").fill_null(False) & pl.col("coached").fill_null(False)
    return teams.group_by("player_id", maintain_order=True).agg(coached_seasons=pl.col("season").filter(hit))


#: Columns of :func:`goaltending_rates`, to append to the box prior's features.
GOALTENDING_FEATURES: list[str] = ["def_goaltends", "off_goaltends"]


def goaltending_rates(plays: pl.DataFrame, games: pl.DataFrame) -> pl.DataFrame:
    """Defensive and offensive goaltending calls on each player, per 100 possessions on that end.

    A goaltended shot counts as made, so a shot blocker who reaches too late gives back part of what his blocks save.

    Args:
        plays: A season's play-by-play rows with ``game_id``, ``person_id`` and ``sub_type``.
        games: :func:`~sportsdataverse.nba.nba_stat_memory.player_stat_games` of the season; ``pts_n`` is read as the
            possessions on either end.

    Returns:
        ``player_id`` and :data:`GOALTENDING_FEATURES`, each padded with the league's rate and centered on it.

    Example:
        Beside the shot mix::

            features = features.join(goaltending_rates(plays, games), on="player_id", how="left")
    """
    kind = pl.col("sub_type").str.to_lowercase()
    calls = (
        plays.select(_game_id(), pl.col("person_id").cast(pl.Int64).alias("player_id"), kind=kind)
        .filter(pl.col("game_id").str.slice(2, 1) == "2")
        .group_by("player_id")
        .agg(
            def_goaltends=(pl.col("kind") == "defensive goaltending").sum().cast(pl.Float64),
            off_goaltends=(pl.col("kind") == "offensive goaltending").sum().cast(pl.Float64),
        )
    )
    rows = (
        games.group_by("player_id")
        .agg(n=pl.col("pts_n").cast(pl.Float64).sum())
        .sort("player_id")
        .join(calls, on="player_id", how="left", maintain_order="left")
        .with_columns(pl.col(GOALTENDING_FEATURES).fill_null(0.0))
    )
    league = {c: pl.col(c).sum() / pl.col("n").sum() for c in GOALTENDING_FEATURES}
    return rows.select(
        "player_id",
        *(
            (100.0 * ((pl.col(c) + GOALTENDING_PAD * r) / (pl.col("n") + GOALTENDING_PAD) - r)).alias(c)
            for c, r in league.items()
        ),
    )


def preseason_forecast(
    forecast: pl.DataFrame,
    state: pl.DataFrame,
    possessions: pl.DataFrame | _Equations,
    ages: pl.DataFrame,
    *,
    params: JointImpactParams | None = None,
    players: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """Opening-night forecasts that have also read the preseason's lineups.

    Each player starts at his forecast, as sure as the belief is of his skill, and the preseason's possessions move him
    the way a season's do, each counting ``preseason_share``.

    Args:
        forecast: :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_forecast` output.
        state: The belief it was made from.
        possessions: The coming season's preseason rows, as for
            :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`.
        ages: ``player_id``, ``season``, ``age``.
        params: The settings of the ratings. Default the NBA's, whose ``preseason_share`` of 0 changes nothing.
        players: As for :func:`~sportsdataverse.nba.nba_joint_impact.joint_impact_season`.

    Returns:
        ``forecast`` with a new ``forecast`` column. A player without a forecast, or without a preseason possession,
        keeps what he had.

    Example:
        With the preseason counting a quarter::

            p = replace(JOINT_IMPACT_FULL_PARAMS, preseason_share=0.25)
            rows = possessions.filter(pl.col("game_id").str.starts_with("001"))
            forecast = preseason_forecast(forecast, state, rows, ages, params=p, players=players)
    """
    p = params or JOINT_IMPACT_PARAMS["00"]
    if isinstance(possessions, pl.DataFrame):  # here they are the possessions, not an addition to a season's
        possessions = possessions.drop("preseason", strict=False)
    eq = possessions if isinstance(possessions, _Equations) else _equations(possessions)
    if eq is None or not p.preseason_share or forecast.is_empty():
        return forecast
    gain = _preseason_gain(forecast, state, eq, ages, p, players)
    return (
        forecast.join(gain, on="player_id", how="left", maintain_order="left")
        .with_columns(forecast=pl.col("forecast") + (pl.col("_o_gain") + pl.col("_d_gain")).fill_null(0.0))
        .drop("_o_gain", "_d_gain")
    )


def _preseason_gain(
    forecast: pl.DataFrame,
    state: pl.DataFrame,
    eq: _Equations,
    ages: pl.DataFrame,
    p: JointImpactParams,
    players: pl.DataFrame | None,
) -> pl.DataFrame:
    """``(player_id, _o_gain, _d_gain)``: how far the preseason's lineups move each player on either side."""
    season, n = int(forecast["season"][0]), len(eq.pids)
    ahead = _roll(state.drop("league_id", strict=False), season, p, _moved(players, season, p))
    belief = _enter(ahead, eq.pids, eq.counts[:n] + eq.counts[n:], season, ages, p, players)
    own = pl.DataFrame({"player_id": eq.pids}).join(belief, on="player_id", how="left", maintain_order="left")
    own = own.join(forecast.select("player_id", "forecast"), on="player_id", how="left", maintain_order="left")
    shift = (own["forecast"] - own["o_skill"] - own["d_skill"]).to_numpy() / 2.0
    shift = np.where(np.isfinite(shift), shift, np.nanmean(shift) if np.isfinite(shift).any() else 0.0)
    mean = np.concatenate([own["o_skill"].to_numpy() + shift, own["d_skill"].to_numpy() + shift])
    var = np.concatenate([own["o_skill_var"].to_numpy(), own["d_skill_var"].to_numpy()])
    plain = dataclasses.replace(p, **{share: 0.0 for share, _ in _RESPONSES + _WEIGHTS})
    gram, rhs, variance = eq.system(plain)
    gram, rhs = p.preseason_share * gram, p.preseason_share * rhs
    left = gram * var[None, :]
    left[np.diag_indices_from(left)] += variance * p.noise_scale
    moved = var * np.linalg.solve(left, rhs - gram @ mean)
    return pl.DataFrame({"player_id": eq.pids, "_o_gain": moved[:n], "_d_gain": moved[n:]})
