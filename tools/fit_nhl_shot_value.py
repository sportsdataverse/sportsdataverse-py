# tools/fit_nhl_shot_value.py
"""Fit the constants of ``sportsdataverse.nhl.nhl_shot_value`` from our own play-by-play.

* ``weights``  -> ``SCORE_VENUE_WEIGHTS``: at 5v5, both teams' share over this side's share, per home lead.
* ``talent``   -> ``TALENT_PRIORS``: Gamma prior of goals per expected goal, by marginal likelihood per position
  group, then its log-likelihood gain over the prior mean on the season after the last one fitted.
* ``rebounds`` -> ``REBOUND_XG``: mean expected goals of a rebound shot, next to the share that scored.
* ``pwhl-talent`` -> ``pwhl_player_impact.PWHL_TALENT_PRIORS``: the same prior on every PWHL season asked for, none
  held out. xG is ``pwhl_shot_value``'s own coordinate model, fitted on those seasons.

Each reads ``xg`` as the plays carry it, so refit after an expected-goals retrain. No MoneyPuck data is read.

Usage::

    uv run python tools/fit_nhl_shot_value.py weights --seasons 2022 2023 2024 2025 2026
    uv run python tools/fit_nhl_shot_value.py talent --seasons $(seq 2011 2026)
    uv run python tools/fit_nhl_shot_value.py rebounds --seasons 2024 2025 2026 --models <xg_v2 directory>
    uv run python tools/fit_nhl_shot_value.py pwhl-talent --seasons 2024 2025 2026 2027
"""

from __future__ import annotations

import argparse
import sys

import numpy as np
import polars as pl

from sportsdataverse.nhl.nhl_loaders import load_nhl_pbp_full, load_nhl_rosters
from sportsdataverse.nhl.nhl_shot_quality import nhl_shot_quality
from sportsdataverse.nhl.nhl_shot_value import nhl_shot_value
from sportsdataverse.pwhl.pwhl_loaders import load_pwhl_pbp
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_shot_value


def season_shots(season: int, args: argparse.Namespace) -> pl.DataFrame:
    """One season's shot rows, from ``--pbp`` (a ``{season}`` path pattern) or the release."""
    if args.pbp:
        pbp = pl.read_parquet(args.pbp.format(season=season), use_pyarrow=True)
    else:
        pbp = load_nhl_pbp_full([season])
    if pbp.height == 0:
        raise SystemExit(f"{season}: no play-by-play")
    if args.models:
        pbp = nhl_shot_quality(pbp, players(season, args), model_dir=args.models)
    return nhl_shot_value(pbp, xg_scored=True).with_columns(season_end=pl.lit(season))


def players(season: int, args: argparse.Namespace) -> pl.DataFrame:
    return pl.read_parquet(args.players.format(season=season)) if args.players else load_nhl_rosters([season])


def weights(shots: pl.DataFrame) -> dict[str, dict[str, list[float]]]:
    """``SCORE_VENUE_WEIGHTS`` from 5v5 shots with a goalie in the net."""
    five = shots.filter((pl.col("strength_state") == "5v5") & ~pl.col("empty_net")).with_columns(
        lead=pl.when("is_home").then("score_diff").otherwise(-pl.col("score_diff")).clip(-3, 3)
    )
    out = {}
    for name, value, rows in (
        ("attempts", pl.len(), five),
        ("unblocked", pl.len(), five.filter("is_unblocked")),
        ("xg", pl.col("xg").sum(), five),
    ):
        t = rows.group_by("lead", "is_home").agg(v=value).sort("lead")
        home, away = (t.filter(pl.col("is_home") == side)["v"].to_numpy().astype(float) for side in (True, False))
        both = home + away
        out[name] = {"home": (both / (2 * home)).round(3).tolist(), "away": (both / (2 * away)).round(3).tolist()}
    return out


def talent_prior(goals: np.ndarray, xg: np.ndarray) -> tuple[float, float]:
    """``(k, mean)`` maximising the negative-binomial likelihood of each shooter's goals."""
    from scipy.optimize import minimize
    from scipy.special import gammaln

    def loss(p: np.ndarray) -> float:
        k, mean = np.exp(p)
        b = k / mean
        ll = gammaln(goals + k) - gammaln(k) + k * np.log(b / (b + xg)) + goals * np.log(xg / (b + xg))
        return -float(ll.sum())

    k, mean = np.exp(minimize(loss, [np.log(15.0), 0.0], method="Nelder-Mead").x)
    return float(k), float(mean)


def talent(shots: pl.DataFrame, who: pl.DataFrame) -> dict[str, dict[str, float]]:
    """Priors on every season but the last, scored on the last."""
    s = (
        shots.filter(pl.col("xg").is_not_null() & ~pl.col("empty_net") & pl.col("shooter_id").is_not_null())
        .join(who, left_on="shooter_id", right_on="player_id")
        .group_by("shooter_id", "group", "season_end")
        .agg(g=pl.col("is_goal").sum().cast(pl.Float64), x=pl.col("xg").sum())
    )
    last = max(shots["season_end"].unique())
    out = {}
    for group in ("F", "D"):
        here = s.filter(pl.col("group") == group)
        before = here.filter(pl.col("season_end") < last).group_by("shooter_id").agg(pl.col("g", "x").sum())
        k, mean = talent_prior(before["g"].to_numpy(), before["x"].to_numpy())
        after = here.filter(pl.col("season_end") == last).join(
            before.select("shooter_id", r=(pl.col("g") + k) / (pl.col("x") + k / mean)), on="shooter_id", how="left"
        )
        g, x, r = (after[c].to_numpy() for c in ("g", "x", "r"))
        r = np.where(np.isnan(r.astype(float)), mean, r.astype(float))
        gain = g * np.log(r / mean) - x * (r - mean)
        out[group] = {"k": k, "mean": mean, "players": before.height, "test_season": last}
        out[group] |= {"loglik_gain": float(gain.sum()), "half_width_95": float(1.96 * gain.std() * len(gain) ** 0.5)}
    return out


def pwhl_talent(plays: pl.DataFrame) -> dict[str, dict[str, float]]:
    """Priors on every season in ``plays`` (raw ``load_pwhl_pbp`` rows)."""
    group = pl.when(pl.col("player_position").str.contains("D")).then(pl.lit("D")).otherwise(pl.lit("F"))
    who = (
        plays.filter((pl.col("event") == "shot") & pl.col("player_position").ne_missing("G"))
        .select(shooter_id=pl.col("player_id").cast(pl.Int64), group=group)
        .group_by("shooter_id")
        .agg(pl.col("group").mode().sort().first())
    )
    by_shooter = (
        pwhl_shot_value(plays)
        .filter(pl.col("xg").is_not_null() & ~pl.col("empty_net"))
        .join(who, on="shooter_id")
        .group_by("shooter_id", "group")
        .agg(g=pl.col("is_goal").sum().cast(pl.Float64), x=pl.col("xg").sum())
    )
    out = {}
    for name in ("F", "D"):
        rows = by_shooter.filter(pl.col("group") == name)
        k, mean = talent_prior(rows["g"].to_numpy(), rows["x"].to_numpy())
        out[name] = {"k": k, "mean": mean, "players": rows.height}
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("what", choices=("weights", "talent", "rebounds", "pwhl-talent"))
    ap.add_argument("--seasons", type=int, nargs="+", required=True, help="END years, e.g. 2026 = 2025-26")
    ap.add_argument("--models", help="score with these shot-quality models instead of the xg column")
    ap.add_argument("--pbp", help="local play-by-play path with {season} in it")
    ap.add_argument("--players", help="local roster path with {season} in it")
    args = ap.parse_args(argv)
    if args.what == "pwhl-talent":
        for group, row in pwhl_talent(load_pwhl_pbp(args.seasons)).items():
            print(group, row)
        return 0
    shots = pl.concat([season_shots(s, args) for s in args.seasons])
    if args.what == "weights":
        for name, sides in weights(shots).items():
            print(name, sides)
    elif args.what == "talent":
        who = pl.concat([players(s, args).select("player_id", "position_code") for s in args.seasons])
        who = who.unique("player_id", keep="last").select(
            pl.col("player_id").cast(pl.Int64),
            group=pl.when(pl.col("position_code") == "D").then(pl.lit("D")).otherwise(pl.lit("F")),
        )
        for group, row in talent(shots, who).items():
            print(group, row)
    else:
        r = shots.filter(pl.col("is_rebound") == True)  # noqa: E712
        print(r.select(pl.len(), xg=pl.col("xg").mean(), scored=pl.col("is_goal").mean()).to_dicts()[0])
    return 0


if __name__ == "__main__":
    sys.exit(main())
