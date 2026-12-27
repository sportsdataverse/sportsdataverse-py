"""Fit the constants of ``mlb_player_value`` and score it against its pass rule.

The rule was written before the build and is not to be moved. It has three parts:

* **Adds up.** Each season's league total is within 1 run of zero for every part, and clubs' runs
  above average track their run difference with a root mean square error under 25 runs.
* **Predicts.** With everything fitted through 2023, a club's returning players predict 2024 to 2026
  wins with a smaller root mean square error than last season's run difference does.
* **Each part earns its place.** Dropping a part must make that prediction worse. One that doesn't is
  shown separately and left out of the total.

How it is read here: a returning player played for the club this season and last, and brings last
season's value for that club. Each predictor is a club's runs per game last season, turned into a
winning percentage by a line fitted on the seasons through 2023, weighted by games. 2019 and 2020
are both kept. "Dropping a part" drops it from the total of all twelve, with replacement runs held.
No other site's value number is read anywhere.

Offline: reads release files from one folder, named ``<name>_<season>.parquet``. All are on
sportsdataverse-data: ``mlb_pbp``, ``mlb_runners`` and ``mlb_schedule`` (1988 on), ``mlb_statcast``,
``mlb_xera`` and ``mlb_leverage_index`` (2015 on), and ``retrosheet_fielding`` (1988 to 2014, from the
``mlb_retrosheet`` release). The Chadwick register is read as ``people.parquet`` with ``key_retro`` and
``key_mlbam``. The parts of every season take about 2 minutes on 4 cores and are kept in ``--cache``
and built again when the module or a season's release files are newer.

Usage::

    uv run python tools/models/mlb_player_value/fit_and_score.py --data <folder> --cache <folder>

Writes ``pass_rule.json`` beside this file. The exit code is 0 whatever the verdict: the verdict is
in the file, and ``PARTS_LEFT_OUT`` in the module must equal ``earns_its_place.failed``.
"""

from __future__ import annotations

import argparse
import importlib
import json
from multiprocessing import get_context
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

# The package exports the function under the module's own name, so the module is imported by path.
value = importlib.import_module("sportsdataverse.mlb.mlb_player_value")

FIRST, TRACKED, LAST = 1988, 2015, 2026
FITTED_THROUGH = 2023
MAX_LEAGUE_RUNS, MAX_TEAM_RMSE = 1.0, 25.0
CLUB = ["season", "team_id"]
FIELDING = ["range", "double_plays", "arm", "framing", "throwing", "blocking"]
OUT = Path(__file__).with_name("pass_rule.json")


# ---- building ----


def build_season(job: tuple[int, Path, Path]) -> None:
    """One season's parts, plus (2015 on) time by position and pitching on runs allowed alone."""
    season, data, cache = job
    done = cache / f"parts_{season}.parquet"
    inputs = [Path(value.__file__), *data.glob(f"*_{season}.parquet")]
    if done.exists() and done.stat().st_mtime > max(p.stat().st_mtime for p in inputs):
        return

    def read(name: str, year: int = season, **kwargs: Any) -> pl.DataFrame:
        return pl.read_parquet(data / f"{name}_{year}.parquet", **kwargs)

    schedule = pl.concat(
        [read("mlb_schedule", y) for y in range(max(FIRST, season - 2), season + 1)], how="diagonal_relaxed"
    )
    pbp, runners = read("mlb_pbp"), read("mlb_runners")
    if season < TRACKED:
        time = value.retrosheet_fielding_time(
            read("retrosheet_fielding"), pl.read_parquet(data / "people.parquet"), pbp, schedule
        )
        parts = value.mlb_player_value_parts(pbp, runners, schedule, fielding_time=time)
    else:
        wanted = "game_pk at_bat_number pitch_number game_type game_date game_year events description des bb_type"
        wanted += " hit_location hc_x hc_y hit_distance_sc launch_angle launch_speed on_1b on_2b on_3b outs_when_up"
        wanted += " balls strikes plate_x plate_z sz_top sz_bot stand delta_run_exp pitcher"
        wanted += " estimated_woba_using_speedangle woba_value woba_denom"
        pitches = read("mlb_statcast", columns=[*wanted.split(), *[f"fielder_{i}" for i in range(2, 10)]])
        extra = {
            "pitches": pitches,
            "expected_era": read("mlb_xera"),
            "leverage": read("mlb_leverage_index"),
        }
        parts = value.mlb_player_value_parts(pbp, runners, schedule, **extra)
        kept, value.RUNS_ALLOWED_WEIGHT = value.RUNS_ALLOWED_WEIGHT, 1.0
        allowed = value.mlb_player_value_parts(pbp, runners, schedule, **extra)
        value.RUNS_ALLOWED_WEIGHT = 0.0
        expected = parts if kept == 0.0 else value.mlb_player_value_parts(pbp, runners, schedule, **extra)
        value.RUNS_ALLOWED_WEIGHT = kept
        ends = [
            _frame(f).filter(pl.col("part") == "pitching").rename({"runs": n})
            for f, n in ((allowed, "allowed"), (expected, "expected"))
        ]
        key = ["season", "game_pk", "player_id", "team_id"]
        ends[0].join(ends[1].select(*key, "expected"), on=key).write_parquet(cache / f"pitching_{season}.parquet")
        plays = value._plate_appearances(pbp, runners, value._final_games(schedule))
        last = (
            pitches.filter(pl.col("game_type") == "R")
            .with_columns(
                pl.col("game_pk").cast(pl.Int64), (pl.col("at_bat_number") - 1).cast(pl.Int64).alias("at_bat_index")
            )
            .sort("game_pk", "at_bat_index", "pitch_number")
            .unique(["game_pk", "at_bat_index"], keep="last")
        )
        value._fielding_time(plays, last).write_parquet(cache / f"time_{season}.parquet")
    _frame(parts).write_parquet(done)
    print("built", season, flush=True)


def _frame(df: Any) -> pl.DataFrame:
    assert isinstance(df, pl.DataFrame)
    return df


# ---- fitting ----


def fit_exponent(clubs: pl.DataFrame) -> float:
    rs, ra, games, wins = (clubs[c].to_numpy().astype(float) for c in ("rs", "ra", "games", "wins"))

    def miss(power: float) -> float:
        z = ((rs + ra) / games) ** power
        return float(np.mean(games * (wins / games - 1 / (1 + (ra / rs) ** z)) ** 2))

    return round(float(min(np.arange(0.2, 0.36, 0.005), key=miss)), 3)


def fit_park_prior(schedule: pl.DataFrame) -> dict[str, float]:
    """Next-season error of the park factor for each prior, in parks with over 50 games both years."""
    alone = _frame(value.mlb_park_run_factors(schedule, seasons_back=1, prior_games=0.0))
    out = {}
    for prior in (0, 40, 80, 120, 160, 240, 400):
        now = _frame(value.mlb_park_run_factors(schedule, prior_games=float(prior))).with_columns(pl.col("season") + 1)
        pair = now.join(alone, on=["season", "venue_id"], suffix="_next").filter(
            (pl.col("games_next") > 50) & (pl.col("season") <= FITTED_THROUGH)
        )
        miss = pair.select(((pl.col("park_factor") - pl.col("park_factor_next")) ** 2).mean().sqrt()).item()
        out[str(prior)] = round(miss, 5)
    return out


def fit_positions(parts: pl.DataFrame, time: pl.DataFrame, draws: int = 200) -> dict[str, dict[str, float]]:
    """Position runs from the same players' fielding rates at two positions within three seasons."""
    who = ["season", "game_pk", "player_id"]
    spent = time.group_by(*who, "position").agg(pl.col("time").sum())
    # Tied times go to the higher position number, so that every run fits the same constants.
    most = spent.filter(pl.col("position") > 0).sort("time", "position")
    main = most.unique(who, keep="last", maintain_order=True).select(*who, "position")
    fielded = parts.filter(pl.col("part").is_in(FIELDING)).group_by(who).agg(pl.col("runs").sum()).join(main, on=who)
    key = ["season", "player_id", "position"]
    by_season = (
        spent.group_by(key)
        .agg(pl.col("time").sum())
        .join(fielded.group_by(key).agg(pl.col("runs").sum()), on=key, how="left")
        .with_columns(pl.col("runs").fill_null(0.0))
        .with_columns(
            pl.col("runs") - pl.col("time") * (pl.col("runs").sum() / pl.col("time").sum()).over("season", "position")
        )
    )
    frames = []
    for season in range(TRACKED + 2, FITTED_THROUGH + 1):
        window = (
            by_season.filter(pl.col("season").is_between(season - 2, season))
            .group_by("player_id", "position")
            .agg(pl.col("time", "runs").sum())
            .with_columns((pl.col("runs") / pl.col("time") * value._FULL_SEASON_PA).alias("rate"))
        )
        frames.append(
            window.join(window, on="player_id", suffix="_b").filter(pl.col("position") < pl.col("position_b"))
        )
    harmonic = 2 * pl.col("time") * pl.col("time_b") / (pl.col("time") + pl.col("time_b"))
    pairs = pl.concat(frames).with_columns(harmonic.alias("weight")).filter(pl.col("weight") > 200).sort("player_id")
    spots = sorted(value.POSITION_RUNS)
    a, b = pairs["position"].to_numpy(), pairs["position_b"].to_numpy()
    design = np.stack([(a == p).astype(float) - (b == p) for p in spots], axis=1)
    gap, weight = (pairs["rate_b"] - pairs["rate"]).to_numpy(), pairs["weight"].to_numpy()
    player = pairs["player_id"].rank("dense").to_numpy().astype(int) - 1

    def solve(times: np.ndarray) -> np.ndarray:
        w = np.sqrt(weight * times)
        runs = np.linalg.lstsq(design * w[:, None], gap * w, rcond=None)[0]
        return runs - runs.mean()

    rng, n = np.random.default_rng(0), int(player.max()) + 1
    resampled = [solve(np.bincount(rng.integers(0, n, n), minlength=n)[player].astype(float)) for _ in range(draws)]
    runs, errors = solve(np.ones(len(gap))), np.std(resampled, axis=0)
    return {str(p): {"runs": round(float(r), 1), "se": round(float(s), 1)} for p, r, s in zip(spots, runs, errors)}


def fit_pitching_weight(pitching: pl.DataFrame) -> dict[str, float]:
    """How well each mix of runs allowed and expected runs predicts next season's runs allowed per out.

    Pitchers with 125 batters faced (about 30 innings) in both seasons, through 2022 to 2023.
    """
    year = pitching.group_by("season", "player_id").agg(pl.col("allowed", "expected", "opportunities").sum())
    after = year.select(
        pl.col("season") - 1, "player_id", pl.col("allowed").alias("next"), pl.col("opportunities").alias("bf_next")
    )
    pair = year.join(after, on=["season", "player_id"]).filter(
        (pl.col("season") < FITTED_THROUGH) & (pl.col("opportunities") >= 125) & (pl.col("bf_next") >= 125)
    )
    bf, bf_next = pair["opportunities"].to_numpy(), pair["bf_next"].to_numpy()
    weight, target = 2 * bf * bf_next / (bf + bf_next), pair["next"].to_numpy() / bf_next
    out = {}
    for own in np.arange(0, 1.01, 0.1):
        rate = (own * pair["allowed"] + (1 - own) * pair["expected"]).to_numpy() / bf
        cov = np.cov(rate, target, aweights=weight)
        out[f"{own:.1f}"] = round(float(cov[0, 1] / np.sqrt(cov[0, 0] * cov[1, 1])), 4)
    return out


# ---- scoring ----


def rmse(errors: np.ndarray) -> float:
    return float(np.sqrt(np.mean(errors**2)))


def predict(carried: pl.DataFrame, clubs: pl.DataFrame, parts: list[str]) -> dict[str, Any]:
    """Score last season's value (one column per part, one row per club) on next season's wins."""
    rows = (
        carried.join(clubs.select(*CLUB, "games", (pl.col("rs") - pl.col("ra")).alias("difference")), on=CLUB)
        .join(
            clubs.select(pl.col("season") - 1, "team_id", "wins", pl.col("games").alias("games_next")),
            on=CLUB,
        )
        .sort(CLUB)
    )
    games, after = rows["games"].to_numpy(), rows["games_next"].to_numpy()
    won, fit = rows["wins"].to_numpy() / after, rows["season"].to_numpy() < FITTED_THROUGH

    def misses(runs: np.ndarray) -> np.ndarray:
        x, w = np.stack([np.ones(len(runs)), runs / games], axis=1), np.sqrt(after / 162)
        line = np.linalg.lstsq((x * w[:, None])[fit], (won * w)[fit], rcond=None)[0]
        return 162 * (won - x @ line)[~fit]

    total = rows.select(pl.sum_horizontal(parts)).to_series().to_numpy()
    ours, simple = misses(total), misses(rows["difference"].to_numpy())
    pick = np.random.default_rng(1).integers(0, len(ours), (4000, len(ours)))
    gap = np.sqrt((ours[pick] ** 2).mean(axis=1)) - np.sqrt((simple[pick] ** 2).mean(axis=1))
    low, high = np.quantile(gap, [0.1, 0.9])
    return {
        "club_seasons": len(ours),
        "rmse_wins": round(rmse(ours), 4),
        "run_difference_rmse_wins": round(rmse(simple), 4),
        "same_guess_for_all_rmse_wins": round(rmse(misses(np.zeros(len(total)))), 3),
        "gap_80": [round(float(low), 3), round(float(high), 3)],
        "chance_better": round(float((gap < 0).mean()), 3),
        "without": {p: round(rmse(misses(total - rows[p].to_numpy())), 4) for p in parts if p != "replacement"},
    }


def club_errors(parts: pl.DataFrame, clubs: pl.DataFrame) -> pl.DataFrame:
    runs = parts.group_by(CLUB).agg(pl.col("runs").sum())
    miss = pl.col("rs") - pl.col("ra") - pl.col("runs")
    return (
        clubs.join(runs, on=CLUB).group_by("season").agg((miss**2).mean().sqrt().alias("rmse"), pl.len()).sort("season")
    )


def score(data: Path, cache: Path) -> dict[str, Any]:
    seasons, tracked = range(FIRST, LAST + 1), range(TRACKED, LAST + 1)
    schedule = pl.concat([pl.read_parquet(data / f"mlb_schedule_{y}.parquet") for y in seasons], how="diagonal_relaxed")
    games = value._final_games(schedule).filter(pl.col("home_score") != pl.col("away_score"))
    sides = [
        games.select("season", pl.col(f"{us}_team_id").alias("team_id"), rs=f"{us}_score", ra=f"{them}_score")
        for us, them in (("home", "away"), ("away", "home"))
    ]
    clubs = (
        pl.concat(sides)
        .group_by(CLUB)
        .agg(pl.len().alias("games"), (pl.col("rs") > pl.col("ra")).sum().alias("wins"), pl.col("rs", "ra").sum())
        .sort(CLUB)
    )
    every = pl.concat([pl.read_parquet(cache / f"parts_{y}.parquet") for y in seasons])
    parts, older = every.filter(pl.col("season") >= TRACKED), every.filter(pl.col("season") < TRACKED)
    pitching = pl.concat([pl.read_parquet(cache / f"pitching_{y}.parquet") for y in tracked])
    time = pl.concat([pl.read_parquet(cache / f"time_{y}.parquet") for y in tracked])

    earlier = older.filter(pl.col("season") >= TRACKED - 2)
    names = list(value.ALL_PARTS)

    def carried(own_club: bool, chosen: list[str]) -> pl.DataFrame:
        table = _frame(value.mlb_player_value(parts, schedule, earlier=earlier, parts_in_total=chosen))
        table = table.rename({"replacement_runs": "replacement"}).select(*CLUB, "player_id", *chosen, "replacement")
        roster = table.select(pl.col("season") - 1, "team_id", "player_id")
        if own_club:
            kept = table.join(roster, on=[*CLUB, "player_id"], how="semi")
        else:
            whole = table.group_by("season", "player_id").agg(pl.col(*chosen, "replacement").sum())
            kept = whole.join(roster, on=["season", "player_id"])
        return kept.group_by(CLUB).agg(pl.col(*chosen, "replacement").sum())

    returning = predict(carried(True, names), clubs, [*names, "replacement"])
    failed = [p for p in names if returning["without"][p] <= returning["rmse_wins"]]
    passing = [p for p in names if p not in failed]
    team_error, old_error = club_errors(parts, clubs), club_errors(older, clubs)
    league = every.group_by("season", "part").agg(pl.col("runs").sum().abs())["runs"].max()
    assert isinstance(league, float)

    def overall(errors: pl.DataFrame) -> float:
        return round(float(np.sqrt((errors["rmse"] ** 2 * errors["len"]).sum() / errors["len"].sum())), 1)

    fitted = clubs.filter(pl.col("season") <= FITTED_THROUGH)
    return {
        "constants": {
            "run_exponent": fit_exponent(fitted),
            "park_prior_games_next_season_error": fit_park_prior(schedule),
            "position_runs": fit_positions(parts, time),
            "runs_allowed_weight_next_season_r": fit_pitching_weight(pitching),
        },
        "adds_up": {
            "largest_league_total_runs": round(league, 6),
            "team_rmse_runs": overall(team_error),
            "team_rmse_runs_by_season": {str(s): round(e, 1) for s, e, _ in team_error.rows()},
            "no_fielding_team_rmse_runs": overall(old_error),
            "passed": league < MAX_LEAGUE_RUNS and max(overall(team_error), overall(old_error)) < MAX_TEAM_RMSE,
        },
        "predicts": {
            "returning_players": returning,
            "passed": returning["rmse_wins"] < returning["run_difference_rmse_wins"],
        },
        "earns_its_place": {"passed": passing, "failed": failed},
        "not_part_of_the_rule": {
            "returning_players_passing_parts_only": predict(carried(True, passing), clubs, [*passing, "replacement"]),
            "everyone_on_next_seasons_club": predict(carried(False, names), clubs, [*names, "replacement"]),
            "team_rmse_runs_passing_parts_only": overall(
                club_errors(parts.filter(pl.col("part").is_in(passing)), clubs)
            ),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True, help="folder of release files")
    parser.add_argument("--cache", type=Path, required=True, help="folder for each season's parts")
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--out", type=Path, default=OUT)
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    jobs = [(season, args.data, args.cache) for season in range(LAST, FIRST - 1, -1)]
    # polars deadlocks in forked processes.
    with get_context("spawn").Pool(args.workers) as pool:
        pool.map(build_season, jobs, chunksize=1)
    result = score(args.data, args.cache)
    args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
