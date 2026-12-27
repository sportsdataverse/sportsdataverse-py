"""Who gets the minutes when a core NBA player is out: a plain share against one that follows likeness (rules: PLAN.md).

Example:
    From the released files to the verdict, in a fresh report (``result.json`` here is scored and stays as it is)::

        uv run python tools/models/minutes_when_out/study.py prepare
        uv run python tools/models/minutes_when_out/study.py tune --out /tmp/minutes_when_out/result.json
        uv run python tools/models/minutes_when_out/study.py score --out /tmp/minutes_when_out/result.json
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from itertools import product
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from tools.models.injury_and_career_study.tables import REGULAR, player_games  # noqa: E402

SEED = 20261226
DRAWS = 2000
TUNE = range(2019, 2023)
SCORE = range(2023, 2026)
LOOK_BACK = 10
CORE = 24.0
REGULARS = 5.0
CAP = 42.0
GAME = 240.0
POWERS = (0.0, 0.5, 1.0, 1.5, 2.0)
ROLE = tuple(round(-0.5 + 0.05 * i, 2) for i in range(31))
MIN_SHARE = 0.05
STATS = ("fg3a", "ast", "reb")
#: A player's season counts toward the spread of each statistic from this many minutes on.
SPREAD_MINUTES = 250
STINT = ["season", "team_id", "player_id"]


# --- cases -----------------------------------------------------------------------------------------------------------


def season_rates(logs: pl.DataFrame) -> pl.DataFrame:
    """Each player's threes tried, assists and rebounds per minute, season to date, before each game day.

    Args:
        logs: ``season``, ``player_id``, ``date``, ``minutes`` and the three statistics, one row a game played.

    Returns:
        ``season``, ``player_id``, ``date`` (the day the rates include) and the three rates.
    """
    days = logs.group_by("season", "player_id", "date").agg(pl.col("minutes", *STATS).sum()).sort("date")
    totals = days.with_columns(pl.col("minutes", *STATS).cum_sum().over("season", "player_id"))
    return totals.filter(pl.col("minutes") > 0).select(
        "season", "player_id", "date", *(pl.col(s) / pl.col("minutes") for s in STATS)
    )


def spreads(logs: pl.DataFrame) -> dict[str, float]:
    """The spread of each rate over player seasons."""
    whole = logs.group_by("season", "player_id").agg(pl.col("minutes", *STATS).sum())
    whole = whole.filter(pl.col("minutes") >= SPREAD_MINUTES)
    return {s: float((whole[s] / whole["minutes"]).std()) for s in STATS}  # type: ignore[arg-type]


def cases(grid: pl.DataFrame, rates: pl.DataFrame, spread: dict[str, float]) -> pl.DataFrame:
    """One row a teammate in every game where a core player misses his first game of an absence.

    Args:
        grid: Every team game crossed with its players, as ``player_games`` gives it.
        rates: Season-to-date rates from ``season_rates``.
        spread: What one unit of each rate is divided by.

    Returns:
        ``season``, ``team_id``, ``n`` (the case), ``player_id``, ``ref`` (average over the team's last ten games),
        ``actual`` and ``likeness`` (0 on average and spread 1 within the case).
    """
    minutes = pl.col("minutes").fill_null(0.0)
    regulation = (
        grid.group_by("season", "team_id", "n")
        .agg(total=minutes.sum())
        .filter(pl.col("total") <= GAME + 5)
        .drop("total")
    )
    # The averages: this team's games n-10 to n-1, with 0 for a game he did not play, before he joined included.
    played = grid.filter(pl.col("played")).select(*STINT, "minutes", when="n")
    past = (
        grid.filter(pl.col("n") >= LOOK_BACK)
        .select(*STINT, "n")
        .join(played, on=STINT)
        .filter(pl.col("when") < pl.col("n"), pl.col("when") >= pl.col("n") - LOOK_BACK)
        .group_by(*STINT, "n")
        .agg(ref=pl.col("minutes").sum() / LOOK_BACK, when_played=pl.col("minutes").mean())
    )
    g = (
        grid.sort(*STINT, "n")
        .with_columns(before=pl.col("played").shift(1).over(STINT).fill_null(False))
        .with_columns(last=pl.when(pl.col("n").diff().over(STINT) == 1).then(pl.col("before")).otherwise(False))
        .join(past, on=[*STINT, "n"])
        .join(regulation, on=["season", "team_id", "n"], how="semi")
        .sort("date")
        .join_asof(
            rates.sort("date"), on="date", by=["season", "player_id"], allow_exact_matches=False, check_sortedness=False
        )
    )
    scaled = [(pl.col(s) / spread[s]).alias(s) for s in STATS]
    out = g.filter(
        (pl.col("played") == False)
        & (pl.col("last") == True)
        & (pl.col("listed_out") == True)
        & (pl.col("when_played") >= CORE)
    )
    weight = pl.col("ref")
    gone = (
        out.with_columns(scaled)
        .group_by("season", "team_id", "n")
        .agg(((pl.col(s) * weight).sum() / weight.sum()).alias(f"{s}_out") for s in STATS)
    )
    mates = g.filter((pl.col("out_any_reason") == False) & (pl.col("ref") >= REGULARS)).with_columns(scaled)
    apart = pl.sum_horizontal((pl.col(s) - pl.col(f"{s}_out")) ** 2 for s in STATS).sqrt()
    case = ["season", "team_id", "n"]
    return (
        mates.join(gone, on=case)
        .with_columns(likeness=-apart)
        .with_columns((pl.col("likeness") - pl.col("likeness").mean().over(case)) / pl.col("likeness").std().over(case))
        .select(*case, "player_id", "ref", actual=minutes, likeness=pl.col("likeness").fill_nan(0.0).fill_null(0.0))
        .sort(*case, "player_id")
    )


# --- forecasts -------------------------------------------------------------------------------------------------------


@dataclass
class Block:
    """Cases as rows of equal width; ``there`` marks the real teammates."""

    ref: np.ndarray
    actual: np.ndarray
    likeness: np.ndarray
    there: np.ndarray
    season: np.ndarray
    group: np.ndarray


def block(rows: pl.DataFrame) -> Block:
    """Turn the long table of ``cases`` into arrays of one row a case."""
    case = ["season", "team_id", "n"]
    wide = rows.group_by(case, maintain_order=True).agg("ref", "actual", "likeness")
    width = max(wide["ref"].list.len())  # type: ignore[type-var]
    there = np.arange(width) < wide["ref"].list.len().to_numpy()[:, None]
    grids = []
    for name in ("ref", "actual", "likeness"):
        grid = np.zeros(there.shape)
        grid[there] = wide[name].explode(empty_as_null=False).to_numpy()
        grids.append(grid)
    teams = wide.select(pl.struct("season", "team_id").rank("dense") - 1).to_series().to_numpy()
    return Block(*grids, there=there, season=wide["season"].to_numpy(), group=teams)  # type: ignore[misc]


def forecast(b: Block, a: float, power: float, c: float) -> np.ndarray:
    """Averages plus a part of the missing minutes, capped at 42 with the excess shared out again.

    Args:
        b: The cases.
        a: Power of the average.
        power: Power of the room left under the cap.
        c: Pull of likeness; 0 is the plain forecast.

    Returns:
        Minutes for each teammate, 0 where there is none.
    """
    start = np.minimum(b.ref, CAP)
    room = CAP - start
    weight = np.where(b.there, b.ref**a * room**power * np.exp(c * b.likeness), 0.0)
    left = np.clip(GAME - start.sum(axis=1), 0.0, None)
    given = np.zeros_like(b.ref)
    for _ in range(b.ref.shape[1]):
        open_weight = np.where(given < room - 1e-9, weight, 0.0)
        total = open_weight.sum(axis=1)
        share = np.divide(left, total, out=np.zeros_like(left), where=total > 0)
        step = np.minimum(open_weight * share[:, None], room - given)
        given = given + step
        left = left - step.sum(axis=1)
        if left.max() < 1e-6 or not step.any():
            break
    return start + given


def error(b: Block, guess: np.ndarray) -> float:
    """Mean absolute error over teammates."""
    return float(np.abs(guess - b.actual)[b.there].mean())


def tune(b: Block) -> dict[str, Any]:
    """The lowest error on the tuning seasons, for each forecast on its own."""
    tried = {(a, p, c): error(b, forecast(b, a, p, c)) for a, p, c in product(POWERS, POWERS, ROLE)}
    plain = min((k for k in tried if k[2] == 0.0), key=tried.__getitem__)
    role = min(tried, key=tried.__getitem__)
    return {
        "cases": len(b.season),
        "averages": error(b, b.ref),
        "plain": {"a": plain[0], "b": plain[1], "error": tried[plain]},
        "role": {"a": role[0], "b": role[1], "c": role[2], "error": tried[role]},
    }


def pull(b: Block, plain: np.ndarray) -> float:
    """Minutes above the plain forecast tied to one standard deviation of likeness."""
    x, y = b.likeness[b.there], (b.actual - plain)[b.there]
    return float((x * y).sum() / (x * x).sum())


def whole(b: Block, seasons: range) -> Block:
    """The cases as they came, once every season asked for has some: a missing file must not pass a check unseen."""
    if missing := sorted(set(seasons) - set(b.season.tolist())):
        raise SystemExit(f"no cases in {missing}: run prepare again")
    return b


def compare(b: Block, plain: np.ndarray, role: np.ndarray, draws: int = DRAWS) -> dict[str, Any]:
    """The scored seasons: errors, the role forecast's gain with its range, and the pass rule of PLAN.md."""
    gain = np.where(b.there, np.abs(plain - b.actual) - np.abs(role - b.actual), 0.0).sum(axis=1)
    size = b.there.sum(axis=1)
    groups = int(b.group.max()) + 1
    gains, sizes = np.bincount(b.group, gain, groups), np.bincount(b.group, size, groups)
    pick = np.random.default_rng(SEED).integers(0, groups, (draws, groups))
    low, high = np.quantile(gains[pick].sum(axis=1) / sizes[pick].sum(axis=1), [0.025, 0.975])
    by_season = {str(s): float(gain[b.season == s].sum() / size[b.season == s].sum()) for s in np.unique(b.season)}
    errors = {"averages": error(b, b.ref), "plain": error(b, plain), "role": error(b, role)}
    total = float(gain.sum() / size.sum())
    share = total / (errors["averages"] - errors["plain"])
    checks = {
        "range_above_zero": bool(low > 0),
        "better_every_season": all(v > 0 for v in by_season.values()),
        "big_enough": bool(errors["averages"] > errors["plain"] and share >= MIN_SHARE),
    }
    return {
        "cases": len(b.season),
        "teammates": int(size.sum()),
        "error": errors,
        "gain": total,
        "range": [float(low), float(high)],
        "share_of_plain_gain": share,
        "gain_by_season": by_season,
        "minutes_per_sd_of_likeness": pull(b, plain),
        "checks": checks,
        "passes": all(checks.values()),
    }


# --- steps -----------------------------------------------------------------------------------------------------------


def prepare(work: Path) -> None:
    """Read the released files and write the cases of the tuning and the scored seasons."""
    import sportsdataverse.nba as nba

    work.mkdir(parents=True, exist_ok=True)
    seasons = range(min(TUNE), max(SCORE) + 1)
    loaders = {"ir": nba.load_nba_stats_injury_report, "gl": nba.load_nba_stats_player_game_logs}
    loaders["sc"] = nba.load_nba_stats_schedules
    for stem, load in loaders.items():
        for season in seasons:  # the loaders take the year a season starts
            load([season - 1]).write_parquet(work / f"{stem}_{season}.parquet")
    grid = player_games(work, seasons)
    logs = pl.concat(
        (
            pl.read_parquet(work / f"gl_{s}.parquet")
            .filter(pl.col("season_type") == REGULAR)
            .select("player_id", "game_id", *STATS, minutes=pl.col("min").cast(pl.Float64))
            for s in seasons
        ),
        how="vertical_relaxed",
    ).join(grid.select("game_id", "season", "date").unique("game_id"), on="game_id")
    rates = season_rates(logs)
    table = cases(grid, rates, spreads(logs.filter(pl.col("season").is_in(list(TUNE)))))
    for name, part in (("tune", TUNE), ("score", SCORE)):
        table.filter(pl.col("season").is_in(list(part))).write_parquet(work / f"cases_{name}.parquet")
    print(table.group_by("season").agg(pl.struct("team_id", "n").n_unique(), teammates=pl.len()).sort("season"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=("prepare", "tune", "score"))
    parser.add_argument("--work", type=Path, default=Path("/tmp/minutes_when_out"))
    parser.add_argument("--out", type=Path, default=Path(__file__).with_name("result.json"))
    args = parser.parse_args()
    if args.step == "prepare":
        prepare(args.work)
        return
    result = json.loads(args.out.read_text()) if args.out.exists() else {}
    if "scored" in result:
        raise SystemExit("already scored: the test seasons are read once. Pass a fresh --out to repeat the study")
    if args.step == "tune":
        result["tuned"] = tune(whole(block(pl.read_parquet(args.work / "cases_tune.parquet")), TUNE))
    else:
        b = whole(block(pl.read_parquet(args.work / "cases_score.parquet")), SCORE)
        p, r = result["tuned"]["plain"], result["tuned"]["role"]
        plain, role = forecast(b, p["a"], p["b"], 0.0), forecast(b, r["a"], r["b"], r["c"])
        result["scored"] = compare(b, plain, role)
    print(json.dumps(result, indent=1))
    args.out.write_text(json.dumps(result, indent=1) + "\n")


if __name__ == "__main__":
    main()
