"""Do aging curves get closer to the truth when the seasons after a player leaves are filled in? Rule in ``PLAN.md``.

No curve in the package is read, refitted or changed.

Usage::

    uv run python tools/models/aging_missing_seasons/study.py --cache <dir>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.nba.nba_draft_constants import BOX_VALUE_FEATURES, box_value_per100

HERE = Path(__file__).resolve().parent
RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"
ASSET = "nba_stats_player_season_stats/player_season_stats_{}.parquet"
SEASONS = tuple(range(1997, 2027))
MIN_MINUTES = 300
FIRST, LAST = 24, 34
DRAWS = 300
IMPUTATIONS = 20
BURN, THIN = 100, 15
ALL_AGES = np.arange(20, 39)
SEED = 20261226
COUNTS = ["fga", "fta", "tov", "pts", "reb", "ast", "stl", "blk", "min"]


def load(season: int, cache: Path) -> tuple[pl.DataFrame, str]:
    """One season's regular-season totals and the sha256 of the released file, downloaded once into ``cache``."""
    path = cache / f"{season}.parquet"
    if not path.exists():
        with urllib.request.urlopen(f"{RELEASES}/{ASSET.format(season)}", timeout=300) as answer:
            path.write_bytes(answer.read())
    kinds = {"measure_type": "base", "per_mode": "totals", "season_type": "regular-season"}
    d = pl.read_parquet(path, columns=["player_id", "age", *COUNTS, *kinds])
    d = d.filter(pl.all_horizontal(pl.col(k) == v for k, v in kinds.items())).drop(list(kinds))
    return d.with_columns(season=pl.lit(season)), hashlib.sha256(path.read_bytes()).hexdigest()


def season_values(totals: pl.DataFrame) -> pl.DataFrame:
    """Each counted season's box score value per 100, against its season's average weighted by minutes.

    The rates are those of ``tools/models/nba_draft/fit_aging_curve.py``.
    """
    used = pl.col("fga") + 0.44 * pl.col("fta") + pl.col("tov")
    d = totals.with_columns(pl.col(COUNTS).cast(pl.Float64)).filter(pl.col("min") >= MIN_MINUTES)
    rates = d.with_columns(
        **{f"{c}100": pl.col(c) / used.clip(1.0) * 100 for c in ("pts", "reb", "ast", "stl", "blk", "tov")},
        ts_pct=pl.col("pts") / (2 * (pl.col("fga") + 0.44 * pl.col("fta")).clip(1.0)),
        usg=used / pl.col("min") * 100,
    )
    raw = rates.with_columns(box_value_per100(rates.select(BOX_VALUE_FEATURES)).alias("raw"))
    average = (pl.col("raw") * pl.col("min")).sum().over("season") / pl.col("min").sum().over("season")
    return raw.select(
        "player_id", "season", age=pl.col("age").cast(pl.Int64), value=pl.col("raw") - average, minutes="min"
    ).sort("player_id", "age")


def grid(values: pl.DataFrame, ages: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Value and minutes as players x ages, with a gap where a player has no counted season."""
    d = values.filter(pl.col("age").is_between(int(ages[0]), int(ages[-1])))
    players = d["player_id"].unique(maintain_order=True)
    row = d.join(pl.DataFrame({"player_id": players}).with_row_index("row"), on="player_id", how="left")["row"]
    value, minutes = np.full((2, len(players), len(ages)), np.nan)
    value[row.to_numpy(), d["age"].to_numpy() - ages[0]] = d["value"].to_numpy()
    minutes[row.to_numpy(), d["age"].to_numpy() - ages[0]] = d["minutes"].to_numpy()
    return value, minutes


@dataclass(frozen=True)
class Leaving:
    """The chance of no counted season next year: a logistic model on value, log minutes, age and age squared."""

    coef: np.ndarray

    @staticmethod
    def inputs(value: np.ndarray, minutes: np.ndarray, age: np.ndarray) -> np.ndarray:
        a = (age - 29) / 5
        return np.stack([np.ones_like(value), value, np.log(minutes), a, a**2], axis=-1)

    def chance(self, value: np.ndarray, minutes: np.ndarray, age: np.ndarray, shift: float = 0.0) -> np.ndarray:
        return 1 / (1 + np.exp(-(self.inputs(value, minutes, age) @ self.coef + shift)))


def fit_leaving(values: pl.DataFrame) -> Leaving:
    """Fit on every counted season at ages 24 to 33 whose next season could have been seen."""
    seen = values.select("player_id", season=pl.col("season") - 1, stayed=pl.lit(True))
    d = values.filter(pl.col("age").is_between(FIRST, LAST - 1) & (pl.col("season") < SEASONS[-1])).join(
        seen, on=["player_id", "season"], how="left"
    )
    x = Leaving.inputs(d["value"].to_numpy(), d["minutes"].to_numpy(), d["age"].to_numpy().astype(float))
    y = d["stayed"].is_null().to_numpy().astype(float)
    b = np.zeros(x.shape[1])
    for _ in range(50):
        p = 1 / (1 + np.exp(-x @ b))
        step = np.linalg.solve((x * (p * (1 - p))[:, None]).T @ x, x.T @ (y - p))
        b += step
        if np.abs(step).max() < 1e-10:
            break
    return Leaving(b)


def share_gone(values: pl.DataFrame) -> float:
    """The real share of players with a counted season at 24, by 2016, who have none at 34."""
    start = values.filter((pl.col("age") == FIRST) & (pl.col("season") <= SEASONS[-1] - (LAST - FIRST)))
    end = values.filter(pl.col("age") == LAST)["player_id"].unique()
    return 1 - float(start["player_id"].is_in(end.to_list()).mean() or 0)


def chances(leaving: Leaving, value: np.ndarray, minutes: np.ndarray, shift: float, unseen: bool) -> np.ndarray:
    """Each player's chance of leaving after each age but the last; ``unseen`` uses the next season's value."""
    age = np.broadcast_to(np.arange(FIRST, LAST, dtype=float), value[:, :-1].shape)
    return leaving.chance(value[:, 1:] if unseen else value[:, :-1], minutes[:, :-1], age, shift)


def matching_shift(leaving: Leaving, value: np.ndarray, minutes: np.ndarray, share: float, unseen: bool) -> float:
    """The constant that makes the expected share gone by 34 equal the real one."""
    low, high = -10.0, 10.0
    for _ in range(60):
        mid = (low + high) / 2
        gone = 1 - np.prod(1 - chances(leaving, value, minutes, mid, unseen), axis=1).mean()
        low, high = (mid, high) if gone < share else (low, mid)
    return (low + high) / 2


def chained(value: np.ndarray, minutes: np.ndarray, weighted: bool) -> np.ndarray:
    """Average change between neighboring ages, added up from the first age: today's curve before its rescaling."""
    change = value[:, 1:] - value[:, :-1]
    w = np.minimum(minutes[:, 1:], minutes[:, :-1]) if weighted else np.ones_like(change)
    w = np.where(np.isnan(change), 0.0, w)
    return np.concatenate([[0.0], np.cumsum((np.nan_to_num(change) * w).sum(axis=0) / w.sum(axis=0))])


def filled(
    value: np.ndarray, ages: np.ndarray, rng: np.random.Generator, slope: bool = False, fill: np.ndarray | None = None
) -> tuple[np.ndarray, np.ndarray]:
    """Average value at each age after filling in the gaps, and the covariance of those averages.

    A cubic in age plus a level (and with ``slope`` a slope) for each player, drawn by Gibbs sampling. Returns the
    curve averaged over the imputations and Rubin's total covariance. ``fill`` marks the gaps to fill; a gap it leaves
    out stays out of the averages.
    """
    n, t = value.shape
    a = (ages - ages.mean()) / (ages[-1] - ages[0]) * 2
    x = np.stack([np.ones(t), a, a**2, a**3], axis=1)
    z = x[:, :2] if slope else x[:, :1]
    q = z.shape[1]
    seen = ~np.isnan(value)
    fill = ~seen if fill is None else fill & ~seen
    y = np.where(seen, value, 0.0)
    xtx = np.linalg.inv(np.einsum("nt,ti,tj->ij", seen, x, x))
    ztz = np.einsum("nt,ti,tj->nij", seen, z, z)
    count = seen.sum()
    b, u = np.zeros(4), np.zeros((n, q))
    noise, spread = float(np.nanvar(value)) / 2, np.eye(q) * float(np.nanvar(value)) / 2
    curves, inside = [], []
    for step in range(BURN + THIN * IMPUTATIONS):
        r = np.where(seen, y - u @ z.T, 0.0)
        b = rng.multivariate_normal(xtx @ (r.sum(axis=0) @ x), noise * xtx)
        r = np.where(seen, y - x @ b, 0.0)
        cov = np.linalg.inv(np.linalg.inv(spread) + ztz / noise)
        mean = np.einsum("nij,nj->ni", cov, r @ z / noise)
        u = mean + np.einsum("nij,nj->ni", np.linalg.cholesky(cov), rng.standard_normal((n, q)))
        miss = np.where(seen, y - x @ b - u @ z.T, 0.0)
        noise = float((miss**2).sum() / rng.chisquare(count))
        # Inverse Wishart with q + 1 degrees of freedom and a small scale: next to nothing beside n players.
        scale = np.linalg.cholesky(np.linalg.inv(u.T @ u + np.eye(q) * 1e-3))
        g = scale @ rng.standard_normal((q, n + q + 1))
        spread = np.linalg.inv(g @ g.T)
        if step >= BURN and (step - BURN) % THIN == THIN - 1:
            full = np.where(fill, x @ b + u @ z.T + rng.normal(0, noise**0.5, (n, t)), np.where(seen, y, np.nan))
            curves.append(np.nanmean(full, axis=0))
            held = ~np.isnan(full)
            centered = np.where(held, full - curves[-1], 0.0)
            pairs = held.sum(axis=0)
            inside.append(centered.T @ centered / np.outer(pairs, pairs))
    c = np.array(curves)
    return c.mean(axis=0), np.mean(inside, axis=0) + (1 + 1 / len(c)) * np.cov(c.T)


def hidden_draw(
    value: np.ndarray, minutes: np.ndarray, chance: np.ndarray, rng: np.random.Generator
) -> dict[str, float]:
    """Resample the players, hide what comes after each one leaves, and score every curve against their own average."""
    pick = rng.integers(0, len(value), len(value))
    v, m = value[pick], minutes[pick]
    truth = v.mean(axis=0) - v[:, 0].mean()
    gone = np.cumsum(rng.random(chance.shape) < chance[pick], axis=1) > 0
    hide = np.concatenate([np.zeros((len(v), 1), dtype=bool), gone], axis=1)
    v, m = np.where(hide, np.nan, v), np.where(hide, np.nan, m)
    ages: np.ndarray = np.arange(FIRST, LAST + 1, dtype=float)
    level, slope = filled(v, ages, rng)[0], filled(v, ages, rng, slope=True)[0]
    left = np.nanmean(v, axis=0)
    curves = {
        "today": chained(v, m, weighted=True),
        "today, unweighted": chained(v, m, weighted=False),
        "filled in": level - level[0],
        "filled in, with a slope": slope - slope[0],
        "those still playing": left - left[0],
    }
    out = {k: float(np.sqrt(np.mean((c[1:] - truth[1:]) ** 2))) for k, c in curves.items()}
    out |= {f"{k}|at {LAST}": float(c[-1] - truth[-1]) for k, c in curves.items()}
    return out | {"gone": float(hide[:, -1].mean())}


def spread_of(x: np.ndarray) -> dict[str, Any]:
    """Average over the draws and the middle 95% of them."""
    return {"value": float(x.mean()), "range": [float(q) for q in np.quantile(x, [0.025, 0.975])]}


def hiding_test(values: pl.DataFrame, unseen: bool, draws: int = DRAWS) -> dict[str, Any]:
    """The test in ``PLAN.md``: every curve's miss over the draws, and the two differences the rule reads."""
    ages = np.arange(FIRST, LAST + 1)
    value, minutes = grid(values, ages)
    whole = ~np.isnan(value).any(axis=1)
    value, minutes = value[whole], minutes[whole]
    leaving, share = fit_leaving(values), share_gone(values)
    shift = matching_shift(leaving, value, minutes, share, unseen)
    chance = chances(leaving, value, minutes, shift, unseen)
    rng = np.random.default_rng(SEED)
    runs = pl.DataFrame([hidden_draw(value, minutes, chance, rng) for _ in range(draws)])
    names = [c for c in runs.columns if "|" not in c and c != "gone"]
    better = {n: spread_of((runs[n] - runs["filled in"]).to_numpy()) for n in ("today", "today, unweighted")}
    return {
        "players": int(whole.sum()),
        "share_gone": {"real": share, "drawn": float(runs["gone"].mean() or 0)},
        "leaving_model": dict(zip(["constant", "value", "log_minutes", "age", "age_squared"], leaving.coef.tolist())),
        "miss": {n: spread_of(runs[n].to_numpy()) for n in names},
        f"error_at_{LAST}": {n: spread_of(runs[f"{n}|at {LAST}"].to_numpy()) for n in names},
        "smaller_miss_than": better,
        "pass": all(b["range"][0] > 0 for b in better.values()),
    }


def reading(curve: np.ndarray) -> dict[str, float]:
    """Peak age and the loss from 27 to 34 of a curve on ``ALL_AGES``."""
    first = int(ALL_AGES[0])
    return {
        "peak_age": float(ALL_AGES[np.argmax(curve)]),
        "loss_27_to_34": float(curve[27 - first] - curve[34 - first]),
    }


def all_players(values: pl.DataFrame, resamples: int = DRAWS) -> dict[str, Any]:
    """Both curves on everyone. Seasons are filled in after a player's first counted one, never before it."""
    value, minutes = grid(values, ALL_AGES)
    rng = np.random.default_rng(SEED)
    entered = np.cumsum(~np.isnan(value), axis=1) > 0
    out: dict[str, Any] = {"players": len(value), "ages": ALL_AGES.tolist()}
    today = chained(value, minutes, weighted=True)
    picks = [rng.integers(0, len(value), len(value)) for _ in range(resamples)]
    again = [reading(chained(value[p], minutes[p], weighted=True)) for p in picks]
    out["today"] = {**reading(today), "curve": (today - today[7]).tolist()}
    out["today"]["ranges"] = {k: spread_of(np.array([r[k] for r in again]))["range"] for k in again[0]}
    for name, slope in (("filled in", False), ("filled in, with a slope", True)):
        curve, cov = filled(value, ALL_AGES.astype(float), rng, slope=slope, fill=entered)
        i, j = 7, 14
        half = 1.96 * float(cov[i, i] + cov[j, j] - 2 * cov[i, j]) ** 0.5
        r = reading(curve)
        out[name] = {**r, "curve": (curve - curve[7]).tolist()}
        out[name]["ranges"] = {"loss_27_to_34": [r["loss_27_to_34"] - half, r["loss_27_to_34"] + half]}
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--cache", type=Path, required=True, help="directory for the released files")
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    read = {s: load(s, args.cache) for s in SEASONS}
    values = season_values(pl.concat([d for d, _ in read.values()]))
    result = {
        "files": {ASSET.format(s): digest for s, (_, digest) in read.items()},
        "player_seasons": values.height,
        "hidden_seasons": hiding_test(values, unseen=False),
        "harder_case": hiding_test(values, unseen=True),
        "all_players": all_players(values),
    }
    (HERE / "result.json").write_text(json.dumps(result, indent=1) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in result.items() if k != "files"}, indent=1))


if __name__ == "__main__":
    main()
