"""Fits and scores the four models of the injury and career-length study (rules: PLAN.md, result: RESULT.md).

Without ``--test`` only the fitting seasons are read, and the scores printed are from leaving a season out. With it the
test seasons are scored too, which the rules allow once.

Example:
    Fitting seasons only, then the scored run::

        python tools/models/injury_and_career_study/study.py --data <folder>
        python tools/models/injury_and_career_study/study.py --data <folder> --test --out result.json
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import polars as pl
from sklearn.linear_model import LogisticRegression

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from tools.models.injury_and_career_study.tables import career_rows, nfl_rows, return_rows, workload_rows  # noqa: E402

SEED = 20261226
RESAMPLES = 200
STRENGTHS = (0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0)
LIMIT_TENTH = 0.05
MISSED_FROM = [2, 3, 4, 6, 9, 13, 21, 36]


@dataclass
class Table:
    """Rows ready to fit: inputs, outcome, player, season block, and the group the baseline takes its rate from."""

    x: pl.DataFrame
    y: np.ndarray
    who: np.ndarray
    block: np.ndarray
    group: np.ndarray


def one_hot(d: pl.DataFrame, name: str, levels: list[str]) -> list[pl.Series]:
    """A 0/1 column for each level but the first."""
    return [(d[name].cast(pl.String) == level).cast(pl.Float64).alias(f"{name}={level}") for level in levels[1:]]


def missed_group(missed: pl.Expr) -> pl.Expr:
    """The number of the games-missed group: 0 for the first missed game, 8 for 36 and more."""
    return pl.sum_horizontal((missed >= start).cast(pl.Int64) for start in MISSED_FROM)


def age_terms(age: pl.Expr, center: float) -> list[pl.Expr]:
    """Age, its square and a flag for a missing birth date."""
    a = ((age - center) / 5).fill_null(0.0)
    return [a.alias("age"), (a * a).alias("age squared"), age.is_null().cast(pl.Float64).alias("age missing")]


# --- inputs ----------------------------------------------------------------------------------------------------------

KIND_LEVELS = [
    "soreness", "sprain", "strain", "surgery", "fracture", "bruise", "other", "illness", "tear", "recovery", "concussion",
]  # fmt: skip
PART_LEVELS = ["ankle_foot", "knee", "upper_leg", "lower_leg", "arm_hand", "back", "achilles", "other"]


def return_inputs(d: pl.DataFrame) -> pl.DataFrame:
    """Study A's inputs, from ``missed``, ``kind``, ``part``, ``idle``, ``wait``, ``age``, ``recent``, ``games_left``."""
    d = d.with_columns(
        group=missed_group(pl.col("missed")).cast(pl.String), days=pl.col("wait").clip(1, 4).cast(pl.String)
    )
    return pl.DataFrame(
        [
            *one_hot(d, "group", [str(k) for k in range(9)]),
            *one_hot(d, "kind", KIND_LEVELS),
            *one_hot(d, "part", PART_LEVELS),
            *one_hot(d, "days", ["1", "2", "3", "4"]),
        ]
    ).hstack(
        d.select(
            *age_terms(pl.col("age"), 26),
            idle=pl.col("idle").clip(1, 200).cast(pl.Float64).log(),
            recent=pl.col("recent") / 10,
            late=(pl.col("games_left") <= 15).cast(pl.Float64),
        )
    )


def table_a(d: pl.DataFrame) -> Table:
    d = d.filter(pl.col("y").is_not_null())
    group = d.select(missed_group(pl.col("missed"))).to_series().to_numpy()
    return Table(return_inputs(d), d["y"].to_numpy().astype(float), d["who"].to_numpy(), d["season"].to_numpy(), group)


HISTORY = ["age", "age squared", "age missing", "recent", "absences", "games missed", "back"]


def table_b(d: pl.DataFrame, before: bool) -> Table:
    """Study B's inputs, measured before the game in which he may get hurt, or (as first planned) with it."""
    if before:
        d = d.with_columns(
            recent=pl.col("recent_before"),
            minutes7=pl.col("minutes7_before"),
            week_before=pl.col("week_before_before"),
            games7=pl.col("games7_before"),
            next_day=pl.col("second_night"),
        )
    d = d.filter(pl.col("season") >= 2020, pl.col("recent") >= 15)
    x = d.select(
        *age_terms(pl.col("age"), 26),
        (pl.col("recent") / 10).alias("recent"),
        pl.col("absences").cast(pl.Float64).alias("absences"),
        pl.col("games_missed").cast(pl.Float64).log1p().alias("games missed"),
        pl.col("back10").alias("back"),
        (pl.col("minutes7") / 30).alias("minutes in 7 days"),
        ((pl.col("minutes7") - pl.col("week_before")) / 30).alias("minutes against his usual week"),
        pl.col("games7").alias("games in 7 days"),
        pl.col("next_day").cast(pl.Float64).alias("games on consecutive days"),
    )
    return Table(
        x, d["y"].to_numpy().astype(float), d["who"].to_numpy(), d["season"].to_numpy(), np.zeros(d.height, dtype=int)
    )


def table_c(d: pl.DataFrame) -> Table:
    group = d.select(pl.col("age").floor().clip(21, 38).fill_null(99)).to_series().to_numpy().astype(int)
    d = d.with_columns(
        so_far=pl.sum_horizontal(
            (pl.col("seasons_before") >= k).cast(pl.Int64) for k in (1, 2, 3, 5, 9)
        ).replace_strict(dict(enumerate(["0", "1", "2", "3-4", "5-8", "9+"])), return_dtype=pl.String)
    )
    x = pl.DataFrame(one_hot(d, "so_far", ["0", "1", "2", "3-4", "5-8", "9+"])).hstack(
        d.select(
            *age_terms(pl.col("age"), 26),
            ((pl.col("age") - 32).clip(0, None) / 5).fill_null(0.0).alias("years past 32"),
            pl.col("early").cast(pl.Float64).alias("began by 1997"),
            pl.col("share").clip(0, 1).alias("share of games"),
            (pl.col("minutes") / 10).alias("minutes"),
            pl.col("returning").cast(pl.Float64).alias("played the season before"),
            (pl.col("minutes_change") / 10).alias("change in minutes"),
            (pl.col("points_change") / 5).alias("change in points"),
        )
    )
    block = (d["season"].to_numpy() - 1997) // 4
    return Table(x, d["y"].to_numpy().astype(float), d["who"].to_numpy(), block, group)


def table_d(d: pl.DataFrame) -> Table:
    status = ["questionable", "none", "doubtful", "out"]
    practice = ["limited", "full", "none", "unknown"]
    d = d.with_columns(both=pl.format("{}/{}", "status", "practice"))
    pairs = ["-"] + [f"{s}/{p}" for s in status[1:] for p in practice[1:]]
    x = pl.DataFrame(
        [
            *one_hot(d, "status", status),
            *one_hot(d, "practice", practice),
            *one_hot(d, "both", pairs),
            *one_hot(d, "position", ["WR", "QB", "RB", "TE", "OL", "DL", "LB", "DB", "ST", "other"]),
            *one_hot(d, "part", PART_LEVELS),
        ]
    ).hstack(d.select(pl.col("rest", "concussion", "illness", "inactive_before").cast(pl.Float64)))
    group = np.array([status.index(s) for s in d["status"]])
    return Table(x, d["y"].to_numpy().astype(float), d["who"].to_numpy(), d["season"].to_numpy(), group)


# --- fitting and scoring ---------------------------------------------------------------------------------------------


@dataclass
class Fit:
    """A fitted penalized logistic regression on standardized inputs."""

    names: list[str]
    mean: np.ndarray
    sd: np.ndarray
    model: LogisticRegression

    def chance(self, x: pl.DataFrame) -> np.ndarray:
        """Predicted chance for each row."""
        return self.model.predict_proba((x.select(self.names).to_numpy() - self.mean) / self.sd)[:, 1]


def fit(x: pl.DataFrame, y: np.ndarray, strength: float) -> Fit:
    """Fit on every row; ``strength`` is scikit-learn's ``C`` (smaller is a heavier penalty)."""
    values = x.to_numpy()
    mean, sd = values.mean(axis=0), values.std(axis=0)
    sd = np.where(sd > 0, sd, 1.0)
    return Fit(x.columns, mean, sd, LogisticRegression(C=strength, max_iter=2000).fit((values - mean) / sd, y))


def loss(p: np.ndarray, y: np.ndarray) -> np.ndarray:
    """Log loss of each row."""
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return -(y * np.log(p) + (1 - y) * np.log(1 - p))


def rates(group: np.ndarray, y: np.ndarray) -> Callable[[np.ndarray], np.ndarray]:
    """The baseline: each group's rate, with the overall rate for a group never seen."""
    table = {g: (y[group == g].sum() + y.mean()) / ((group == g).sum() + 1) for g in np.unique(group)}
    return lambda other: np.array([table.get(g, y.mean()) for g in other])


def choose(t: Table, names: list[str]) -> tuple[float, dict[float, float], np.ndarray]:
    """The penalty with the lowest log loss when each block is left out in turn, and its left-out chances."""
    x = t.x.select(names)
    scores, left_out = {}, {}
    for strength in STRENGTHS:
        p = np.empty(len(t.y))
        for block in np.unique(t.block):
            out = t.block == block
            p[out] = fit(x.filter(~out), t.y[~out], strength).chance(x.filter(out))
        scores[strength], left_out[strength] = float(loss(p, t.y).mean()), p
    best = min(scores, key=scores.__getitem__)
    return best, scores, left_out[best]


def baseline_left_out(t: Table) -> np.ndarray:
    """The baseline's chances with each block left out."""
    p = np.empty(len(t.y))
    for block in np.unique(t.block):
        out = t.block == block
        p[out] = rates(t.group[~out], t.y[~out])(t.group[out])
    return p


def compare(new: np.ndarray, old: np.ndarray, who: np.ndarray) -> dict[str, float | bool]:
    """Mean of ``new - old`` over rows, its standard error with players resampled whole, and whether it passes."""
    gap = new - old
    _, player = np.unique(who, return_inverse=True)
    total, rows = np.bincount(player, gap), np.bincount(player).astype(float)
    rng = np.random.default_rng(SEED)
    draws = rng.multinomial(len(rows), np.full(len(rows), 1 / len(rows)), size=RESAMPLES)
    se = float(((draws @ total) / (draws @ rows)).std(ddof=1))
    mean = float(gap.mean())
    return {
        "new": float(new.mean()),
        "old": float(old.mean()),
        "difference": mean,
        "se": se,
        "passes": mean + 2 * se <= 0,
    }


def tenths(p: np.ndarray, y: np.ndarray) -> list[dict[str, float]]:
    """Predicted and seen rate in each tenth of the predicted chances; tied chances stay together."""
    order = np.sort(p)
    place = np.searchsorted(order, p, side="left") * 10 // len(p)
    return [
        {
            "rows": int((place == k).sum()),
            "predicted": float(p[place == k].mean()),
            "seen": float(y[place == k].mean()),
        }
        for k in np.unique(place)
    ]


def worst_tenth(table: list[dict[str, float]]) -> float:
    return max(abs(t["predicted"] - t["seen"]) for t in table)


def score(
    fitting: Table, testing: Table | None, names: list[str] | None = None, against: list[str] | None = None
) -> tuple[dict, Fit]:
    """Fit a model and compare it with the baseline rates, or with a smaller model when ``against`` names its inputs."""
    names = names or fitting.x.columns
    strength, tried, left = choose(fitting, names)
    model = fit(fitting.x.select(names), fitting.y, strength)
    if against:
        smaller, _, old_left = choose(fitting, against)
        old = fit(fitting.x.select(against), fitting.y, smaller).chance
    else:
        old_left = baseline_left_out(fitting)
    out = {
        "fitting_rows": len(fitting.y),
        "fitting_rate": float(fitting.y.mean()),
        "strength": strength,
        "left_out_loss": tried,
        "left_out": compare(loss(left, fitting.y), loss(old_left, fitting.y), fitting.who),
        "left_out_worst_tenth": worst_tenth(tenths(left, fitting.y)),
        "effects": dict(zip(names, map(float, model.model.coef_[0]), strict=True)),
    }
    if testing is not None:
        p = model.chance(testing.x)
        before = old(testing.x) if against else rates(fitting.group, fitting.y)(testing.group)
        table = tenths(p, testing.y)
        out["test"] = {
            "rows": len(testing.y),
            "players": len(np.unique(testing.who)),
            "rate": float(testing.y.mean()),
            "log_loss": compare(loss(p, testing.y), loss(before, testing.y), testing.who),
            "brier": compare((p - testing.y) ** 2, (before - testing.y) ** 2, testing.who),
            "tenths": table,
            "worst_tenth": worst_tenth(table),
            "tenths_pass": worst_tenth(table) <= LIMIT_TENTH,
        }
    return out, model


def back_in_five(d: pl.DataFrame, model: Fit, fitting: Table) -> dict:
    """Study A at the first missed game: the chance of playing in one of the next five, the row model run forward."""
    d = d.filter(
        pl.col("missed") == 1, pl.col("next_dates").list.get(4).is_not_null(), pl.col("back_in_five").is_not_null()
    )
    rate = rates(fitting.group, fitting.y)
    away, away_before = np.ones(d.height), np.ones(d.height)
    for k in range(5):
        today = pl.col("date") if k == 0 else pl.col("next_dates").list.get(k - 1)
        step = d.with_columns(
            missed=pl.lit(k + 1),
            idle=(today - pl.col("last_played")).dt.total_days(),
            wait=(pl.col("next_dates").list.get(k) - today).dt.total_days(),
            games_left=pl.col("games_left") - k,
        )
        away *= 1 - model.chance(return_inputs(step))
        away_before *= 1 - rate(step.select(missed_group(pl.col("missed"))).to_series().to_numpy())
    y = d["back_in_five"].to_numpy().astype(float)
    p, before = 1 - away, 1 - away_before
    return {
        "absences": d.height,
        "rate": float(y.mean()),
        "brier": compare((p - y) ** 2, (before - y) ** 2, d["who"].to_numpy()),
        "tenths": tenths(p, y),
    }


def smallest_effect(rows: int, rate: float) -> float:
    """The odds ratio for one standard deviation that had about an 80% chance of passing the rule on ``rows`` rows.

    A true effect of ``b`` log odds for each standard deviation lowers the log loss by about ``v * b**2 / 2`` a row,
    with a standard error of ``b * sqrt(v / rows)``, where ``v = rate * (1 - rate)``. The rule needs 2 standard errors,
    and 2.8 gives the 80%. Rows are taken as independent, so the true figure is a little larger.
    """
    return float(np.exp(2 * 2.8 / np.sqrt(rows * rate * (1 - rate))))


def run(folder: Path, test: bool) -> dict:
    """All four studies."""
    out: dict[str, dict] = {}

    a = return_rows(folder, range(2019, 2024))
    fitting = table_a(a)
    late = return_rows(folder, range(2024, 2027)) if test else None
    out["a_return"], model = score(fitting, table_a(late) if late is not None else None)
    out["a_return"]["back_in_five_fitting"] = back_in_five(a, model, fitting)
    if late is not None:
        out["a_return"]["back_in_five_test"] = back_in_five(late, model, fitting)

    # The history columns look back a year, so the tables are built from 2019 and split afterwards.
    b = workload_rows(folder, range(2019, 2027 if test else 2024))
    for name, before in (("b", True), ("b_as_first_planned", False)):
        fitting = table_b(b.filter(pl.col("season") <= 2023), before)
        testing = table_b(b.filter(pl.col("season") >= 2024), before) if test else None
        history, _ = score(fitting, testing, HISTORY)
        load, _ = score(fitting, testing, against=HISTORY)
        scored = testing or fitting
        load["smallest_odds_ratio_it_could_show"] = smallest_effect(len(scored.y), float(scored.y.mean()))
        out[f"{name}_history"], out[f"{name}_load"] = history, load

    # Rows up to 2012 only look at who played in 2013 and 2014, never at the inputs of those seasons.
    c = career_rows(folder)
    out["c_career"], _ = score(
        table_c(c.filter(pl.col("season") <= 2012)), table_c(c.filter(pl.col("season") >= 2013)) if test else None
    )

    out["d_nfl"], _ = score(
        table_d(nfl_rows(folder, range(2019, 2023))), table_d(nfl_rows(folder, range(2023, 2026))) if test else None
    )
    return out


def returns_by_injury(folder: Path) -> pl.DataFrame:
    """Plain counts over every season: absences by the injury first listed, and the share back within five team games."""
    # With fewer than five games left, only the quick returns would be known.
    whole = (pl.col("missed") == 1) & (pl.col("games_left") >= 5) & pl.col("back_in_five").is_not_null()
    first = return_rows(folder, range(2019, 2027)).filter(whole)
    counts = first.group_by("kind").agg(absences=pl.len(), back_in_five=pl.col("back_in_five").mean().round(3))
    return counts.sort("back_in_five", "kind", descending=[True, False])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data", type=Path, required=True, help="folder with the downloaded files")
    parser.add_argument("--test", action="store_true", help="score the test seasons (allowed once)")
    parser.add_argument("--out", type=Path, help="where to write the result as JSON")
    parser.add_argument("--by-injury", type=Path, help="write the plain counts by injury here as CSV, and stop")
    args = parser.parse_args()
    if args.by_injury:
        returns_by_injury(args.data).write_csv(args.by_injury)
        return
    result = run(args.data, args.test)
    text = json.dumps(result, indent=1)
    if args.out:
        args.out.write_text(text + "\n")
    else:
        print(text)


if __name__ == "__main__":
    main()
