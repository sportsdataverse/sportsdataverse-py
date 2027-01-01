"""The home edge in the college team ratings: measure it per 100 possessions and score the fix (``PLAN.md``).

    python -m tools.models.college_home_edge.edge measure --dir CACHE   # -> measured.json
    python -m tools.models.college_home_edge.edge score --dir CACHE     # -> scored.json (parts 1 to 3 of the rule)
    python -m tools.models.college_home_edge.edge ratings --dir CACHE   # -> ratings.json: how far each season's ratings move

``CACHE`` is the cache of ``rating_ideas.py`` (released schedules and boxes, about 400 MB once filled).
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import json
import warnings
from collections.abc import Iterator
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.errors import RatingsConvergenceWarning
from sportsdataverse.mbb import mbb_prediction_constants as pc
from tools.models.mbb_prediction import rating_ideas as ri

HERE = Path(__file__).resolve().parent
MEASURED, SCORED, RATINGS = (HERE / f"{n}.json" for n in ("measured", "scored", "ratings"))

LEAGUES = ri.LEAGUES
FIT = ri.FIT  # 2012 to 2020 and 2022
TESTED = ri.SCORED  # 2014 on: each from the seasons before it
DESCRIBED = (2021, 2023, 2024, 2025, 2026)
STEP = 2.0  # the second edge a season is walked at, above today's
RATED = {"mbb": tuple(range(2005, 2028)), "wbb": tuple(range(2009, 2027))}  # no women's 2027: see PLAN.md
MAX_UPPER, MAX_SEASON, MAX_MISS = 0.0005, 0.001, 0.02


@contextlib.contextmanager
def edge_set(lg: str, edge: float, *, walk: bool = False) -> Iterator[None]:
    """The league's rating edge set to ``edge``. ``walk`` sets ``hfa`` too, which ``rating_ideas``' own solver reads."""
    league = LEAGUES[lg]
    kept = pc.LEAGUE_CONSTANTS[league]
    change = {"home_edge": edge, "hfa": edge} if walk else {"home_edge": edge}
    pc.LEAGUE_CONSTANTS[league] = dataclasses.replace(kept, **change)
    try:
        yield
    finally:
        pc.LEAGUE_CONSTANTS[league] = kept


# --------------------------------------------------------------------------------------- measure
def season_edge(eff: pl.DataFrame) -> dict[str, float]:
    """Least squares of the home side's net efficiency on the two teams and a home indicator, one row per game."""
    g = eff.filter(pl.col("is_home") == True)  # noqa: E712
    ids = {t: i for i, t in enumerate(sorted({*g["team_id"], *g["opp_team_id"]}))}
    n = len(g)
    x = np.zeros((n, len(ids) + 1))
    row = np.arange(n)
    x[row, [ids[t] for t in g["team_id"]]] = 1.0
    x[row, [ids[t] for t in g["opp_team_id"]]] = -1.0
    x[:, -1] = (~g["neutral_site"]).cast(pl.Float64).to_numpy()
    y = (g["off_eff"] - g["def_eff"]).to_numpy()
    beta, _, rank, _ = np.linalg.lstsq(x, y, rcond=None)
    sigma2 = float(((y - x @ beta) ** 2).sum()) / (n - int(rank))
    # the indicator's own variance, with the teams projected out of it
    h = x[:, -1] - x[:, :-1] @ np.linalg.lstsq(x[:, :-1], x[:, -1], rcond=None)[0]
    poss = float(g["poss"].mean())
    return {
        "games": n,
        "home_games": int(x[:, -1].sum()),
        "edge": round(float(beta[-1]), 4),
        "se": round(float(np.sqrt(sigma2 / (h**2).sum())), 4),
        "possessions": round(poss, 2),
        "points_a_game": round(float(beta[-1]) * poss / 100.0, 3),
    }


def constant(by_season: dict[str, dict[str, float]], seasons: tuple[int, ...]) -> float:
    """The seasons' edges averaged by their games."""
    w = np.array([by_season[str(s)]["home_games"] for s in seasons], dtype=float)
    return float((w * np.array([by_season[str(s)]["edge"] for s in seasons])).sum() / w.sum())


def measure(cache: Path) -> dict[str, object]:
    out: dict[str, object] = {"fit_seasons": list(FIT)}
    for lg, league in LEAGUES.items():
        found = {str(s): season_edge(ri.load_season(lg, s, cache).eff) for s in sorted({*FIT, *DESCRIBED})}
        out[lg] = {
            "today": pc.get_constants(league).hfa,
            "constant": round(constant(found, FIT), 4),
            "by_season": found,
        }
    return out


# ----------------------------------------------------------------------------------------- score
def _balance(lg: str, season: int, cache: Path, games: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """(home games - road games) / games over each side's rated games before the date; 0 with none yet."""
    signed = pl.when("neutral_site").then(0).when("is_home").then(1).otherwise(-1).alias("v")
    so_far = (
        ri.load_season(lg, season, cache)
        .eff.select("team_id", "date", signed)
        .group_by("team_id", "date")
        .agg(pl.col("v").sum(), pl.len().alias("n"))
        .sort("team_id", "date")
        .with_columns(pl.col("v", "n").cum_sum().over("team_id"))
        .select("team_id", "date", (pl.col("v") / pl.col("n")).alias("balance"))
        .sort("date")
    )
    sched = ri.load_season(lg, season, cache).schedule.select("game_id", "home_team_id", "away_team_id")
    g = games.join(sched, on="game_id", how="left", validate="1:1").with_row_index("at").sort("date")
    sides = []
    for side in ("home_team_id", "away_team_id"):
        j = g.join_asof(
            so_far, on="date", by_left=side, by_right="team_id", strategy="backward", allow_exact_matches=False
        )
        sides.append(j.sort("at")["balance"].fill_null(0.0).to_numpy())
    return sides[0], sides[1]


def walk(lg: str, season: int, cache: Path) -> pl.DataFrame:
    """Every game with the rating gap before it at today's edge (``today``) and ``STEP`` above it (``more``)."""
    path = cache / f"edge_{lg}_{season}.parquet"
    if not path.exists():
        base = pc.get_constants(LEAGUES[lg]).rating_edge
        frames = []
        for edge in (base, base + STEP):
            with edge_set(lg, edge, walk=True):
                frames.append(ri.rate_season(lg, season, (), 1.0, cache))
        out = frames[0].join(
            frames[1].select("game_id", pl.col("today").alias("more")), on="game_id", how="left", validate="1:1"
        )
        assert out["more"].null_count() == 0
        home, away = _balance(lg, season, cache, out)
        out.with_columns(pl.Series("home_balance", home), pl.Series("away_balance", away)).write_parquet(path)
    return pl.read_parquet(path)


def at_edge(frame: pl.DataFrame, base: float, edge: float) -> pl.DataFrame:
    """``frame`` with ``fixed``: the gap at ``edge``, on the line between the two edges it was walked at."""
    return frame.with_columns((pl.col("today") + (pl.col("more") - pl.col("today")) * (edge - base) / STEP).alias("fixed"))


def slope(y: np.ndarray, x: np.ndarray, controls: list[np.ndarray], date: np.ndarray) -> dict[str, object]:
    """Least-squares slope of ``y`` on ``x`` with an intercept and ``controls``, and its range with dates clustered."""
    m = np.column_stack([x, np.ones(len(x)), *controls])
    beta = np.linalg.lstsq(m, y, rcond=None)[0]
    u = m * (y - m @ beta)[:, None]
    _, inv = np.unique(date, return_inverse=True)
    sums = np.column_stack([np.bincount(inv, weights=u[:, i]) for i in range(m.shape[1])])
    bread = np.linalg.inv(m.T @ m)
    g = len(sums)
    se = float(np.sqrt((bread @ (sums.T @ sums) @ bread)[0, 0] * g / (g - 1)))
    b = float(beta[0])
    return {"slope": round(b, 4), "se": round(se, 4), "range": [round(b - ri.Z95 * se, 4), round(b + ri.Z95 * se, 4)]}


def score(cache: Path) -> dict[str, object]:
    measured = json.loads(MEASURED.read_text())
    out: dict[str, object] = {"tested_seasons": list(TESTED)}
    for lg, league in LEAGUES.items():
        base = pc.get_constants(league).rating_edge
        frames = {s: walk(lg, s, cache) for s in FIT}
        margin, today, fixed, gap_t, gap_f = ([] for _ in range(5))
        used: dict[str, dict[str, float]] = {}
        balance, dates, seasons, loss = [], [], [], []
        for s in TESTED:
            before = tuple(x for x in FIT if x < s)
            edge = constant(measured[lg]["by_season"], before)
            past = ri.Games(pl.concat([at_edge(frames[x], base, edge) for x in before]), league)
            ratio = past.slope("fixed") / past.slope("today")
            g = ri.Games(at_edge(frames[s], base, edge), league)
            used[str(s)] = {"edge": round(edge, 4), "scale_ratio": round(ratio, 5)}
            a, b = g.expected("today"), g.expected("fixed", ratio)
            margin.append(g.margin), today.append(a), fixed.append(b)
            gap_t.append(g.gap("today")), gap_f.append(g.gap("fixed"))
            balance.append((g.frame["home_balance"] - g.frame["away_balance"]).to_numpy())
            dates.append(g.date), seasons.append(g.season), loss.append(g.loss(b) - g.loss(a))
        y, a, b, gt, gf, v, d, yr, dl = (
            np.concatenate(z) for z in (margin, today, fixed, gap_t, gap_f, balance, dates, seasons, loss)
        )
        mean, se = ri.by_date(dl, d)
        miss = np.abs(y - b) - np.abs(y - a)
        bias_today, bias_fixed = slope(y - a, v, [gt], d), slope(y - b, v, [gf], d)
        by_season = {str(s): round(float(dl[yr == s].mean()), 6) for s in TESTED}
        upper = mean + ri.Z95 * se
        rule = {
            "fault_there_today": bias_today["range"][1] < 0,  # type: ignore[index]
            "fault_gone": abs(bias_fixed["slope"]) < abs(bias_today["slope"])  # type: ignore[arg-type]
            and bias_fixed["range"][0] <= 0 <= bias_fixed["range"][1],  # type: ignore[index]
            "no_harm": upper <= MAX_UPPER and max(by_season.values()) <= MAX_SEASON and miss.mean() <= MAX_MISS,
        }
        out[lg] = {
            "games": len(y),
            "fitted": used,
            "bias_today": bias_today,
            "bias_fixed": bias_fixed,
            "log_loss_change": round(mean, 6),
            "range": [round(mean - ri.Z95 * se, 6), round(upper, 6)],
            "by_season": by_season,
            "margin_miss_change": round(float(miss.mean()), 5),
            "rule": {k: bool(x) for k, x in rule.items()},
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("stage", choices=("measure", "score"))
    ap.add_argument("--dir", type=Path, required=True)
    args = ap.parse_args()
    warnings.simplefilter("ignore", RatingsConvergenceWarning)
    target, run = {"measure": (MEASURED, measure), "score": (SCORED, score)}[args.stage]
    target.write_text(json.dumps(run(args.dir), indent=1) + "\n")
    print(target.read_text())


if __name__ == "__main__":
    main()
