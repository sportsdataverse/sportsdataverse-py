"""The home edge in the college team ratings: measure it per 100 possessions and score the fix (``PLAN.md``).

    python -m tools.models.college_home_edge.edge measure --dir CACHE   # -> measured.json
    python -m tools.models.college_home_edge.edge score --dir CACHE     # -> scored.json (parts 1 to 3 of the rule)
    python -m tools.models.college_home_edge.edge why --dir CACHE       # -> why.json: looks taken after the score
    python -m tools.models.college_home_edge.edge ratings --dir CACHE   # -> ratings.json: how far each season's ratings move
    python -m tools.models.college_home_edge.edge net                   # -> net.json: agreement with the real NET

``CACHE`` is the cache of ``rating_ideas.py`` (released schedules and boxes, about 400 MB once filled).
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import functools
import importlib
import json
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.errors import RatingsConvergenceWarning
from sportsdataverse.mbb import mbb_prediction_constants as pc
from sportsdataverse.mbb.mbb_college_season import season_inputs
from tools.models.mbb_prediction import rating_ideas as ri

HERE = Path(__file__).resolve().parent
MEASURED, SCORED, WHY, RATINGS, NET = (HERE / f"{n}.json" for n in ("measured", "scored", "why", "ratings", "net"))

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
    pc.LEAGUE_CONSTANTS[league] = dataclasses.replace(kept, home_edge=edge, hfa=edge if walk else kept.hfa)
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
    w = np.array([by_season[str(s)]["games"] for s in seasons], dtype=float)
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
    return frame.with_columns(
        (pl.col("today") + (pl.col("more") - pl.col("today")) * (edge - base) / STEP).alias("fixed")
    )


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
        used: dict[str, dict[str, float]] = {}
        parts: list[tuple[np.ndarray, ...]] = []
        for s in TESTED:
            before = tuple(x for x in FIT if x < s)
            edge = constant(measured[lg]["by_season"], before)
            past = ri.Games(pl.concat([at_edge(frames[x], base, edge) for x in before]), league)
            scales = {c: past.slope(c) for c in ("today", "fixed")}
            g = ri.Games(at_edge(frames[s], base, edge), league)
            used[str(s)] = {"edge": round(edge, 4), **{f"scale_{c}": round(v, 5) for c, v in scales.items()}}
            a, b = (g.expected(c, v / g.scale) for c, v in scales.items())
            balance = (g.frame["home_balance"] - g.frame["away_balance"]).to_numpy()
            gaps = (g.gap("today"), g.gap("fixed"))
            parts.append((g.margin, a, b, *gaps, balance, g.date, g.season, g.loss(b) - g.loss(a)))
        y, a, b, gt, gf, v, d, yr, dl = (np.concatenate(z) for z in zip(*parts, strict=True))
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


def line_check(lg: str, season: int, cache: Path) -> float:
    """Largest gap between a season walked at the constant itself and the same season read off the line."""
    edge = json.loads(MEASURED.read_text())[lg]["constant"]
    line = at_edge(walk(lg, season, cache), pc.get_constants(LEAGUES[lg]).rating_edge, edge)
    with edge_set(lg, edge, walk=True):
        own = ri.rate_season(lg, season, (), 1.0, cache).select("game_id", "today")
    j = line.select("game_id", "fixed").join(own, on="game_id", how="left", validate="1:1")
    return float((j["fixed"] - j["today"]).abs().max())


# ------------------------------------------------------------------------------------------- why
NO_PRIOR = "W0.001"  # rating_ideas' option for the prior's weight in games


def _with_counts(lg: str, season: int, cache: Path) -> pl.DataFrame:
    """:func:`walk` plus the same gaps without a prior and ``n``, the rated games of the team with fewer before the date."""
    path = cache / f"edge_why_{lg}_{season}.parquet"
    if not path.exists():
        base, edge = pc.get_constants(LEAGUES[lg]).rating_edge, json.loads(MEASURED.read_text())[lg]["constant"]
        out = walk(lg, season, cache)
        for name, e in (("bare_today", base), ("bare_fixed", edge)):
            with edge_set(lg, e, walk=True):
                bare = ri.rate_season(lg, season, (NO_PRIOR,), 1.0, cache)
            out = out.join(
                bare.select("game_id", pl.col(NO_PRIOR).alias(name)), on="game_id", how="left", validate="1:1"
            )
        data = ri.load_season(lg, season, cache)
        played = (
            data.eff.group_by("team_id", "date")
            .agg(pl.len().cast(pl.Int64).alias("n"))
            .sort("team_id", "date")
            .with_columns(pl.col("n").cum_sum().over("team_id"))
            .sort("date")
        )
        out = out.join(data.schedule.select("game_id", "home_team_id", "away_team_id"), on="game_id", how="left").sort(
            "date"
        )
        for side in ("home", "away"):
            out = out.join_asof(
                played.rename({"n": f"{side}_n"}), on="date", by_left=f"{side}_team_id", by_right="team_id",
                strategy="backward", allow_exact_matches=False,
            )  # fmt: skip
        out.with_columns(n=pl.min_horizontal(pl.col("home_n", "away_n").fill_null(0))).write_parquet(path)
    return pl.read_parquet(path)


def why(cache: Path) -> dict[str, object]:
    """Looks taken after :func:`score` failed: where the home-heavy teams beat their ratings, and the edge by kind of game.

    Both versions' scale and temperature are fitted on the same games they are read on, so this describes and doesn't test.
    """
    measured = json.loads(MEASURED.read_text())
    conf = pl.col("conference_competition")
    slices: dict[str, tuple[pl.Expr, str, str]] = {
        "all": (pl.lit(True), "today", "fixed"),
        "non-conference": (~conf, "today", "fixed"),
        "conference": (conf, "today", "fixed"),
        "conference, 15 games played": (conf & (pl.col("n") >= 15), "today", "fixed"),
        "no prior, 10 games played": (pl.col("n") >= 10, "bare_today", "bare_fixed"),
        "no prior, conference, 15 games played": (conf & (pl.col("n") >= 15), "bare_today", "bare_fixed"),
    }
    out: dict[str, object] = {}
    for lg, league in LEAGUES.items():
        edges: dict[str, object] = {}
        for name, value in (("conference", True), ("non-conference", False)):
            found = {}
            for s in FIT:
                data = ri.load_season(lg, s, cache)
                kind = data.schedule.select("game_id", conf.fill_null(False).alias("kind"))
                eff = data.eff.join(kind, on="game_id", how="left", validate="m:1").filter(pl.col("kind") == value)
                found[str(s)] = season_edge(eff)
            edges[name] = round(constant(found, FIT), 3)
        base, edge = pc.get_constants(league).rating_edge, measured[lg]["constant"]
        every = at_edge(pl.concat([_with_counts(lg, s, cache) for s in TESTED]), base, edge)
        looks: dict[str, object] = {}
        for name, (keep, a, b) in slices.items():
            x = every.filter(keep & pl.col(a).is_not_nan() & pl.col(b).is_not_nan())
            g = ri.Games(x, league)
            balance = (x["home_balance"] - x["away_balance"]).to_numpy()
            margins = [g.slope(c) * g.gap(c) + g.edge for c in (a, b)]
            bias = [slope(g.margin - m, balance, [g.gap(c)], g.date) for c, m in zip((a, b), margins, strict=True)]
            losses = [g.loss(m, ri._best_k(g, m)) for m in margins]
            mean, se = ri.by_date(losses[1] - losses[0], g.date)
            looks[name] = {
                "games": x.height,
                "bias_today": bias[0],
                "bias_fixed": bias[1],
                "log_loss_change": round(mean, 6),
                "se": round(se, 6),
            }
        out[lg] = {"edge_by_kind": edges, "line_check": round(line_check(lg, 2019, cache), 5), "looks": looks}
    return out


# --------------------------------------------------------------------------------------- ratings
@contextlib.contextmanager
def _loaded_once() -> Iterator[None]:
    """The released schedules and boxes read once each, for the many builds of :func:`ratings`."""
    engine = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")
    shipped = engine._league_loaders

    @functools.cache
    def pair(league: str) -> tuple[Callable[[list[int]], pl.DataFrame], ...]:
        kept = [functools.lru_cache(maxsize=3)(lambda key, load=load: load(list(key))) for load in shipped(league)]
        return tuple(lambda seasons, read=read: read(tuple(seasons)) for read in kept)

    setattr(engine, "_league_loaders", pair)
    try:
        yield
    finally:
        setattr(engine, "_league_loaders", shipped)


def _moved(old: pl.DataFrame, new: pl.DataFrame, col: str, rank: str, names: dict[str, str]) -> dict[str, object]:
    """How far the ranked teams move between two builds of one season."""
    j = (
        old.filter(pl.col(rank).is_not_null() & pl.col("team_id").is_in(list(names)))
        .select("team_id", pl.col(col).alias("old"))
        .join(new.select("team_id", pl.col(col).alias("new")), on="team_id", how="left", validate="1:1")
        .with_columns(
            (pl.col("new") - pl.col("old")).alias("change"),
            pl.col("old").rank("min", descending=True).alias("old_rank"),
            pl.col("new").rank("min", descending=True).alias("new_rank"),
        )
        .with_columns((pl.col("old_rank").cast(pl.Int64) - pl.col("new_rank").cast(pl.Int64)).alias("places"))
    )
    size = j["change"].abs()

    def swapped(top: int) -> int:
        return j.filter((pl.col("old_rank") <= top) & (pl.col("new_rank") > top)).height

    def teams(frame: pl.DataFrame) -> list[list[object]]:
        return [[names[t], round(c, 2), a, b] for t, c, a, b in frame.iter_rows()]

    shown = j.select("team_id", "change", "old_rank", "new_rank").sort("change", "team_id")
    return {
        "teams": j.height,
        "mean_size": round(float(size.mean()), 3),
        "largest": round(float(size.max()), 2),
        "mean_places": round(float(j["places"].abs().mean()), 2),
        "most_places": int(j["places"].abs().max()),
        "leave_top_25": swapped(25),
        "leave_top_68": swapped(68),
        "down_most": teams(shown.head(3)),
        "up_most": teams(shown.tail(3).reverse()),
    }


def ratings(cache: Path) -> dict[str, object]:
    """Every season's ratings built as they are published, at today's edge and at the measured constant."""
    from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings

    measured = json.loads(MEASURED.read_text())
    engine = importlib.import_module("sportsdataverse.mbb.mbb_team_ratings")
    out: dict[str, object] = {}
    with _loaded_once():
        for lg, league in LEAGUES.items():
            seasons: dict[str, object] = {}
            for s in RATED[lg]:
                sched = engine._league_loaders(league)[0]([s])
                d1 = set(ri.college_teams(ri.normalize_college_schedule(sched))["team_id"].to_list())
                sides = pl.concat(
                    sched.select(
                        pl.col(f"{x}_id").cast(pl.Int64).cast(pl.Utf8).alias("id"),
                        pl.col(f"{x}_location").alias("name"),
                    )
                    for x in ("home", "away")
                ).drop_nulls()
                names = {t: n for t, n in sides.iter_rows() if t in d1}
                old = mbb_team_ratings(s, league=league)
                with edge_set(lg, measured[lg]["constant"]):
                    new = mbb_team_ratings(s, league=league)
                old.write_parquet(cache / f"ratings_{lg}_{s}_today.parquet")
                new.write_parquet(cache / f"ratings_{lg}_{s}_fixed.parquet")
                seasons[str(s)] = {
                    "adj_em": _moved(old, new, "adj_em", "rank", names),
                    "adj_em_blend": _moved(old, new, "adj_em_blend", "rank_blend", names),
                }
                print(lg, s, json.dumps(seasons[str(s)]["adj_em"]), flush=True)  # type: ignore[index]
            out[lg] = seasons
    return out


def net(_: Path) -> dict[str, object]:
    """Spearman of the NET estimate with the real NET, as ``tests/mbb/test_mbb_college_season.py`` measures it."""
    fixtures = HERE.parents[2] / "tests" / "fixtures"
    season = fixtures / "bb_college_season"
    measured = json.loads(MEASURED.read_text())
    out: dict[str, object] = {}
    for lg, league in LEAGUES.items():
        first = (
            pl.read_parquet(season / f"{lg}_schedule_2024.parquet"),
            pl.read_parquet(fixtures / f"{lg}_prediction" / "team_box_2024.parquet"),
        )
        second = (
            pl.read_parquet(season / f"{lg}_schedule_2025.parquet"),
            pl.read_parquet(season / f"{lg}_team_box_2025.parquet"),
        )
        years: dict[str, object] = {}
        for year, (sched, box), prior in ((2024, first, None), (2025, second, first)):
            real = pl.read_parquet(season / f"{lg}_warrennolan_{year}.parquet").select("team_id", "net_rank")
            found = {}
            for name, change in (
                ("today", contextlib.nullcontext()),
                ("fixed", edge_set(lg, measured[lg]["constant"])),
            ):
                with change:
                    r = season_inputs(
                        sched, box, league=league, ineligible=None, prior_season=prior, net_method="blend"
                    ).resume
                r = r.join(real, on="team_id", how="inner", validate="1:1")
                found[name] = round(pc.spearman_corr(r["net_estimate_rank"].to_numpy(), r["net_rank"].to_numpy()), 5)
            years[str(year)] = found
        out[lg] = years
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    ap.add_argument("stage", choices=("measure", "score", "why", "ratings", "net"))
    ap.add_argument("--dir", type=Path, default=Path("rating_ideas_cache"))
    args = ap.parse_args()
    warnings.simplefilter("ignore", RatingsConvergenceWarning)
    stages: dict[str, tuple[Path, Callable[[Path], dict[str, object]]]] = {
        "measure": (MEASURED, measure),
        "score": (SCORED, score),
        "why": (WHY, why),
        "ratings": (RATINGS, ratings),
        "net": (NET, net),
    }
    target, run = stages[args.stage]
    target.write_text(json.dumps(run(args.dir), indent=1) + "\n")
    print(target.read_text())


if __name__ == "__main__":
    main()
