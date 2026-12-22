"""Is a basketball player metric's split-half reliability wrong when the model is fitted once per season?

A metric that carries a player's own fitted term, scored on halves of the season it was fitted on, shares
that term's estimation error between the halves, so its reliability comes out wrong (Guan, Zhou and Wang
2026, arXiv 2612.33974). This tool computes each metric twice on the same halves:

* ``once`` -- whatever the season-level fit supplies is held fixed and only the games are split;
* ``refit`` -- everything estimated from the games is estimated again inside each half.

and reports the change in Pearson r with a range from resampling players. Nothing here is a shipped model:
every rating comes from the package's own fitting functions, and nothing is written outside ``--out`` and the
results folder.

============  =====================================  ==============================================
metric        ``once``                               ``refit``
============  =====================================  ==============================================
``rapm``      season rating + the half's mean        RAPM per half (what ``reliability()`` and
              residual while on court (NOT how we     ``split_half_se_check`` already do)
              measure it: it sizes the trap)
``adj_rapm``  last season's SPM prior in both halves the prior comes from the same half of last season
``reml_rapm`` the season's box prior in both halves  the half's own box prior features
``spm``       season coefficients, the half's box     coefficients fitted in the half
``factor``    season points per shot                 the half's points per shot
``shooter``   one season league table                the half's league table
``war``       season rating x the half's possessions the half's rating x the half's possessions
``net_on``    on-court net rating: no model, so both columns are the same number (the control)
============  =====================================  ==============================================

Usage::

    python tools/check_refit_reliability.py run --league nba --seasons 2019 --data <folder of sibling repos>
    python tools/check_refit_reliability.py run --league nba --seasons 2025 2026 --data <...> --score
    python tools/check_refit_reliability.py report --write

``--score`` is needed for the two test seasons (2025 and 2026) and refuses a league already scored.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import numpy as np
import polars as pl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tools"))

from fit_rate_gates import fit_m  # noqa: E402

from sportsdataverse._common.rate_gates import ON_OFF_MIN_N  # noqa: E402

RESULTS = ROOT / "tests" / "fixtures" / "bb_refit_reliability"
TEST_SEASONS = (2025, 2026)
#: Smallest change in r, and the share of the published on-court minimum a player needs in each half.
MOVED = 0.05
HALF_SHARE = 0.5
MIN_SHOTS = 50
N_BOOT = 1000
N_WAR_BOOT = 300
Z90 = 1.6448536
SEEDS = (1, 2, 3, 4, 5)
SEED = 20261222
LEAGUE_ID = {"nba": "00", "wnba": "10"}
OFF = [f"off_player_{i}" for i in range(1, 6)]
DEF = [f"def_player_{i}" for i in range(1, 6)]
#: League -> (first season of the era, name), from the breaks in the data (see the README).
ERAS: dict[str, list[tuple[int, str]]] = {
    "nba": [(1997, "1997-2015 quarter-box lineups"), (2016, "2016-2026 rotation lineups")],
    "wnba": [(1997, "1997-2005"), (2006, "2006-2026")],
    "mbb": [(2011, "2011-2015"), (2016, "2016-2019"), (2020, "2020-2026")],
    "wbb": [(2011, "2011-2015"), (2016, "2016-2019"), (2020, "2020-2026")],
}
KEYS = ["league", "provider", "season", "split", "metric", "part"]


def era(league: str, season: int) -> str:
    """The era a season belongs to."""
    return [name for first, name in ERAS[league] if season >= first][-1]


def alternate(games: list[Any], seed: int | None = None) -> dict[Any, int]:
    """Game -> half (0 or 1): every other game in the order given, or a random equal cut under ``seed``."""
    if len(set(games)) != len(games):
        raise ValueError("a game appears twice: it would sit in both halves")
    order = list(games)
    if seed is not None:
        np.random.default_rng(seed).shuffle(order)
    return {g: i % 2 for i, g in enumerate(order)}


def _long(metric: str, part: str, frames: dict[str, pl.DataFrame]) -> pl.DataFrame:
    """``player_id, metric, part, once_0, once_1, refit_0, refit_1`` from four ``player_id, v`` frames.

    A player needs all four values: once and refit are always compared on the same players.
    """
    out = None
    for name in ("once_0", "once_1", "refit_0", "refit_1"):
        f = frames[name].select(pl.col("player_id").cast(pl.Utf8), pl.col("v").cast(pl.Float64).alias(name))
        f = f.filter(pl.col(name).is_finite())
        out = f if out is None else out.join(f, on="player_id", how="inner", validate="1:1")
    assert out is not None
    return out.with_columns(pl.lit(metric).alias("metric"), pl.lit(part).alias("part"))


# --------------------------------------------------------------------------------------- the pro leagues


@dataclass
class Fit:
    """One plain RAPM fit: the design it came from and its per-100 ratings."""

    X: Any
    y: np.ndarray
    pids: list[int]
    coef: np.ndarray
    intercept: float

    @property
    def resid(self) -> np.ndarray:
        return self.y - self.X @ self.coef - self.intercept

    def ratings(self) -> pl.DataFrame:
        P = len(self.pids)
        o, d = 100 * self.coef[:P], -100 * self.coef[P:]
        return pl.DataFrame({"player_id": pl.Series(self.pids, dtype=pl.Int64), "o_rapm": o, "d_rapm": d})


def fit_rapm(poss: pl.DataFrame, league_id: str, y: np.ndarray | None = None) -> Fit:
    """Plain RAPM at the league's fixed penalty, as ``nba_rapm`` fits it; ``y`` replaces the points."""
    from sportsdataverse.nba.nba_rapm import build_rapm_design, rapm_penalty, ridge_rapm_coef

    X, pts, pids = build_rapm_design(poss)
    y = pts if y is None else y
    coef = ridge_rapm_coef(X, y, rapm_penalty(league_id=league_id))
    return Fit(X, y, pids, coef, float(y.mean() - np.asarray(X.mean(axis=0)).ravel() @ coef))


def once_rapm(full: Fit, rows: np.ndarray) -> pl.DataFrame:
    """Season rating plus the mean residual of the possessions in ``rows`` he was on the floor for (per 100)."""
    P = len(full.pids)
    X, r = full.X[rows], full.resid[rows]
    n = np.asarray(X.sum(axis=0)).ravel()
    with np.errstate(divide="ignore", invalid="ignore"):
        add = 100 * np.asarray(X.T @ r).ravel() / n
    base = full.ratings()
    return base.with_columns(pl.col("o_rapm") + add[:P], pl.col("d_rapm") - add[P:])


def on_court(fit: Fit) -> pl.DataFrame:
    """Possessions on each side and the raw on-court net rating (points for minus against per 100)."""
    P = len(fit.pids)
    n = np.asarray(fit.X.sum(axis=0)).ravel()
    pts = np.asarray(fit.X.T @ fit.y).ravel()
    with np.errstate(divide="ignore", invalid="ignore"):
        rate = 100 * pts / n
    return pl.DataFrame(
        {
            "player_id": pl.Series(fit.pids, dtype=pl.Int64),
            "n_o": n[:P],
            "n_d": n[P:],
            "v": rate[:P] - rate[P:],
        }
    )


def _factors(fit: Fit, poss: pl.DataFrame, v: float, league_id: str) -> pl.DataFrame:
    """The ten four-factor components at points per shot ``v``, on ``fit``'s design (as ``factor_rapm``)."""
    from sportsdataverse._common.factor_rapm import FACTORS, factor_targets
    from sportsdataverse.nba.nba_rapm import rapm_penalty, ridge_rapm_coef

    parts = factor_targets(poss, v).select(FACTORS)
    c = ridge_rapm_coef(fit.X, parts.to_numpy(), rapm_penalty(league_id=league_id))
    P = len(fit.pids)
    cols = {f"o_{f}": 100 * c[:P, k] for k, f in enumerate(FACTORS)}
    cols |= {f"d_{f}": -100 * c[P:, k] for k, f in enumerate(FACTORS)}
    return pl.DataFrame({"player_id": pl.Series(fit.pids, dtype=pl.Int64), **cols})


def pts_per_shot(poss: pl.DataFrame) -> float:
    """Field-goal points per attempt, the ``v`` of the four-factor split."""
    a = poss.select((2 * pl.col("fg2m") + 3 * pl.col("fg3m")).sum(), (pl.col("fg2a") + pl.col("fg3a")).sum().alias("a"))
    return a[0, 0] / a[0, 1]


@dataclass
class ProData:
    """One pro season: possessions, box logs, player facts, all regular season."""

    league: str
    season: int
    poss: pl.DataFrame
    players: pl.DataFrame
    teams: pl.DataFrame
    bio: pl.DataFrame

    @property
    def games(self) -> list[str]:
        return self.poss.select("game_id", "game_date").unique().sort("game_date", "game_id")["game_id"].to_list()


def _pro_root(data: Path, league: str) -> Path:
    repo = "hoopR-dev/hoopR-nba-stats-data" if league == "nba" else "wehoop-dev/wehoop-wnba-stats-data"
    return data / repo / f"{league}_stats"


def _regular(df: pl.DataFrame) -> pl.DataFrame:
    """Regular-season games (third character of the ten-digit id), ``game_id`` as String."""
    df = df.with_columns(pl.col("game_id").cast(pl.Utf8).str.zfill(10))
    return df.filter(pl.col("game_id").str.slice(2, 1) == "2")


def load_pro(data: Path, league: str, season: int, possessions: Path | None = None) -> ProData:
    """Read one season from the files on disk (``possessions`` swaps in another producer's file)."""
    root = _pro_root(data, league)
    logs, teams, bio = _store(data, league, season)
    logs = logs.unique(["game_id", "player_id"], keep="first", maintain_order=True)
    dates = logs.select("game_id", pl.col("game_date").cast(pl.Utf8).str.slice(0, 10)).unique("game_id")
    src = possessions or root / f"possessions/parquet/{league}_possessions_{season}.parquet"
    poss = _regular(pl.read_parquet(src)).drop_nulls(["points", *OFF, *DEF])
    poss = poss.drop([c for c in ("game_date",) if c in poss.columns])
    poss = poss.join(dates, on="game_id", how="left", maintain_order="left", validate="m:1")
    if poss["game_date"].null_count():
        # a game missing from the logs keeps its place by id, which runs in schedule order
        poss = poss.sort("game_id", maintain_order=True)
        poss = poss.with_columns(pl.col("game_date").fill_null(strategy="forward").fill_null(strategy="backward"))
    return ProData(league, season, poss, logs, teams, bio)


def _store(data: Path, league: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Player logs, team logs and player facts from the raw store, as each league's impact build reads them.

    The WNBA build repairs its team logs (``_repair_team_logs`` in wehoop-wnba-stats-data): team minutes are the
    sum of the players' (the column is garbage before 2005), team turnovers the larger of the column and that
    sum. It also fills an age missing from the season with the latest of the three before it plus the gap.
    """
    from sportsdataverse.nba.nba_player_positions import _position_to_num
    from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame

    repo = "hoopR-dev/hoopR-nba-stats-raw/nba" if league == "nba" else "wehoop-dev/wehoop-wnba-stats-raw/wnba"
    raw = str(data / f"{repo}_stats/json")

    def read(endpoint: str, year: int, variant: str | None) -> pl.DataFrame | None:
        return nba_raw_store_season_frame(endpoint, year, variant, raw_store_dir=raw)

    logs, teams = (read("leaguegamelog", season, v) for v in ("regular-season_p", "regular-season"))
    idx = read("playerindex", season, None)
    if logs is None or teams is None or idx is None:
        raise FileNotFoundError(f"{season} is not in the raw store {raw}")
    logs, teams = (_regular(x.with_columns(pl.col("team_id").cast(pl.Int64))) for x in (logs, teams))
    logs = logs.with_columns(pl.col("player_id").cast(pl.Int64))
    if league == "wnba":
        number = [pl.col(c).cast(pl.Float64, strict=False) for c in ("min", "tov")]
        sums = logs.group_by("game_id", "team_id").agg(number[0].sum().alias("_m"), number[1].sum().alias("_t"))
        teams = teams.join(sums, on=["game_id", "team_id"], how="left", validate="1:1").with_columns(
            pl.col("_m").fill_null(0.0).alias("min"),
            pl.max_horizontal(number[1].fill_null(0.0), pl.col("_t").fill_null(0.0)).alias("tov"),
        )
        teams = teams.drop("_m", "_t")
    ages = []
    for k in range(4 if league == "wnba" else 1):
        a = read("leaguedashplayerbiostats", season - k, "regular-season_totals")
        if a is not None and a.height:
            age = (pl.col("age").cast(pl.Float64) + k).alias("age")
            ages.append(a.select(pl.col("player_id").cast(pl.Int64), age, pl.lit(k).alias("k")).drop_nulls("age"))
    old = pl.concat(ages).sort("k", maintain_order=True).unique("player_id", keep="first").drop("k")
    pid = "person_id" if "person_id" in idx.columns else "player_id"
    facts = idx.select(
        pl.col(pid).cast(pl.Int64).alias("player_id"),
        _inches(pl.col("height")).alias("height_in"),
        pl.col("position").map_elements(_position_to_num, return_dtype=pl.Float64).alias("position_num"),
    ).unique("player_id", keep="first", maintain_order=True)
    return logs, teams, facts.join(old, on="player_id", how="full", coalesce=True)


def _inches(h: pl.Expr) -> pl.Expr:
    """``6-7`` as 79 inches."""
    return 12 * h.str.extract(r"^(\d+)-", 1).cast(pl.Float64) + h.str.extract(r"-(\d+)$", 1).cast(pl.Float64)


def _prior_means(d: ProData, games: list[str] | None, poss: pl.DataFrame, model: Any) -> dict[int, tuple[float, float]]:
    """The box prior's ``(o, d)`` per player on the box lines of ``games``, padded as the league's producer pads."""
    from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_PAD_POSS, apply_box_prior, box_prior_features
    from sportsdataverse.wnba.wnba_current_impact import WNBA_BOX_PRIOR_PAD_POSS

    pad = BOX_PRIOR_PAD_POSS if d.league == "nba" else WNBA_BOX_PRIOR_PAD_POSS
    f = apply_box_prior(box_prior_features(d.players, d.teams, poss, d.bio, game_ids=games, pad_poss=pad), model)
    return {r[0]: (r[1], r[2]) for r in f.select("player_id", "o_prior", "d_prior").iter_rows()}


def _spm(d: ProData, games: list[str] | None, target: pl.DataFrame, coef: Any = None) -> tuple[pl.DataFrame, Any]:
    from sportsdataverse.nba.nba_box_logs import box_features
    from sportsdataverse.nba.nba_spm import nba_spm, train_spm

    bf = box_features(d.players, d.teams, game_ids=games)
    coef = train_spm(bf, target.select("player_id", "o_rapm", "d_rapm")) if coef is None else coef
    out = nba_spm(bf, coef)
    assert isinstance(out, pl.DataFrame)
    return out, coef


def prior_spm(d: ProData, seed: int | None) -> list[pl.DataFrame]:
    """``[season, half 0, half 1]`` SPM of a season: the priors of the season after it."""
    lid, half = LEAGUE_ID[d.league], alternate(d.games, seed)
    out = [_spm(d, None, fit_rapm(d.poss, lid).ratings())[0]]
    for h in (0, 1):
        games = [g for g, k in half.items() if k == h]
        part = d.poss.filter(pl.col("game_id").is_in(games))
        out.append(_spm(d, games, fit_rapm(part, lid).ratings())[0])
    return out


def _as_prior(spm: pl.DataFrame) -> dict[int, tuple[float, float]]:
    return {r[0]: (r[1], r[2]) for r in spm.select("player_id", "ospm", "dspm").iter_rows()}


def _box_model(data: Path, league: str, season: int) -> Any:
    from sportsdataverse.nba.nba_box_prior import BoxPriorModel

    path = _pro_root(data, league).parent / "models/box_prior_v2.json"
    rows = json.loads(path.read_text(encoding="utf-8"))["models"]
    r = next((x for x in rows if int(x["season"]) == season), None)
    if r is None:
        return None
    arrays = {k: np.asarray(r[k]) for k in ("o_coef", "o_intercept", "d_coef", "d_intercept")}
    return BoxPriorModel(
        feature_names=r["feature_names"], season=season, train_seasons=[int(s) for s in r["train_seasons"]], **arrays
    )


def _war_halves(d: ProData, parts: list[pl.DataFrame], ratings: list[pl.DataFrame], boot: bool) -> list[pl.DataFrame]:
    """WAR per half from ``ratings[h]`` (``player_id, v``) and the half's own possessions and team margins.

    WAR adds up over games, and splitting the league's games leaves a team with, say, 45 in one half and 37 in
    the other. The interval holds a team's number of games fixed, so each half is scaled to half its season.
    """
    from sportsdataverse._common.player_war import player_war, season_rows
    from sportsdataverse.nba.nba_player_war import _possession_games

    out = []
    season = pl.concat([p.select("game_id", pl.col("offense_team_id").alias("team_id")).unique() for p in parts])
    season = season.group_by("team_id").agg(pl.len().alias("_all"))
    for part, rating in zip(parts, ratings, strict=True):
        sched = part.select("game_id").unique().with_columns(pl.lit("regular-season").alias("season_type"))
        pg, tg = _possession_games(part.with_columns(pl.lit(d.season).cast(pl.Int64).alias("season")), sched)
        scale = tg.group_by("team_id").agg(pl.len().alias("_half")).join(season, on="team_id", validate="1:1")
        scale = scale.select("team_id", (pl.col("_all") / 2 / pl.col("_half")).alias("_k"))
        pg = pg.join(scale, on="team_id", validate="m:1").with_columns(pl.col("poss") * pl.col("_k")).drop("_k")
        tg = (
            tg.join(scale, on="team_id", validate="m:1")
            .with_columns(pl.col("poss", "margin") * pl.col("_k"))
            .drop("_k")
        )
        stints, net = season_rows(pg, tg)
        stints = stints.join(rating.rename({"v": "rapm"}), on="player_id", how="left", validate="m:1").with_columns(
            pl.lit(None, pl.Utf8).alias("player_name"), pl.lit(0.0).alias("min")
        )
        games = {"team_games": tg, "player_games": pg, "n_boot": N_WAR_BOOT} if boot else {}
        w = player_war(stints, net, league=d.league, sources=["rapm"], **games)
        out.append(w.select("player_id", pl.col("war").alias("v"), "war_lo", "war_hi"))
    return out


def pro_season(
    d: ProData, prev: list[pl.DataFrame] | None, data: Path, seed: int | None = None, extras: bool = True
) -> pl.DataFrame:
    """Every rating of one pro season under one split: a row per player, metric and part."""
    from sportsdataverse.nba.nba_adj_rapm import nba_adj_rapm
    from sportsdataverse.nba.nba_reml_rapm import nba_reml_rapm

    lid = LEAGUE_ID[d.league]
    half = alternate(d.games, seed)
    row_half = np.array([half[g] for g in d.poss["game_id"].to_list()])
    parts = [d.poss.filter(pl.Series(row_half == h)) for h in (0, 1)]
    ids = [[g for g, k in half.items() if k == h] for h in (0, 1)]
    full = fit_rapm(d.poss, lid)
    fits = [fit_rapm(p, lid) for p in parts]
    court = [on_court(f) for f in fits]
    out: list[pl.DataFrame] = []

    def add(metric: str, once: list[pl.DataFrame], refit: list[pl.DataFrame], cols: dict[str, pl.Expr]) -> None:
        for part, e in cols.items():
            v = [x.select("player_id", e.alias("v")) for x in (*once, *refit)]
            out.append(_long(metric, part, dict(zip(("once_0", "once_1", "refit_0", "refit_1"), v, strict=True))))

    def sides(o: str, dd: str) -> dict[str, pl.Expr]:
        return {"off": pl.col(o), "def": pl.col(dd), "total": pl.col(o) + pl.col(dd)}

    refit = [f.ratings() for f in fits]
    add("rapm", [once_rapm(full, row_half == h) for h in (0, 1)], refit, sides("o_rapm", "d_rapm"))
    add("net_on", court, court, {"total": pl.col("v")})

    # shuffled points: no player differs, whatever the lineups
    y0 = np.random.default_rng(SEED + d.season).permutation(full.y)
    fake = fit_rapm(d.poss, lid, y0)
    fake_h = [fit_rapm(p, lid, y0[row_half == h]).ratings() for h, p in enumerate(parts)]
    placebo = sides("o_rapm", "d_rapm")
    add("placebo_rapm", [once_rapm(fake, row_half == h) for h in (0, 1)], fake_h, placebo)

    season_spm, coef = _spm(d, None, full.ratings())
    spm_once = [_spm(d, ids[h], refit[h], coef)[0] for h in (0, 1)]
    spm_refit = [_spm(d, ids[h], refit[h])[0] for h in (0, 1)]
    add("spm", spm_once, spm_refit, sides("ospm", "dspm"))

    if prev is not None:

        def adj(p: pl.DataFrame, prior: pl.DataFrame) -> pl.DataFrame:
            fit = nba_adj_rapm(p, _as_prior(prior), league_id=lid, n_samples=0)
            assert isinstance(fit, pl.DataFrame)
            return fit

        a_once = [adj(p, prev[0]) for p in parts]
        a_refit = [adj(p, prev[1 + h]) for h, p in enumerate(parts)]
        add("adj_rapm", a_once, a_refit, sides("o_adj_rapm", "d_adj_rapm"))
        if extras:
            season_adj = adj(d.poss, prev[0]).select("player_id", pl.col("adj_rapm").alias("v"))
            w_once = _war_halves(d, parts, [season_adj, season_adj], boot=True)
            w_refit = _war_halves(
                d, parts, [a.select("player_id", pl.col("adj_rapm").alias("v")) for a in a_refit], boot=True
            )
            add("war", w_once, w_refit, {"total": pl.col("v")})
            for name, pair in (("se_once", w_once), ("se", w_refit)):
                se = (pl.col("war_hi") - pl.col("war_lo")) / (2 * Z90)
                for h in (0, 1):
                    e = pair[h].select(pl.col("player_id").cast(pl.Utf8), se.alias(f"{name}_{h}"))
                    out[-1] = out[-1].join(e, on="player_id", how="left", validate="1:1")

    model = _box_model(data, d.league, d.season)
    if model is not None:

        def reml(p: pl.DataFrame, prior: dict[int, tuple[float, float]]) -> pl.DataFrame:
            fit = nba_reml_rapm(p, prior, penalty="fixed", league_id=lid)
            assert isinstance(fit, pl.DataFrame)
            return fit

        season_prior = _prior_means(d, None, d.poss, model)
        r_once = [reml(p, season_prior) for p in parts]
        r_refit = [reml(p, _prior_means(d, ids[h], p, model)) for h, p in enumerate(parts)]
        add("reml_rapm", r_once, r_refit, sides("o_reml_rapm", "d_reml_rapm"))

    v = pts_per_shot(d.poss)
    f_once = [_factors(fits[h], parts[h], v, lid) for h in (0, 1)]
    f_refit = [_factors(fits[h], parts[h], pts_per_shot(parts[h]), lid) for h in (0, 1)]
    add("factor", f_once, f_refit, {c: pl.col(c) for c in f_once[0].columns if c != "player_id"})

    n = None
    for h in (0, 1):
        c = court[h].select(
            pl.col("player_id").cast(pl.Utf8), pl.col("n_o").alias(f"o_{h}"), pl.col("n_d").alias(f"d_{h}")
        )
        n = c if n is None else n.join(c, on="player_id")
    assert n is not None
    return _tag(pl.concat(out, how="diagonal"), n, d.league, "NBA Stats", d.season, seed)


def _tag(df: pl.DataFrame, n: pl.DataFrame, league: str, provider: str, season: int, seed: int | None) -> pl.DataFrame:
    """Attach each half's sample on the metric's own side, and the keys."""
    j = df.join(n, on="player_id", how="left", validate="m:1")
    is_o = pl.col("part").str.starts_with("o")
    is_d = pl.col("part").str.starts_with("d")
    if "o_0" in n.columns:
        j = j.with_columns(
            pl.when(is_o).then(pl.col(f"o_{h}")).when(is_d).then(pl.col(f"d_{h}"))
            .otherwise(pl.col(f"o_{h}") + pl.col(f"d_{h}")).alias(f"n_{h}")
            for h in (0, 1)
        ).with_columns((pl.col(f"o_{h}") + pl.col(f"d_{h}")).alias(f"poss_{h}") for h in (0, 1))  # fmt: skip
        j = j.drop("o_0", "o_1", "d_0", "d_1")
    else:
        j = j.with_columns(pl.col(f"n_{h}").alias(f"poss_{h}") for h in (0, 1))
    return j.with_columns(
        pl.lit(league).alias("league"),
        pl.lit(provider).alias("provider"),
        pl.lit(season).cast(pl.Int64).alias("season"),
        pl.lit("alternate" if seed is None else f"random {seed}").alias("split"),
    )


# ------------------------------------------------------------------------------------------- college


def load_college(data: Path, league: str, season: int) -> pl.DataFrame:
    """One season of published college possessions in the shape ``aggregate_stints`` reads."""
    repo = f"hoopR-dev/ncaa-{league}-hoops-data" if league == "mbb" else f"wehoop-dev/ncaa-{league}-hoops-data"
    p = pl.read_parquet(data / repo / league / f"possessions/parquet/ncaa_{league}_possessions_{season}.parquet")
    slots = {f"{s}_{i}_player_id": f"{s}_{i}_id" for s in ("home", "away") for i in range(1, 6)}
    return p.select("contest_id", "home", "away", "poss_team", "pts", *[pl.col(a).alias(b) for a, b in slots.items()])


def _stint_resid(stints: pl.DataFrame, players: pl.DataFrame, info: dict[str, Any]) -> pl.DataFrame:
    """Per player: possession-weighted mean residual on each side, and the raw rate, over ``stints``."""
    s = stints.with_row_index("_r").with_columns((100 * pl.col("pts") / pl.col("n_poss")).alias("y"))
    r = players.select("player_id", "orapm", "drapm")
    long = {}
    for side, col in (("off_ids", "orapm"), ("def_ids", "drapm")):
        e = s.select("_r", pl.col(side).alias("player_id")).explode("player_id", empty_as_null=False)
        long[side] = e.join(r.select("player_id", col), on="player_id", how="left")
    o = long["off_ids"].group_by("_r").agg(pl.col("orapm").sum())
    d = long["def_ids"].group_by("_r").agg(pl.col("drapm").sum())
    s = s.join(o, on="_r").join(d, on="_r").with_columns(
        (
            pl.col("y") - info["intercept"] - pl.col("orapm") + pl.col("drapm")
            - info["hca"] * pl.when(pl.col("is_home_offense")).then(1.0).otherwise(-1.0)
        ).alias("e")
    )  # fmt: skip
    w = pl.col("n_poss")
    out = None
    for side, k in (("off_ids", "o"), ("def_ids", "d")):
        g = long[side].select("_r", "player_id").join(s.select("_r", "n_poss", "y", "e"), on="_r")
        g = g.group_by("player_id").agg(
            w.sum().cast(pl.Float64).alias(k),
            ((pl.col("e") * w).sum() / w.sum()).alias(f"e_{k}"),
            ((pl.col("y") * w).sum() / w.sum()).alias(f"y_{k}"),
        )
        out = g if out is None else out.join(g, on="player_id", how="inner")
    assert out is not None
    return out


def college_season(
    resolved: pl.DataFrame, league: str, season: int, seed: int | None = None, placebo: bool = True
) -> pl.DataFrame:
    """Flat single-season college RAPM and the on-court control for one season and split."""
    from sportsdataverse.mbb.mbb_ncaa_rapm_league import aggregate_stints, solve_rapm_league

    order = resolved.select(pl.col("contest_id").cast(pl.Int64)).unique().sort("contest_id")["contest_id"].to_list()
    half = alternate(order, seed)
    h_of = pl.col("contest_id").cast(pl.Int64).replace_strict(half, return_dtype=pl.Int64)
    r = resolved.with_columns(h_of.alias("_h"))
    out = []
    n = None
    shuffled = r.with_columns(pl.col("pts").shuffle(seed=SEED + season))
    for metric, frame in (("rapm", r), ("placebo_rapm", shuffled)):
        if metric == "placebo_rapm" and not placebo:
            continue
        full, info = solve_rapm_league(aggregate_stints(frame), compute_se=False)
        assert isinstance(full, pl.DataFrame)
        v: dict[str, dict[str, pl.DataFrame]] = {"off": {}, "def": {}, "total": {}, "net": {}}
        for h in (0, 1):
            st = aggregate_stints(frame.filter(pl.col("_h") == h))
            fit, _ = solve_rapm_league(st, compute_se=False)
            assert isinstance(fit, pl.DataFrame)
            e = _stint_resid(st, full, info).join(full.select("player_id", "orapm", "drapm"), on="player_id")
            o, d = pl.col("orapm") + pl.col("e_o"), pl.col("drapm") - pl.col("e_d")
            for part, once, refit in (
                ("off", o, pl.col("orapm")), ("def", d, pl.col("drapm")), ("total", o + d, pl.col("rapm_net")),
            ):  # fmt: skip
                v[part][f"once_{h}"] = e.select("player_id", once.alias("v"))
                v[part][f"refit_{h}"] = fit.select("player_id", refit.alias("v"))
            for k in ("once", "refit"):
                v["net"][f"{k}_{h}"] = e.select("player_id", (pl.col("y_o") - pl.col("y_d")).alias("v"))
            if metric == "rapm":
                c = e.select("player_id", pl.col("o").alias(f"o_{h}"), pl.col("d").alias(f"d_{h}"))
                n = c if n is None else n.join(c, on="player_id")
        out += [_long(metric, part, v[part]) for part in ("off", "def", "total")]
        if metric == "rapm":
            out.append(_long("net_on", "total", v["net"]))
    assert n is not None
    return _tag(pl.concat(out), n, league, "NCAA", season, seed)


# --------------------------------------------------------------------------------------------- shots


def _bins(expr: pl.Expr) -> pl.Expr:
    """Distance (feet) bin, as text."""
    edges = [2, 4, 8, 12, 16, 20, 22, 23.75, 25, 27, 30]
    e = pl.when(expr < edges[0]).then(pl.lit(0))
    for i, x in enumerate(edges[1:], 1):
        e = e.when(expr < x).then(pl.lit(i))
    return e.otherwise(pl.lit(len(edges))).cast(pl.Utf8)


def load_shots(data: Path, league: str, provider: str, season: int) -> pl.DataFrame | None:
    """``game_id, player_id, made, cell``: field goals only, ``cell`` the location / value cell of the table."""
    if provider == "ESPN":
        repo = {
            "nba": "hoopR-dev/hoopR-nba-data", "wnba": "wehoop-dev/wehoop-wnba-data",
            "mbb": "hoopR-dev/hoopR-mbb-data", "wbb": "wehoop-dev/wehoop-wbb-data",
        }[league]  # fmt: skip
        path = data / repo / league / f"shots/parquet/shots_{season}.parquet"
        if not path.exists():
            return None
        s = pl.read_parquet(path)
        s = s.filter(~pl.col("type_text").str.contains(r"(?i)free\s*throw") & pl.col("athlete_id_1").is_not_null())
        kind = pl.col("type_text").str.to_lowercase()
        family = pl.when(kind.str.contains("dunk")).then(pl.lit("dunk")).when(kind.str.contains("lay")).then(
            pl.lit("layup")).when(kind.str.contains("tip")).then(pl.lit("tip")).otherwise(pl.lit("jump"))  # fmt: skip
        if league in ("nba", "wnba"):  # a miss carries no value there, so the cell is location and family
            x, y = pl.col("coordinate_x_raw").cast(pl.Float64), pl.col("coordinate_y_raw").cast(pl.Float64)
            cell = pl.concat_str(family, _bins(((x - 25) ** 2 + y**2).sqrt()), separator="|", ignore_nulls=True)
        else:
            s = s.filter(pl.col("score_value").is_in([2, 3]))
            cell = pl.concat_str(family, pl.col("score_value").cast(pl.Utf8), separator="|")
        return s.select(
            "game_id",
            pl.col("athlete_id_1").alias("player_id"),
            pl.col("scoring_play").alias("made"),
            cell.alias("cell"),
        )
    if league in ("nba", "wnba"):
        path = _pro_root(data, league) / f"shots/parquet/shots_{season}.parquet"
        s = _regular(pl.read_parquet(path)).drop_nulls(["shot_distance", "shot_value", "shot_result"])
        cell = pl.concat_str(pl.col("shot_value").cast(pl.Utf8), _bins(pl.col("shot_distance")), separator="|")
        return s.select(
            "game_id",
            pl.col("person_id").alias("player_id"),
            (pl.col("shot_result") == "Made").alias("made"),
            cell.alias("cell"),
        )
    repo = f"hoopR-dev/ncaa-{league}-hoops-data" if league == "mbb" else f"wehoop-dev/ncaa-{league}-hoops-data"
    path = data / repo / league / f"shots/parquet/ncaa_{league}_shots_{season}.parquet"
    if not path.exists():
        return None
    s = pl.read_parquet(path).drop_nulls(["shooter_player_id", "made", "shot_zone"])
    cell = pl.concat_str(pl.col("shot_zone"), pl.col("point_value").cast(pl.Utf8), separator="|")
    return s.select("contest_id", pl.col("shooter_player_id").alias("player_id"), "made", cell.alias("cell")).rename(
        {"contest_id": "game_id"}
    )


def _shrink_k(league: str) -> float:
    if league in ("nba", "wnba"):
        from sportsdataverse.nba.nba_shot_value_constants import get_shrinkage_k

        return float(get_shrinkage_k(LEAGUE_ID[league]))
    from sportsdataverse.mbb.mbb_shot_quality_constants import get_constants

    return float(get_constants("mens" if league == "mbb" else "womens").shrink_k_talent)


def talent(shots: pl.DataFrame, table: pl.DataFrame, k: float, value: str = "made") -> pl.DataFrame:
    """Make rate above the table's, shrunk by ``n / (n + k)`` as the package's ``shooter_talent`` does."""
    j = shots.join(table, on="cell", how="inner", validate="m:1")
    g = j.group_by("player_id").agg(
        pl.len().cast(pl.Float64).alias("n"), (pl.col(value) - pl.col("p")).sum().alias("e")
    )
    return g.select("player_id", (pl.col("e") / (pl.col("n") + k)).alias("v"), "n")


def shot_season(shots: pl.DataFrame, league: str, provider: str, season: int, seed: int | None = None) -> pl.DataFrame:
    """Shooter talent and its placebo (makes drawn from the league table) for one season and split."""
    shots = shots.with_columns(pl.col("made").cast(pl.Float64), pl.col("game_id").cast(pl.Int64))
    half = alternate(shots.select("game_id").unique().sort("game_id")["game_id"].to_list(), seed)
    s = shots.with_columns(pl.col("game_id").replace_strict(half, return_dtype=pl.Int64).alias("_h"))

    def rate(df: pl.DataFrame, value: str) -> pl.DataFrame:
        return df.group_by("cell").agg(pl.col(value).mean().alias("p"))

    season_table = rate(s, "made")
    u = np.random.default_rng(SEED + season).random(s.height)
    s = s.join(season_table.rename({"p": "_p"}), on="cell", how="left", maintain_order="left")
    s = s.with_columns((pl.Series(u) < pl.col("_p")).cast(pl.Float64).alias("fake"))
    k = _shrink_k(league)
    out, n = [], None
    for metric, value in (("shooter", "made"), ("placebo_shooter", "fake")):
        table = rate(s, value)
        v = {}
        for h in (0, 1):
            part = s.filter(pl.col("_h") == h)
            v[f"once_{h}"] = talent(part, table, k, value)
            v[f"refit_{h}"] = talent(part, rate(part, value), k, value)
            if metric == "shooter":
                c = v[f"once_{h}"].select(pl.col("player_id").cast(pl.Utf8), pl.col("n").alias(f"n_{h}"))
                n = c if n is None else n.join(c, on="player_id")
        out.append(_long(metric, "total", v))
    assert n is not None
    return _tag(pl.concat(out), n, league, provider, season, seed)


# ------------------------------------------------------------------------------------------ statistics


def paired_r(v: np.ndarray, idx: np.ndarray | None = None) -> np.ndarray:
    """``[r_once, r_refit]`` (or one row per resample in ``idx``) for ``v`` = once_0, once_1, refit_0, refit_1."""
    x = v[None] if idx is None else v[idx]
    z = x - x.mean(axis=1, keepdims=True)
    sd = np.sqrt((z**2).sum(axis=1))
    with np.errstate(divide="ignore", invalid="ignore"):
        r = np.stack([(z[..., a] * z[..., b]).sum(axis=1) / (sd[:, a] * sd[:, b]) for a, b in ((0, 1), (2, 3))], axis=1)
    return r[0] if idx is None else r


def compare(v: np.ndarray, n_boot: int = N_BOOT, seed: int = SEED) -> dict[str, float]:
    """Both reliabilities, their change (refit minus once) and 95% ranges from resampling players."""
    n = len(v)
    if n < 20:
        nan = float("nan")
        return dict.fromkeys(("r_once", "r_refit", "change", "refit_lo", "refit_hi", "change_lo", "change_hi"), nan) | {
            "players": n
        }
    once, refit = paired_r(v)
    b = paired_r(v, np.random.default_rng(seed).integers(0, n, (n_boot, n)))
    lo, hi = np.nanpercentile(b[:, 1], [2.5, 97.5])
    clo, chi = np.nanpercentile(b[:, 1] - b[:, 0], [2.5, 97.5])
    return {
        "players": n, "r_once": float(once), "r_refit": float(refit), "change": float(refit - once),
        "refit_lo": float(lo), "refit_hi": float(hi), "change_lo": float(clo), "change_hi": float(chi),
    }  # fmt: skip


def moved(row: dict[str, Any]) -> str:
    """``up`` / ``down`` if refitting moved r by :data:`MOVED` or more with a range clear of 0, else ``no``."""
    c = row["change"]
    if c is None or not math.isfinite(c):
        return "no data"
    if abs(c) >= MOVED - 1e-12 and (row["change_lo"] > 0 or row["change_hi"] < 0):
        return "up" if c > 0 else "down"
    return "no"


def verdict(a: dict[str, Any], b: dict[str, Any]) -> str:
    """The metric's verdict from its two test seasons."""
    m = [moved(a), moved(b)]
    if "no data" in m:
        return "no data"
    if m[0] == m[1] and m[0] != "no":
        return f"moved {m[0]}"
    if abs(a["change"]) < MOVED and abs(b["change"]) < MOVED:
        return "did not move"
    return "unclear"


def min_sample(league: str, metric: str) -> float:
    """What a player needs in each half to count in the main figure."""
    return MIN_SHOTS if "shooter" in metric else HALF_SHARE * ON_OFF_MIN_N[league]["net_rtg_on"]


def summarize(players: pl.DataFrame, n_boot: int = N_BOOT) -> pl.DataFrame:
    """One row per season, split, metric and part, for the players over the minimum and for everyone."""
    cols = ["once_0", "once_1", "refit_0", "refit_1"]
    rows = []
    for key, g in players.group_by(KEYS, maintain_order=True):
        k = dict(zip(KEYS, key, strict=True))
        floor = min_sample(str(k["league"]), str(k["metric"]))
        kept = g.filter(pl.min_horizontal("poss_0", "poss_1") >= floor).sort("player_id")
        res = compare(kept.select(cols).to_numpy(), n_boot if k["split"] == "alternate" else 2)
        everyone = paired_r(g.select(cols).to_numpy()) if g.height > 2 else (float("nan"),) * 2
        res |= {"r_once_all": float(everyone[0]), "r_refit_all": float(everyone[1]), "players_all": g.height}
        rows.append(k | {"era": era(str(k["league"]), int(k["season"]))} | res | {"moved": moved(res)})
    return pl.DataFrame(rows, infer_schema_length=None)


def curves(players: pl.DataFrame, bins: int = 12, min_bin: int = 30) -> pl.DataFrame:
    """Refit r by sample size and the sample at which it reaches 0.5, by era and by test / earlier seasons.

    The same binning as ``fit_rate_gates.on_off_curve``: quantile bins of the smaller half's sample, each
    half demeaned within its season.
    """
    d = players.filter((pl.col("split") == "alternate") & ~pl.col("metric").str.starts_with("placebo"))
    d = d.with_columns(
        pl.min_horizontal("n_0", "n_1").alias("g"),
        pl.when(pl.col("season").is_in(TEST_SEASONS))
        .then(pl.lit("test"))
        .otherwise(pl.lit("through 2024"))
        .alias("span"),
        pl.struct("league", "season")
        .map_elements(lambda s: era(s["league"], s["season"]), return_dtype=pl.Utf8)
        .alias("era"),
    ).filter(pl.col("g") >= 25)
    d = d.with_columns(
        (pl.col(c) - pl.col(c).mean().over("league", "provider", "season", "metric", "part")).alias(c)
        for c in ("refit_0", "refit_1")
    )
    rows = []
    by = ["league", "provider", "era", "span", "metric", "part"]
    for key, g in d.group_by(by, maintain_order=True):
        edges = np.unique(np.quantile(g["g"].to_numpy(), np.linspace(0, 1, bins + 1)))
        idx = np.clip(np.searchsorted(edges, g["g"].to_numpy(), side="right") - 1, 0, len(edges) - 2)
        pts = []
        for _, p in g.with_columns(pl.Series("b", idx)).group_by("b"):
            if p.height >= min_bin:
                r = float(np.corrcoef(p["refit_0"].to_numpy(), p["refit_1"].to_numpy())[0, 1])
                pts.append((float(p["g"].median()), r, p.height))
        pts.sort()
        rows.append(
            dict(zip(by, key, strict=True))
            | {"half_signal_n": fit_m(pts), "curve": ";".join(f"{a:.0f}:{b:.4f}:{c}" for a, b, c in pts)}
        )
    return pl.DataFrame(rows, infer_schema_length=None)


def war_coverage(players: pl.DataFrame, n_boot: int = N_BOOT) -> pl.DataFrame:
    """Share of players whose two half-season WARs agree within the published interval's own width (aim: 0.90).

    ``refit`` lets each half rate its players. ``fixed_rating`` gives both halves the season's rating, which is
    all the interval claims to cover: it is the control that says whether a shortfall comes from the ratings.
    """
    d = players.filter((pl.col("metric") == "war") & (pl.col("split") == "alternate"))
    rows = []
    for (league, season), g in d.group_by("league", "season", maintain_order=True):
        g = g.filter(pl.min_horizontal("poss_0", "poss_1") >= min_sample(str(league), "war"))
        g = g.drop_nulls(["se_0", "se_1", "se_once_0", "se_once_1"]).sort("player_id")
        if g.height < 20:
            continue
        row = {"league": league, "season": season, "players": g.height}
        for name, v, se in (("refit", "refit", "se"), ("fixed_rating", "once", "se_once")):
            z = ((g[f"{v}_0"] - g[f"{v}_1"]) / (g[f"{se}_0"] ** 2 + g[f"{se}_1"] ** 2).sqrt()).to_numpy()
            ok = (np.abs(z) <= Z90).astype(float)
            b = ok[np.random.default_rng(SEED).integers(0, len(ok), (n_boot, len(ok)))].mean(axis=1)
            lo, hi = np.percentile(b, [2.5, 97.5])
            row |= {f"{name}_coverage": float(ok.mean()), f"{name}_lo": float(lo), f"{name}_hi": float(hi)}
            row |= {f"{name}_z_sd": float(np.std(z, ddof=1))}
        rows.append(row)
    return pl.DataFrame(rows, infer_schema_length=None)


def verdicts(summary: pl.DataFrame) -> pl.DataFrame:
    """One verdict per league, provider, metric and part from the two test seasons, beside the earlier ones."""
    s = summary.filter(pl.col("split") == "alternate")
    by = ["league", "provider", "metric", "part"]
    rows = []
    for key, g in s.group_by(by, maintain_order=True):
        t = {r["season"]: r for r in g.iter_rows(named=True)}
        early = g.filter(pl.col("season") < TEST_SEASONS[0])
        a, b = (t.get(y) for y in TEST_SEASONS)
        rows.append(
            dict(zip(by, key, strict=True))
            | {
                "verdict": verdict(a, b) if a and b else "not scored",
                **{
                    f"{c}_{y}": (t[y][c] if y in t else None)
                    for y in TEST_SEASONS
                    for c in ("r_once", "r_refit", "change")
                },
                "early_seasons": early.height,
                "early_median_change": early["change"].median(),
                "early_moved_up": (early["moved"] == "up").sum(),
                "early_moved_down": (early["moved"] == "down").sum(),
            }
        )
    return pl.DataFrame(rows, infer_schema_length=None)


# ------------------------------------------------------------------------------------------------ run


def _cached(path: Path, build: Callable[[], pl.DataFrame]) -> pl.DataFrame:
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        build().write_parquet(tmp)
        tmp.replace(path)
    return pl.read_parquet(path)


def _possessions(released: Path, league: str, season: int) -> Path:
    return released / league / f"{league}_possessions_{season}.parquet"


def run(
    league: str, seasons: list[int], data: Path, out: Path, released: Path | None, seeds: tuple[int, ...] = SEEDS
) -> None:
    """Fit every metric of each season and save one player file per season, split and source."""
    providers = {"nba": "NBA Stats", "wnba": "NBA Stats", "mbb": "NCAA", "wbb": "NCAA"}
    for season in seasons:
        t0 = time.time()
        for provider in (providers[league], "ESPN"):
            shots = load_shots(data, league, provider, season)
            if shots is not None:
                name = f"{league}_shots_{provider.replace(' ', '')}_{season}.parquet"
                _cached(out / name, lambda s=shots, p=provider: shot_season(s, league, p, season))
        t1 = time.time()
        if league in LEAGUE_ID:
            assert released is not None
            d = load_pro(data, league, season, _possessions(released, league, season))
            last = season - 1
            before = load_pro(data, league, last, _possessions(released, league, last)) if season > 1997 else None
            for seed in (None, *seeds):
                f = out / f"{league}_ratings_{season}{'' if seed is None else f'_seed{seed}'}.parquet"
                if not f.exists():
                    prev = prior_spm(before, seed) if before is not None else None
                    _cached(f, lambda p=prev, x=seed: pro_season(d, p, data, x, extras=x is None))
        elif season > 2010:
            r = load_college(data, league, season)
            _cached(out / f"{league}_ratings_{season}.parquet", lambda: college_season(r, league, season))
        print(f"{league} {season}: shots {t1 - t0:.0f}s, ratings {time.time() - t1:.0f}s", flush=True)


def _agree(a: pl.DataFrame, b: pl.DataFrame) -> dict[str, Any]:
    """Correlation and largest gap of two ``player_id, v`` frames on the players in both."""
    j = a.drop_nulls("v").join(b.drop_nulls("v"), on="player_id", how="inner", suffix="_b", validate="1:1")
    gap = (j["v"] - j["v_b"]).abs()
    return {"players": j.height, "agree_r": j.select(pl.corr("v", "v_b")).item(), "largest_gap": gap.max()}


def _total(f: Fit) -> pl.DataFrame:
    return f.ratings().select("player_id", (pl.col("o_rapm") + pl.col("d_rapm")).alias("v"))


def _halves_r(d: ProData, half: dict[str, int]) -> dict[str, Any]:
    """Refit reliability of plain RAPM on ``d``'s possessions, over the games in ``half``."""
    lid = LEAGUE_ID[d.league]
    poss = d.poss.filter(pl.col("game_id").is_in(list(half)))
    h_of = np.array([half[g] for g in poss["game_id"].to_list()])
    fits = [fit_rapm(poss.filter(pl.Series(h_of == h)), lid) for h in (0, 1)]
    n = [on_court(f).select("player_id", (pl.col("n_o") + pl.col("n_d")).alias("n")) for f in fits]
    j = _total(fits[0]).join(_total(fits[1]), on="player_id", suffix="_b")
    j = j.join(n[0], on="player_id").join(n[1], on="player_id", suffix="_b")
    j = j.filter(pl.min_horizontal("n", "n_b") >= min_sample(d.league, "rapm"))
    return {
        "games": poss["game_id"].n_unique(),
        "possessions": poss.height,
        "r_refit": j.select(pl.corr("v", "v_b")).item(),
    }


def producers(league: str, seasons: list[int], data: Path, released: Path, others: dict[str, Path]) -> pl.DataFrame:
    """The same season through other producers: the published ratings and each possession folder in ``others``.

    ``agree_r`` compares full-season ratings with the main fit. ``r_refit`` is the split-half reliability of
    plain RAPM on that producer's possessions, on the main fit's halves.
    """
    from sportsdataverse.nba.nba_adj_rapm import nba_adj_rapm
    from sportsdataverse.nba.nba_reml_rapm import nba_reml_rapm

    lid, root, rows = LEAGUE_ID[league], _pro_root(data, league), []
    for season in seasons:
        d = load_pro(data, league, season, _possessions(released, league, season))
        full, half = _total(fit_rapm(d.poss, lid)), alternate(d.games)
        key = {"league": league, "season": season}
        rows.append(key | {"producer": "published possessions", "metric": "rapm"} | _halves_r(d, half))

        name = f"{league}_player_impact_{season}.parquet"
        local = released / league / name  # a freshly downloaded file wins over the checkout's copy
        impact = pl.read_parquet(local if local.exists() else root / "player_impact/parquet" / name)
        impact = impact.filter(pl.col("season_type") == "Regular Season")

        def published(col: str, impact: pl.DataFrame = impact) -> pl.DataFrame:
            return impact.select("player_id", pl.col(col).alias("v"))

        rated = key | {"producer": "published rating"}
        rows.append(rated | {"metric": "rapm"} | _agree(full, published("rapm")))
        spm = _spm(d, None, fit_rapm(d.poss, lid).ratings())[0]
        rows.append(
            rated | {"metric": "spm"} | _agree(spm.select("player_id", pl.col("spm").alias("v")), published("spm"))
        )
        if season > 1997:
            last = load_pro(data, league, season - 1, _possessions(released, league, season - 1))
            prior = _spm(last, None, fit_rapm(last.poss, lid).ratings())[0]
            adj = pl.DataFrame(nba_adj_rapm(d.poss, _as_prior(prior), league_id=lid, n_samples=0))
            mine = adj.select("player_id", pl.col("adj_rapm").alias("v"))
            rows.append(rated | {"metric": "adj_rapm"} | _agree(mine, published("adj_rapm")))
        model = _box_model(data, league, season)
        if model is not None:
            means = _prior_means(d, None, d.poss, model)
            reml = pl.DataFrame(nba_reml_rapm(d.poss, means, penalty="fixed", league_id=lid))
            mine = reml.select("player_id", (pl.col("o_reml_rapm") + pl.col("d_reml_rapm")).alias("v"))
            rows.append(rated | {"metric": "reml_rapm"} | _agree(mine, published("reml_rapm")))

        for producer, folder in others.items():
            path = _possessions(folder, league, season)
            if path.exists():
                o = load_pro(data, league, season, path)
                same = _agree(full, _total(fit_rapm(o.poss, lid)))
                rows.append(key | {"producer": producer, "metric": "rapm"} | _halves_r(o, half) | same)
        print(f"{league} {season}: producers compared", flush=True)
    return pl.DataFrame(rows, infer_schema_length=None)


def fresh(league: str, seasons: list[int], data: Path, folder: Path) -> None:
    """Parse whole seasons again from the raw store with this checkout, offline, into ``folder``."""
    from sportsdataverse.nba.nba_season_compile import compile_nba_season

    repo = "hoopR-dev/hoopR-nba-stats-raw/nba" if league == "nba" else "wehoop-dev/wehoop-wnba-stats-raw/wnba"
    for season in seasons:
        path = _possessions(folder, league, season)
        if path.exists():
            continue
        t0 = time.time()
        d = compile_nba_season(
            season,
            cache_dir=str(folder / "cache" / f"{league}_{season}"),
            delay_s=0.0,
            raw_store_dir=str(data / f"{repo}_stats/json"),
            raw_store_readonly=True,
            league_id=LEAGUE_ID[league],
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame(d).write_parquet(path)
        print(
            f"{league} {season}: parsed {pl.DataFrame(d)['game_id'].n_unique()} games in {time.time() - t0:.0f}s",
            flush=True,
        )


def report(out: Path, write: bool) -> None:
    """Summaries of everything fitted so far; ``--write`` saves them beside the tests."""
    files = sorted(f for f in out.glob("*.parquet") if "_producers_" not in f.name)
    if not files:
        raise SystemExit(f"nothing fitted in {out}")
    players = pl.concat([pl.read_parquet(f) for f in files], how="diagonal")
    s = summarize(players)
    tables = {"summary": s, "verdicts": verdicts(s), "curves": curves(players), "war_coverage": war_coverage(players)}
    if made := sorted(out.glob("*_producers_*.parquet")):
        tables["producers"] = pl.concat([pl.read_parquet(f) for f in made], how="diagonal").sort("league", "season")
    for name, t in tables.items():
        print(f"{name}: {t.height} rows")
        if write:
            RESULTS.mkdir(parents=True, exist_ok=True)
            num = [c for c, x in t.schema.items() if x == pl.Float64]
            t.with_columns(pl.col(num).round(4)).write_csv(RESULTS / f"{name}.csv")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--league", choices=sorted(ERAS), required=True)
    r.add_argument("--seasons", type=int, nargs="+", required=True)
    r.add_argument("--data", type=Path, required=True, help="the folder holding the sibling data repos")
    r.add_argument("--released", type=Path, help="<dir>/<league>/ with the published possession files (nba, wnba)")
    r.add_argument("--producers", action="store_true", help="compare producers instead of fitting the metrics")
    r.add_argument("--other", action="append", default=[], metavar="NAME=DIR", help="another producer's files")
    r.add_argument("--fresh", type=Path, metavar="DIR", help="parse the seasons again from the raw store into DIR")
    r.add_argument("--no-seeds", action="store_true", help="skip the five random splits")
    r.add_argument("--score", action="store_true", help="score the test seasons, once")
    p = sub.add_parser("report")
    p.add_argument("--write", action="store_true")
    for x in (r, p):
        x.add_argument("--out", type=Path, required=True, help="player files (not committed)")
    a = ap.parse_args(argv)
    if a.cmd == "report":
        report(a.out, a.write)
        return 0
    if a.fresh:
        fresh(a.league, a.seasons, a.data, a.fresh)
        return 0
    if a.league in LEAGUE_ID and a.released is None:
        ap.error("--released is required for the NBA and WNBA")
    if a.producers and a.league not in LEAGUE_ID:
        ap.error("--producers compares NBA and WNBA files")
    test = [s for s in a.seasons if s >= TEST_SEASONS[0]]
    log = RESULTS / "scored.json"
    done = json.loads(log.read_text()) if log.exists() else {}
    if test and a.producers and a.league not in done:
        raise SystemExit("score the test seasons before comparing their producers")
    if test and not a.producers:
        if not a.score:
            raise SystemExit(f"{test} are test seasons: pass --score, once, after the earlier seasons are committed")
        if sorted(test) != list(TEST_SEASONS) or len(test) != len(a.seasons):
            raise SystemExit(f"score exactly {list(TEST_SEASONS)}, together and alone")
        if a.league in done:
            raise SystemExit(f"{a.league} was scored on {done[a.league]}: the test seasons are scored once")
        RESULTS.mkdir(parents=True, exist_ok=True)
        done[a.league] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        log.write_text(json.dumps(done, indent=2) + "\n", encoding="utf-8", newline="\n")
    if a.producers:
        t = producers(
            a.league, a.seasons, a.data, a.released, {n: Path(d) for n, _, d in (o.partition("=") for o in a.other)}
        )
        t.write_parquet(a.out / f"{a.league}_producers_{min(a.seasons)}_{max(a.seasons)}.parquet")
        return 0
    run(a.league, a.seasons, a.data, a.out, a.released, () if a.no_seeds else SEEDS)
    return 0


if __name__ == "__main__":
    sys.exit(main())
