"""Fit the play-level ridge penalty of the NFL ratings spine: ``RatingsConfig.ridge_lambda``.

``ridge_lambda`` is the penalty of :func:`sportsdataverse.nfl.nfl_ratings.efficiency_ratings`, the opponent-adjusted
EPA-per-play ridge behind ``nfl_ratings``, the published ``nfl_ratings_weekly`` vintages and the pregame spine
(``NFL_CONSTANTS`` and the QB layer are applied to its ``adj_net``); ``special_teams_ratings`` (``adj_st_epa``) uses
it too, and is not scored here. It was fitted by ``dev/nfl_prediction/fit_ridge_lambda.py``, a script never committed:
grid {25, 50, 100, 200, 400, 800}, the mean over 2023 weeks 6-18 of the week's Spearman correlation between the as-of
``adj_net`` difference and the realized home margin, argmax 25 (0.3297, surface 0.3204-0.3297). This script replaces
it.

``reproduce`` (offline) re-derives that fit from the committed 2023 fixtures (``tests/fixtures/nfl_prediction``),
with ``efficiency_ratings``' free home term as the lost fit used it, on the lost grid and on ``GRID``, which adds 5 and
10 below the lost grid's edge and 1600 and 3200 above it. ``tests/nfl/test_nfl_ridge_lambda_fit.py`` asserts the
shipped value is the lost grid's argmax and that the surface equals the one ``ridge_lambda_constants.json`` records.

``run`` (network) scores every value of ``GRID`` on the NFL regular seasons ``--first``-``--last`` (2006-2025):

* **As of each week, never later.** A game in week ``w`` gets ratings fit on that season's regular-season plays of
  weeks ``< w`` only (``through_week`` exclusive), the way ``nfl_ratings`` fits them: the home term shrunk toward
  ``season_hfa_prior`` with the weight ``tapered_ratings_config`` gives (no schedule passed, so the games played are
  the ones the plays hold). Both teams need four or more earlier regular-season games (``fit_pregame.MIN_PRIOR_GAMES``),
  and a rating resting on more games than the team had played raises (``fit_pregame.attach``). Playoffs are not scored.
* **The lost criterion, every season:** the mean weekly Spearman of weeks 6 on, over the games scored above (both
  teams on 4+ earlier games; the lost fit took every week-6+ game). Also per value, as of week 6's and the last
  week's kickoff: the correlation and the slope of ``adj_net`` on the unadjusted net EPA per play. A correlation
  cannot see scale, so the slope is what shows a penalty shrinking the ratings (``SCALE_WEEKS``).
* **The pregame projection, season held out:** for each value, test season ``S`` (``--first-test`` on) is scored
  with ``margin = points_per_net * diff + hfa * home`` and ``P(home win) = Phi(margin / win_prob_sd)`` fit on the
  seasons before ``S`` only (``fit_pregame.walk_forward``, one flat slope, no totals): MAE against the result and
  against the nflverse closing ``spread_line``, Brier, log loss, ECE and calibration slope, against the market's
  probability fit the same way (``fit_pregame.score``). Paired differences carry a (season, week) cluster bootstrap
  95% CI; the choice against the shipped value also gets a season-level one (``by_season``: per-season means, how many
  seasons favor it, a t interval on ``G - 1`` degrees of freedom), since shrinkage moves a whole season at once.
* **The walk-forward choice:** test season ``S`` uses the value with the best lost criterion over the seasons before
  ``S``, so the choice never sees the season it is scored on. Only the penalty is chosen this way: the production
  home-field prior (``NFL_SEASON_HFA`` rows and the ``hfa_prior_*`` knobs) was fit and tuned at penalty 25 on
  2002-2017 with 2018-2025 as its holdout, seasons that overlap every test season here.

The decision rule (self-reported: written into this docstring before the first ``run`` on 2026-12-12, but the script
was first committed after the first runs, so git cannot date it): the refit recommends a value other than the
shipped one only if the walk-forward choice beats the shipped value on paired walk-forward MAE with the (season,
week) cluster CI's upper bound below zero, and the value it recommends is then the full-window criterion's argmax.
Otherwise the shipped value stands. Two changes came after the first run, both recorded in the json
(``amendments``): 1600 and 3200 joined ``GRID`` because the walk-forward MAE still fell at 800, and the run moved from
the free home term to the production fit above. So the rule is replayed on every (estimator, grid) pair
(``amendment_sensitivity``), the pre-amendment pair (free home term, ``PRESET_GRID``) included, to show what each
change did. The script never edits ``nfl_prediction_constants.py``: changing ``ridge_lambda`` moves every published
``nfl_ratings_weekly`` vintage, so adopting a new value is the owner's call, with a rebuild. ``run`` refuses to write
``ridge_lambda_constants.json`` when a sanity gate (``GATES``) fails, and records the code and the plays it ran on.

Usage::

    uv run python tools/models/nfl_prediction/fit_ridge_lambda.py reproduce
    uv run python tools/models/nfl_prediction/fit_ridge_lambda.py run               # 2006-2025, scores 2026 so far
    uv run python tools/models/nfl_prediction/fit_ridge_lambda.py run --first 2021 --last 2025 --first-test 2024 --no-write
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import t as student_t

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
import fit_pregame as fp  # noqa: E402  (the sibling script's walk-forward, scoring and provenance)

from sportsdataverse._common.metrics import calibration_table, spearman_corr  # noqa: E402
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, season_hfa_prior  # noqa: E402
from sportsdataverse.wexp.scoring import ece  # noqa: E402

REPO = HERE.parents[2]
OUT_JSON = HERE / "ridge_lambda_constants.json"
DEFAULT_WORK = HERE.parents[1] / "models" / "local" / "nfl_ridge_lambda"  # gitignored
LOST_GRID: tuple[float, ...] = (25.0, 50.0, 100.0, 200.0, 400.0, 800.0)
PRESET_GRID: tuple[float, ...] = (5.0, 10.0, *LOST_GRID)  # the grid the decision rule was written against
GRID: tuple[float, ...] = (*PRESET_GRID, 1600.0, 3200.0)
AMENDMENTS = [
    "GRID: the first run (2026-12-12) scored PRESET_GRID (5-800); 1600 and 3200 were added because its walk-forward "
    "MAE still fell at 800. Its full-window criterion argmax was 400; its other numbers were not kept, so "
    "amendment_sensitivity replays the rule on PRESET_GRID instead.",
    "Ratings: the first two runs fit efficiency_ratings with a free home term, as the lost fit did; run then moved to "
    "nfl_ratings' fit (the tapered season_hfa_prior), the estimator the shipped value serves. The second run (free "
    "home term, GRID) was not kept either; amendment_sensitivity replays it.",
]
SCALE_WEEKS = (6, "last")  # adj_net against unadjusted net EPA/play as of these weeks' kickoff
# The sdv-model-reviewer's no-op threshold: an adjusted rating correlating at or above it with the unadjusted one is
# flagged, as a fit that may have applied no adjustment. Here it is reported, never a gate.
NOOP_CORR = 0.95
CRITERION_FIRST_WEEK = 6  # the lost fit's weeks 6-18; a season's later weeks all count
PBP_COLS = (
    "game_id",
    "season",
    "week",
    "posteam",
    "defteam",
    "home_team",
    "epa",
    "wp",
    "special",
    "qb_kneel",
    "qb_spike",
)
# The code a run depends on besides this script, hashed into its provenance (a record, not asserted: the test pins
# behavior instead, through reproduce()'s two surfaces). nfl_prediction_constants.py is not hashed as a file, since its
# comments cite this script's json; config_sha256_12 hashes the values the ratings read from it.
DEPENDENCIES = (
    "tools/models/nfl_prediction/fit_pregame.py",
    "sportsdataverse/nfl/nfl_ratings.py",
    "sportsdataverse/_common/ratings.py",
)
CODE_TAG = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:12]
# Sanity gates on the walk-forward scores of the shipped, chosen and recommended values: a failure means a broken
# input (a flipped spread sign, a rating with no signal), not a finding. The band is fit_pregame's GATES
# "cal_slope_by_games", set 2026-12-10 before any result of this script. Never widened to let a run pass.
GATES = {"cal_slope": (0.75, 1.35)}
# the run the committed json records; any other window, or no scored out-of-sample season, writes a dry run
CANONICAL = {"first": 2006, "last": 2025, "first_test": 2011, "oos": 2026}


def _log(msg: str) -> None:
    print(msg, flush=True)


def _key(lam: float) -> str:
    return f"{lam:g}"


def _sha12(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:12]


# ---------------------------------------------------------------- the lost 2023 fit (offline)


def weekly_spearman(frame: pl.DataFrame) -> pl.DataFrame:
    """One row per (season, week) from ``CRITERION_FIRST_WEEK`` on: Spearman of ``diff`` against ``margin``."""
    rows = []
    for (season, week), g in frame.filter(pl.col("week") >= CRITERION_FIRST_WEEK).group_by(
        ["season", "week"], maintain_order=True
    ):
        rows.append({"season": season, "week": week, "games": g.height, "rho": spearman_corr(g["diff"], g["margin"])})
    return pl.DataFrame(rows, schema={"season": pl.Int64, "week": pl.Int64, "games": pl.Int64, "rho": pl.Float64})


def asof_ratings(pbp: pl.DataFrame, week: int, cfg: RatingsConfig, *, production: bool = True) -> pl.DataFrame:
    """One season's team ratings as of ``week``'s first kickoff: plays of earlier weeks only (``through_week``
    exclusive), so a game in ``week`` never rates itself.

    ``production`` fits the way ``nfl_ratings`` does: the home term shrunk toward ``season_hfa_prior`` with the
    ``tapered_ratings_config`` weight. ``production=False`` fits a free home term, as the lost fit did.
    """
    from sportsdataverse.nfl.nfl_ratings import efficiency_ratings, tapered_ratings_config

    prior = pbp.filter(pl.col("week") < week)
    if not production:
        return efficiency_ratings(prior, config=cfg)
    hfa = season_hfa_prior(int(pbp["season"].max()), cfg)  # type: ignore[arg-type]
    return efficiency_ratings(prior, config=tapered_ratings_config(cfg, prior), hfa_prior=hfa[0] if hfa else None)


def raw_net(plays: pl.DataFrame, cfg: RatingsConfig) -> pl.DataFrame:
    """Unadjusted net EPA per play per team (offense minus defense) on the plays ``efficiency_ratings`` keeps."""
    c = plays.filter(
        pl.col("epa").is_not_null()
        & pl.col("posteam").is_not_null()
        & pl.col("defteam").is_not_null()
        & pl.col("home_team").is_not_null()
        & (pl.col("special") != 1)
        & (pl.col("qb_kneel") != 1)
        & (pl.col("qb_spike") != 1)
        & pl.col("wp").is_between(cfg.min_competitive_wp, cfg.max_competitive_wp)
    )
    off = c.group_by(team="posteam").agg(off=pl.col("epa").mean())
    dfn = c.group_by(team="defteam").agg(dfn=pl.col("epa").mean())
    return off.join(dfn, on="team").select("team", raw=pl.col("off") - pl.col("dfn"))


def scale_vs_raw(rated: pl.DataFrame, plays: pl.DataFrame, cfg: RatingsConfig) -> dict:
    """``adj_net`` (``rated``: ``team``, ``net``) against the unadjusted net EPA per play of the same ``plays``:
    their correlation and the slope of ``net`` on ``raw``. The slope is the scale (1: same units as raw); a
    correlation alone cannot show a penalty shrinking every rating toward zero."""
    raw = raw_net(plays, cfg)
    if rated.schema["team"] != raw.schema["team"]:
        raise TypeError(f"team {rated.schema['team']} vs raw {raw.schema['team']}")
    j = rated.join(raw, on="team")
    if not j.height == rated.height == raw.height:
        raise RuntimeError(f"{rated.height} rated teams, {raw.height} raw, {j.height} in both")
    x, y = j["raw"].to_numpy(), j["net"].to_numpy()
    return {"corr": float(np.corrcoef(y, x)[0, 1]), "slope": float(np.polyfit(x, y, 1)[0])}


def reproduce() -> dict:
    """The lost criterion on the committed 2023 fixtures: mean weekly Spearman, weeks 6-18, for every ``GRID`` value,
    with the lost fit's free home term (``surface``) and with the production fit (``production_surface``). The test
    pins both, so a change to the ratings engine, its config or the home-field prior shows up offline."""
    pbp = pl.read_parquet(fp.FIXTURES / "pbp_2023_sample.parquet")
    res = pl.read_parquet(fp.FIXTURES / "results_2023.parquet")
    out = {}
    for production in (False, True):
        surface = _fixture_surface(pbp, res, production=production)
        out["production_surface" if production else "surface"] = surface
    surface = out["surface"]
    return {
        **out,
        "argmax_lost_grid": _argmax({k: v for k, v in surface.items() if float(k) in LOST_GRID}),
        "argmax_grid": _argmax(surface),
    }


def _fixture_surface(pbp: pl.DataFrame, res: pl.DataFrame, *, production: bool) -> dict[str, float]:
    surface = {}
    for lam in GRID:
        cfg = RatingsConfig(ridge_lambda=lam)
        frames = []
        for w in range(CRITERION_FIRST_WEEK, 19):
            r = asof_ratings(pbp, w, cfg, production=production).select(team="team_id", net="adj_net")
            g = res.filter(pl.col("week") == w)
            for side, tag in (("home_team_id", "h"), ("away_team_id", "a")):
                if g.schema[side] != r.schema["team"]:
                    raise TypeError(f"{side} {g.schema[side]} vs ratings team {r.schema['team']}")
                g = g.join(r.rename({"net": f"{tag}_net"}), left_on=side, right_on="team")
            frames.append(g)
        d = pl.concat(frames).select(
            pl.col("season").cast(pl.Int64),
            pl.col("week").cast(pl.Int64),
            diff=pl.col("h_net") - pl.col("a_net"),
            margin=(pl.col("home_score") - pl.col("away_score")).cast(pl.Float64),
        )
        ws = weekly_spearman(d)
        if ws.height != 13:
            raise RuntimeError(f"the 2023 fixture walk has {ws.height} weeks, not 13")
        surface[_key(lam)] = float(ws["rho"].mean())  # type: ignore[arg-type]
    return surface


def _argmax(surface: dict[str, float]) -> float:
    """The best value; a tie goes to the smallest penalty."""
    best = max(surface.values())
    return min(float(k) for k, v in surface.items() if v == best)


# ---------------------------------------------------------------- data (network)


def season_frame(
    season: int, work: Path, *, cache: bool, estimators: tuple[str, ...] = ("production",)
) -> tuple[pl.DataFrame, dict]:
    """Regular-season games (both teams on 4+ earlier games) with each ``GRID`` value's as-of rating difference, one
    copy per estimator (``est``: ``production``, the ``nfl_ratings`` fit, or ``free``, the free home term).

    Also returns the plays' row count and content hash (the json's provenance) and, per value and the production
    estimator, ``scale_vs_raw`` as of the kickoff of each ``SCALE_WEEKS`` week.
    """
    from sportsdataverse.nfl import load_nfl_pbp
    from sportsdataverse.nfl.utils_date import get_current_nfl_season

    t0 = time.time()
    if cache and season >= get_current_nfl_season():
        raise ValueError(f"{season} is the live season, whose plays grow nightly: it is never cached")
    games = fp.load_games([season]).filter(~pl.col("post"))
    # only the plays are cached (they never depend on this code); the ratings are refit on every run
    path = work / f"pbp_{season}.parquet"
    cached = cache and path.exists()
    if cached:
        pbp = pl.read_parquet(path)
    else:
        pbp = load_nfl_pbp([season]).filter(pl.col("season_type") == "REG").select(PBP_COLS)
    # a total order on every column, so tied rows cannot reorder between runs, polars versions or thread counts
    plays: dict = {"rows": pbp.height, "sha256_12": _sha12(pbp.sort(pbp.columns).write_csv().encode("utf-8"))}
    reg_max = int(games["week"].max() or 0)  # type: ignore[arg-type]
    cutoffs = list(range(fp.MIN_PRIOR_GAMES + 1, reg_max + 1))
    if not cutoffs:  # too early in a season for any game with both teams on enough earlier games
        return pl.DataFrame(), plays
    # only the weeks this season has reached (a live season can stop before week 6)
    scale_at = {str(w): (-1 if w == "last" else cutoffs.index(w)) for w in SCALE_WEEKS if w == "last" or w in cutoffs}
    try:
        out = _rate_season(season, pbp, games, cutoffs, scale_at, estimators, plays)
    except RuntimeError:
        if cached:  # the cached plays failed validation: drop them so the next run refetches
            path.unlink(missing_ok=True)
        raise
    if cache and not cached:  # cache only plays that passed every check
        work.mkdir(parents=True, exist_ok=True)
        pbp.write_parquet(path)
    _log(f"  {season}: {out.height // (len(GRID) * len(estimators))} games, {time.time() - t0:.1f}s")
    return out, plays


def _rate_season(
    season: int,
    pbp: pl.DataFrame,
    games: pl.DataFrame,
    cutoffs: list[int],
    scale_at: dict[str, int],
    estimators: tuple[str, ...],
    plays: dict,
) -> pl.DataFrame:
    """``season_frame``'s rating loop: raises ``RuntimeError`` on a game rated on the wrong number of games."""
    frames = []
    plays["adj_vs_raw_net"] = {}
    for est in estimators:
        for lam in GRID:
            cfg = RatingsConfig(ridge_lambda=lam)
            rows = []
            for w in cutoffs:
                r = asof_ratings(pbp, w, cfg, production=est == "production")
                rows.append(
                    r.select(team="team_id", net="adj_net", n=pl.col("games").cast(pl.Int64)).with_columns(cutoff=w)
                )
            ratings = pl.concat(rows).with_columns(
                pl.lit(season, dtype=pl.Int64).alias("season"), pl.col("cutoff").cast(pl.Int64)
            )
            frame = fp.attach(games, ratings)  # raises on a rating holding games not yet played
            missing = frame.filter(pl.col("diff").is_null())
            if missing.height:
                raise RuntimeError(f"{season} {est} lambda {lam:g}: {missing.height} games without both ratings")
            # every earlier regular-season game rated: a short (stale or partial) play file would rate fewer
            short = frame.filter(
                (pl.col("h_n") != pl.col("home_team_prior")) | (pl.col("a_n") != pl.col("away_team_prior"))
            )
            if short.height:
                raise RuntimeError(
                    f"{season} {est} lambda {lam:g}: {short.height} games rated on fewer games than were played, "
                    f"e.g. {short['game_id'].head(3).to_list()}"
                )
            if est == "production":
                plays["adj_vs_raw_net"][_key(lam)] = {
                    f"week_{tag}": {
                        "week": cutoffs[i],
                        **scale_vs_raw(rows[i].select("team", "net"), pbp.filter(pl.col("week") < cutoffs[i]), cfg),
                    }
                    for tag, i in scale_at.items()
                }
            frames.append(frame.with_columns(lam=pl.lit(lam), est=pl.lit(est)))
    return pl.concat(frames)


# ---------------------------------------------------------------- selection and scoring


def criterion_by_season(df: pl.DataFrame) -> pl.DataFrame:
    """Per ``(lam, season)``: the weekly Spearman rows (``weekly_spearman``) of that value's ratings."""
    return pl.concat([weekly_spearman(g).with_columns(lam=pl.lit(lam)) for (lam,), g in df.group_by("lam")])


def choose(crit: pl.DataFrame, seasons: list[int]) -> float:
    """The value with the best lost criterion pooled over ``seasons`` (every (season, week) weighted equally)."""
    if not seasons:
        raise ValueError("no seasons to choose on")
    pooled = crit.filter(pl.col("season").is_in(seasons)).group_by("lam").agg(pl.col("rho").mean())
    return _argmax({_key(lam): rho for lam, rho in pooled.iter_rows()})


def walk_forward_choice(crit: pl.DataFrame, tests: list[int], first: int) -> dict[int, float]:
    """Test season ``S``'s value: :func:`choose` over seasons ``first``..``S - 1`` (never ``S`` or later)."""
    if min(tests) <= first:
        raise ValueError(f"test season {min(tests)} has no earlier season from {first} to choose on")
    return {s: choose(crit, list(range(first, s))) for s in tests}


def recommend(shipped: float, final: float, selected_vs_shipped: dict) -> dict:
    """The decision rule: move off ``shipped`` only if the walk-forward choice beats it (MAE CI below zero)."""
    beats = selected_vs_shipped["ci_below_zero"]  # set at full precision; the json rounds ci95 to 4 places
    value = final if beats else shipped
    return {
        "ridge_lambda": value,
        "change": value != shipped,
        "rule": "change only if the walk-forward choice beats the shipped value on paired walk-forward MAE "
        "((season, week) cluster 95% CI upper bound below zero); the value is then the full-window criterion argmax",
    }


def _paired(a: pl.DataFrame, b: pl.DataFrame, cols: list[str]) -> pl.DataFrame:
    """``a`` and ``b`` on the same games, refusing a dtype mismatch or a game on one side only."""
    if a.schema["game_id"] != b.schema["game_id"]:
        raise TypeError(f"game_id {a.schema['game_id']} vs {b.schema['game_id']}")
    j = a.select("game_id", "season", "week", "margin", *cols).join(
        b.select("game_id", *[pl.col(c).alias(f"_b_{c}") for c in cols]), on="game_id", how="inner"
    )
    if not j.height == a.height == b.height:
        raise RuntimeError(f"paired frames disagree on games: {a.height} vs {b.height}, {j.height} in both")
    return j


def paired_mae(a: pl.DataFrame, b: pl.DataFrame) -> dict:
    """Walk-forward absolute error of ``a`` minus ``b`` on the same games, with its (season, week) cluster 95% CI."""
    j = _paired(a, b, ["pred_margin"])
    m = j["margin"].to_numpy().astype(float)
    d, lo, hi = fp.cluster_ci(
        np.abs(m - j["pred_margin"].to_numpy()), np.abs(m - j["_b_pred_margin"].to_numpy()), fp._clusters(j)
    )
    return {"games": j.height, "dmae": d, "ci95": [lo, hi], "ci_below_zero": hi < 0}


def paired_log_loss(a: pl.DataFrame, b: pl.DataFrame) -> dict:
    """``fit_pregame.paired_log_loss`` on the same games (ties dropped), refusing a game on one side only."""
    _paired(a, b, ["p_home"])
    out = fp.paired_log_loss(a, b)
    if out["games"] != a.filter(pl.col("margin") != 0).height:
        raise RuntimeError(f"paired log loss scored {out['games']} decided games")
    return out


def by_season(a: pl.DataFrame, b: pl.DataFrame) -> dict:
    """Season-level paired MAE of ``a`` minus ``b``: each season's mean, how many favor ``a``, a t interval over them.

    The interval is approximate: it treats the season means as independent and equally weighted, while walk-forward
    constants fit on expanding windows and a shared choice correlate them."""
    j = _paired(a, b, ["pred_margin"])
    per = (
        j.with_columns(
            d=(pl.col("margin") - pl.col("pred_margin")).abs() - (pl.col("margin") - pl.col("_b_pred_margin")).abs()
        )
        .group_by("season")
        .agg(pl.col("d").mean())
        .sort("season")
    )
    d = per["d"].to_numpy()
    g = len(d)
    ci = None  # undefined from one season (and NaN is not JSON)
    if g >= 2:
        half = float(student_t.ppf(0.975, g - 1) * d.std(ddof=1) / np.sqrt(g))
        ci = [float(d.mean()) - half, float(d.mean()) + half]
    return {
        "seasons": g,
        "favor_a": int((d < 0).sum()),
        "mean_of_season_means": float(d.mean()),
        "t_ci95_approx": ci,
        "dmae_by_season": dict(zip([str(s) for s in per["season"]], [float(x) for x in d], strict=True)),
    }


def check_gates(
    walk_forward: dict, names: tuple[str, ...] = ("shipped", "walk_forward_choice", "recommended")
) -> list[str]:
    """The sanity gates the named scores (``fit_pregame.score`` dicts in ``walk_forward``) miss (empty: all pass)."""
    fails = []
    for name in names:
        s = walk_forward[name]
        if not s["mae_market"] < s["mae_hfa_only_market_games"]:  # a flipped spread_line sign fails this
            fails.append(f"{name}: market MAE {s['mae_market']} not below HFA-only {s['mae_hfa_only_market_games']}")
        if not s["dmae_vs_hfa_only_ci95"][1] < 0:
            fails.append(f"{name}: no better than HFA-only: {s['dmae_vs_hfa_only_ci95']}")
        lo, hi = GATES["cal_slope"]
        if not lo <= s["cal_slope"] <= hi:
            fails.append(f"{name}: calibration slope {s['cal_slope']} outside [{lo}, {hi}]")
    return fails


# ---------------------------------------------------------------- report


def plots(wf: dict[str, pl.DataFrame], shipped: str, chosen: pl.DataFrame, table: list[dict], out: Path) -> list[str]:
    """Reliability (shipped value, walk-forward choice, market) and the walk-forward surface over ``GRID``."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    files = []
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--", label="perfect")
    for d, col, label, color in (
        (wf[shipped], "p_home", f"shipped lambda {shipped}", "#1f77b4"),
        (chosen, "p_home", "walk-forward choice", "#2ca02c"),
        (wf[shipped], "p_market", "market spread", "#d62728"),
    ):
        d = d.filter((pl.col("margin") != 0) & pl.col("p_market").is_not_null())
        y, q = (d["margin"] > 0).cast(pl.Float64).to_numpy(), d[col].to_numpy()
        t = calibration_table(y, q, n_bins=10)
        ax.plot(t["mean_pred"], t["mean_actual"], marker="o", ms=4, color=color, label=f"{label} (ECE {ece(y, q):.3f})")
        if col == "p_market":  # only the market's bin counts, to keep the chart readable
            for r in t.iter_rows(named=True):
                ax.annotate(
                    str(r["n"]), (r["mean_pred"], r["mean_actual"]), fontsize=6, color=color, xytext=(3, -8),
                    textcoords="offset points",
                )  # fmt: skip
    ax.set(
        xlabel="predicted home win probability",
        ylabel="observed home win rate",
        title="NFL ratings ridge: walk-forward reliability\n(regular season; ties and games without a line dropped)",
    )
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    files.append("reliability_ridge_lambda.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)

    lams = [r["ridge_lambda"] for r in table]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 4.2))
    a1.plot(lams, [r["criterion"] for r in table], marker="o")
    a1.set(xscale="log", xlabel="ridge_lambda", ylabel="mean weekly Spearman (weeks 6+)", title="lost criterion")
    d = np.array([r["dmae_vs_shipped"] for r in table])
    lo = np.array([r["dmae_vs_shipped_ci95"][0] for r in table])
    hi = np.array([r["dmae_vs_shipped_ci95"][1] for r in table])
    a2.errorbar(lams, d, yerr=np.vstack([d - lo, hi - d]), fmt="o", capsize=3)
    a2.axhline(0, color="#999", lw=1, ls="--")
    a2.set(
        xscale="log",
        xlabel="ridge_lambda",
        ylabel="walk-forward MAE minus shipped (points)",
        title="pregame MAE, (season, week) cluster 95% CI",
    )
    for ax in (a1, a2):
        ax.axvline(float(shipped), color="#1f77b4", lw=1, ls=":")
    fig.tight_layout()
    files.append("surface_ridge_lambda.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)
    return files


def decide(df: pl.DataFrame, grid: tuple[float, ...], tests: list[int], first: int, last: int, shipped: float) -> dict:
    """The decision rule replayed on one estimator's games and one grid: the walk-forward choice, its paired MAE
    against the shipped value, the full-window criterion argmax, and the value the rule recommends."""
    sub = df.filter(pl.col("lam").is_in(list(grid)))
    crit = criterion_by_season(sub)
    picks = walk_forward_choice(crit, tests, first)
    wf = {
        _key(lam): fp.walk_forward(sub.filter(pl.col("lam") == lam), tests, first, None, totals=False, buckets=False)
        for lam in {shipped, *picks.values()}
    }
    chosen = pl.concat([wf[_key(lam)].filter(pl.col("season") == s) for s, lam in picks.items()])
    final = choose(crit, list(range(first, last + 1)))
    cmp = paired_mae(chosen, wf[_key(shipped)])
    return {
        "grid": list(grid),
        "walk_forward_choice": {str(s): lam for s, lam in picks.items()},
        "choice_vs_shipped_mae": cmp,
        "criterion_argmax_full_window": final,
        "recommends": recommend(shipped, final, cmp)["ridge_lambda"],
    }


def _mean_scale(built: dict, lam: float) -> dict:
    """``scale_vs_raw`` averaged over the seasons, per ``SCALE_WEEKS`` week, for one value."""
    per = [info["adj_vs_raw_net"][_key(lam)] for _, info in built.values()]
    return {tag: {stat: float(np.mean([p[tag][stat] for p in per])) for stat in ("corr", "slope")} for tag in per[0]}


def run(args: argparse.Namespace) -> dict:
    shipped = RatingsConfig().ridge_lambda
    if shipped not in PRESET_GRID:
        raise RuntimeError(f"the shipped ridge_lambda {shipped:g} is not in PRESET_GRID {PRESET_GRID}")
    built = {
        s: season_frame(s, args.work, cache=True, estimators=("production", "free"))
        for s in range(args.first, args.last + 1)
    }
    both = pl.concat([f for f, _ in built.values()])
    df = both.filter(pl.col("est") == "production")
    tests = list(range(args.first_test, args.last + 1))
    crit = criterion_by_season(df)
    wf = {
        _key(lam): fp.walk_forward(
            df.filter(pl.col("lam") == lam), tests, args.first, None, totals=False, buckets=False
        )
        for lam in GRID
    }
    picks = walk_forward_choice(crit, tests, args.first)
    chosen = pl.concat([wf[_key(lam)].filter(pl.col("season") == s) for s, lam in picks.items()])
    sk = _key(shipped)
    table = []
    for lam in GRID:
        p = wf[_key(lam)]
        cmp = paired_mae(p, wf[sk])
        table.append(
            {
                "ridge_lambda": lam,
                "criterion": float(crit.filter(pl.col("lam") == lam)["rho"].mean()),  # type: ignore[arg-type]
                "criterion_test_seasons": float(
                    crit.filter((pl.col("lam") == lam) & pl.col("season").is_in(tests))["rho"].mean()  # type: ignore[arg-type]
                ),
                **{f"wf_{k}": v for k, v in fp.score(p).items() if not isinstance(v, list)},
                "dmae_vs_shipped": cmp["dmae"],
                "dmae_vs_shipped_ci95": cmp["ci95"],
                "dlog_loss_vs_shipped": paired_log_loss(p, wf[sk])["dlog_loss"],
                "mean_adj_vs_raw_net": _mean_scale(built, lam),
            }
        )
    # sensitivity: one slope per games bucket (fit_pregame's GAME_BUCKETS) instead of the flat slope, in case a
    # heavier penalty only stands in for a slope that should grow with the games behind a rating
    wf_b = {
        _key(lam): fp.walk_forward(df.filter(pl.col("lam") == lam), tests, args.first, None, totals=False, buckets=True)
        for lam in {shipped, *picks.values()}
    }
    chosen_b = pl.concat([wf_b[_key(lam)].filter(pl.col("season") == s) for s, lam in picks.items()])
    final = choose(crit, list(range(args.first, args.last + 1)))
    selected_vs_shipped = paired_mae(chosen, wf[sk])
    rec = recommend(shipped, final, selected_vs_shipped)
    # decided on the correlation as the json records it (4 places), so a reader can replay it
    rec_corr = round(_mean_scale(built, rec["ridge_lambda"])["week_last"]["corr"], 4)
    rec |= {"noop_corr": rec_corr, "noop_corr_threshold": NOOP_CORR, "noop_corr_flag": rec_corr >= NOOP_CORR}
    result: dict = {
        "shipped": shipped,
        "grid": list(GRID),
        "preset_grid": list(PRESET_GRID),
        "amendments": AMENDMENTS,
        # the rule on each (estimator, grid): free/preset_grid is the rule as written, before both amendments
        "amendment_sensitivity": {
            f"{est}/{gname}": decide(both.filter(pl.col("est") == est), grid, tests, args.first, args.last, shipped)
            for est in ("free", "production")
            for gname, grid in (("preset_grid", PRESET_GRID), ("grid", GRID))
        },
        "seasons": [args.first, args.last],
        "walk_forward_test_seasons": [tests[0], tests[-1]],
        "games": df.filter(pl.col("lam") == shipped).height,
        "plays_by_season": {str(s): info for s, (_, info) in built.items()},
        "criterion_weeks": f"{CRITERION_FIRST_WEEK}+",
        "criterion_argmax_full_window": final,
        "criterion_argmax_by_season": {str(s): choose(crit, [s]) for s in range(args.first, args.last + 1)},
        "walk_forward_choice": {str(s): lam for s, lam in picks.items()},
        "walk_forward": {
            "shipped": fp.score(wf[sk]),
            "walk_forward_choice": fp.score(chosen),
            "recommended": fp.score(wf[_key(rec["ridge_lambda"])]),
            "choice_vs_shipped_mae": selected_vs_shipped,
            "choice_vs_shipped_log_loss": paired_log_loss(chosen, wf[sk]),
            "choice_vs_shipped_by_season": by_season(chosen, wf[sk]),
            "choice_vs_shipped_mae_slope_by_games": paired_mae(chosen_b, wf_b[sk]),
            "by_value": table,
        },
        "recommendation": rec,
    }
    if args.oos:
        oos, plays = season_frame(args.oos, args.work, cache=False)
        result["out_of_sample"] = {"season": args.oos, "games": 0, "plays": plays}
        if oos.height:
            fit = df.filter(pl.col("season").is_between(args.first, args.last))
            preds = {}
            for tag, lam in (("shipped", shipped), ("criterion_argmax", final)):
                c = fp.fit_constants(fit.filter(pl.col("lam") == lam), totals=False, buckets=False)
                preds[tag] = fp.predict(oos.filter(pl.col("lam") == lam), c)
                result["out_of_sample"][tag] = {"ridge_lambda": lam, **fp.score(preds[tag])}
            o = preds["shipped"]
            result["out_of_sample"] |= {
                "games": o.height,
                "through_week": int(o["week"].max() or 0),  # type: ignore[arg-type]
                "argmax_vs_shipped_mae": paired_mae(preds["criterion_argmax"], o),
                "argmax_vs_shipped_log_loss": paired_log_loss(preds["criterion_argmax"], o),
                # reported, never blocking: a partial season is too small to fail a run on
                "gates_failed": check_gates(result["out_of_sample"], ("shipped", "criterion_argmax")),
            }
    if not args.no_plots:
        result["plots"] = plots(wf, sk, chosen, table, args.work)
    return result


def config_hash() -> str:
    """The values the ratings read from ``nfl_prediction_constants``: ``RatingsConfig``'s defaults, ``NFL_SEASON_HFA``
    and ``season_hfa_prior``'s source. Unlike a file hash it ignores the module's comments, which cite this script."""
    import inspect

    from sportsdataverse.nfl.nfl_prediction_constants import NFL_SEASON_HFA

    text = repr(RatingsConfig()) + repr(sorted(NFL_SEASON_HFA.items())) + inspect.getsource(season_hfa_prior)
    return _sha12(text.encode("utf-8"))


def provenance() -> dict:
    """``fit_pregame.provenance`` with this script's fields, and the hash and git state of the code it depends on."""

    import importlib

    # import_module, not `import ... as`: sportsdataverse.nfl exports a function named nfl_ratings that shadows
    # the submodule attribute
    nfl_ratings = importlib.import_module("sportsdataverse.nfl.nfl_ratings")
    common_ratings = importlib.import_module("sportsdataverse._common.ratings")
    npc = importlib.import_module("sportsdataverse.nfl.nfl_prediction_constants")

    def dirty(*paths: str) -> bool:
        st = subprocess.run(["git", "status", "--porcelain", "--", *paths], cwd=REPO, capture_output=True, text=True)
        if st.returncode != 0:  # no repository to compare with: refuse rather than record "unmodified"
            raise RuntimeError(f"git status failed ({st.returncode}): {st.stderr.strip()}")
        return bool(st.stdout.strip())

    # the modules that ran must be this checkout's, or the hashes below describe code that did not run
    for mod in (fp, nfl_ratings, common_ratings, npc):
        if not Path(mod.__file__ or "").resolve().is_relative_to(REPO.resolve()):
            raise RuntimeError(f"{mod.__name__} imported from {mod.__file__}, outside {REPO}")
    base = fp.provenance()
    if not base["git_head"]:
        raise RuntimeError("no git HEAD: the run cannot record which revision it ran")
    return base | {
        "script_modified_vs_head": dirty(Path(__file__).relative_to(REPO).as_posix()),
        "script_sha256_12": CODE_TAG,
        "dependencies_sha256_12": {p: _sha12((REPO / p).read_bytes()) for p in DEPENDENCIES},
        "dependencies_modified_vs_head": dirty(*DEPENDENCIES),
        "config_sha256_12": config_hash(),
    }


def write_pair(text: str) -> None:
    """Swap in the json and its sha256 sidecar together; on a failure put the previous pair back."""
    side = OUT_JSON.with_name(OUT_JSON.name + ".sha256")
    sidecar = f"{hashlib.sha256(text.encode('utf-8')).hexdigest()}  {OUT_JSON.name}\n"
    old = {p: p.read_bytes() if p.exists() else None for p in (OUT_JSON, side)}
    staged = [(p.with_name(p.name + ".tmp"), p, t) for p, t in ((OUT_JSON, text), (side, sidecar))]
    replaced: list[Path] = []
    try:
        for tmp, _, t in staged:
            tmp.write_text(t, encoding="utf-8", newline="\n")
        for tmp, p, _ in staged:
            os.replace(tmp, p)
            replaced.append(p)
    except OSError:
        # only a destination already swapped is put back, and by a swap too: an untouched one is never rewritten
        for tmp, p, _ in staged:
            try:
                tmp.unlink(missing_ok=True)
                if p in replaced:
                    if old[p] is None:
                        p.unlink(missing_ok=True)
                    else:
                        bak = p.with_name(p.name + ".bak")
                        bak.write_bytes(old[p])  # type: ignore[arg-type]
                        os.replace(bak, p)
            except OSError as cleanup:  # reported, never allowed to hide the original failure
                _log(f"could not restore {p}: {cleanup}")
        raise


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("reproduce", help="re-derive the lost 2023 fit from the committed fixtures")
    r = sub.add_parser("run", help="score every GRID value walk-forward on 2006-2025")
    r.add_argument("--first", type=int, default=CANONICAL["first"])
    r.add_argument("--last", type=int, default=CANONICAL["last"])
    r.add_argument("--first-test", type=int, default=CANONICAL["first_test"])
    r.add_argument(
        "--oos",
        type=int,
        default=CANONICAL["oos"],
        help="season scored with constants fit on --first..--last (0: skip; any other window writes a dry run)",
    )
    r.add_argument("--work", type=Path, default=DEFAULT_WORK, help="cache + plots (gitignored)")
    r.add_argument("--no-plots", action="store_true")
    r.add_argument("--no-write", action="store_true", help="write a dry-run json under --work instead")
    args = ap.parse_args(argv)
    rep = reproduce()
    _log("lost 2023 fit: " + json.dumps(fp._round(rep)))
    if args.cmd == "reproduce":
        return 0
    if not (args.first < args.first_test <= args.last and (args.oos == 0 or args.oos > args.last)):
        ap.error("need --first < --first-test <= --last, and --oos 0 or a season after --last")
    if not args.no_plots:
        try:
            import matplotlib  # noqa: F401
        except ImportError:
            ap.error("the plots need matplotlib (uv sync --all-extras), or pass --no-plots")
    args.work.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    payload = {"provenance": provenance(), "lost_2023_fit_reproduced": rep, **run(args)}
    fails = check_gates(payload["walk_forward"])
    payload["gates"] = {"limits": {k: list(v) for k, v in GATES.items()}, "failed": fails}
    _log(
        f"elapsed {time.time() - t0:.0f}s; recommendation {payload['recommendation']}; gates failed: {fails or 'none'}"
    )
    text = json.dumps(fp._round(payload), indent=2, sort_keys=True) + "\n"
    # the committed json is the canonical run only: its window and a scored out-of-sample season
    canonical = all(getattr(args, k) == v for k, v in CANONICAL.items()) and payload.get("out_of_sample", {}).get(
        "games", 0
    )
    if fails or args.no_write or not canonical:
        path = args.work / "ridge_lambda_constants.dryrun.json"
        path.write_text(text, encoding="utf-8", newline="\n")
        why = "gates failed" if fails else "--no-write" if args.no_write else "not the canonical window and OOS season"
        _log(f"not written to {OUT_JSON.name} ({why}); see {path}")
        return 1 if fails else 0
    write_pair(text)
    _log(f"wrote {OUT_JSON}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
