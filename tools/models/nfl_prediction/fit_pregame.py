"""Fit the NFL closed-form pregame constants: margin, home win probability and (spine only) total.

The model, as :mod:`sportsdataverse.nfl.nfl_market` and Game on Paper apply it::

    margin = points_per_net * (home_rating - away_rating) + hfa * (not neutral)
    P(home win) = Phi(margin / margin_sd)
    total = avg_total + total_scale * (home_off + away_def + away_off + home_def)      (spine only)

Two rating inputs, each fit on its own scale (a constant fit on one rating means nothing on the other):

* ``summaries``: the NFL team summaries' ``net_adj_epa`` (nfl-data stage 06), the number Game on Paper's pregame
  page reads. Rebuilt as of each game with :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` on the season's
  regular-season ``nfl_model_pbp`` plays from earlier weeks only. ``run`` first checks that the end-of-season
  rebuild equals the published table, so the fit sees exactly the input the site will feed it.
* ``spine``: the published ``nfl_ratings_weekly`` vintages (``adj_net``, as of week ``W``'s first kickoff), the
  input ``NFL_CONSTANTS`` is applied to.

Pregame only: a game in week ``w`` gets the rating built from weeks ``< w`` (a playoff game: the whole regular
season), and both teams need two or more earlier regular-season games that season (the team summaries rate no team
with fewer). Walk-forward by season: test season ``S`` is scored with constants fit on earlier seasons only, under
two pre-registered windows (every earlier season from ``--first``, or the trailing five); the window with the lower
pooled walk-forward log loss is the one the final constants use, fit on every season of that window through
``--last``. The current season's games so far are scored once with the final constants (never fit on).

``reproduce`` (offline) re-derives ``NFL_CONSTANTS["modern"]`` from the committed 2023 fixtures, the fit whose
script was lost (``docs/docs/architecture/model-lineage.md``): 2023 weeks 5-18, ``efficiency_ratings`` as of each
week, 208 games.

Usage::

    uv run python tools/models/nfl_prediction/fit_pregame.py reproduce
    uv run python tools/models/nfl_prediction/fit_pregame.py run              # 2006-2025, scores 2026 so far
    uv run python tools/models/nfl_prediction/fit_pregame.py run --first 2023 --last 2025 --first-test 2025 --no-write
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize
from scipy.stats import norm

from sportsdataverse._common.metrics import brier_score, calibration_table, log_loss_score
from sportsdataverse.wexp.scoring import ece

HERE = Path(__file__).parent
FIXTURES = HERE.parents[2] / "tests" / "fixtures" / "nfl_prediction"
OUT_JSON = HERE / "pregame_constants.json"
DEFAULT_WORK = HERE.parents[1] / "models" / "local" / "nfl_pregame"  # gitignored
SUMMARIES_URL = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "nfl_team_summaries/team_summaries_{season}.parquet"
)
WINDOWS: dict[str, int | None] = {"expanding": None, "trailing5": 5}
MIN_PRIOR_GAMES = 2
N_BOOT, SEED = 2000, 7


def _log(msg: str) -> None:
    print(msg, flush=True)


# ---------------------------------------------------------------- fit / predict


def fit_constants(df: pl.DataFrame, *, totals: bool) -> dict[str, float]:
    """OLS ``margin ~ points_per_net * diff + hfa * home`` (no intercept); ``margin_sd`` = residual std (ddof 0)."""
    x = np.column_stack([df["diff"].to_numpy(), df["home"].to_numpy()])
    y = df["margin"].to_numpy().astype(float)
    coef, *_ = np.linalg.lstsq(x, y, rcond=None)
    out = {"points_per_net": float(coef[0]), "hfa": float(coef[1]), "margin_sd": float((y - x @ coef).std())}
    if totals:
        t = np.column_stack([np.ones(df.height), df["matchup_sum"].to_numpy()])
        tc, *_ = np.linalg.lstsq(t, df["total"].to_numpy().astype(float), rcond=None)
        out |= {"avg_total": float(tc[0]), "total_scale": float(tc[1])}
    return out


def predict(df: pl.DataFrame, c: dict[str, float]) -> pl.DataFrame:
    """Add ``pred_margin``, ``p_home``, ``p_market`` (and ``pred_total`` when ``c`` has totals)."""
    out = df.with_columns(pred_margin=c["points_per_net"] * pl.col("diff") + c["hfa"] * pl.col("home"))
    out = out.with_columns(
        p_home=pl.Series(norm.cdf(out["pred_margin"].to_numpy() / c["margin_sd"])),
        # the market's spread through the same Gaussian, for a like-for-like Brier
        p_market=pl.Series(norm.cdf(out["spread_line"].fill_null(np.nan).to_numpy() / c["margin_sd"])),
    ).with_columns(pl.when(pl.col("spread_line").is_null()).then(None).otherwise(pl.col("p_market")).alias("p_market"))
    if "avg_total" in c:
        out = out.with_columns(pred_total=c["avg_total"] + c["total_scale"] * pl.col("matchup_sum"))
    return out


def train_seasons(test: int, first: int, window: int | None) -> list[int]:
    """Seasons a test season's constants are fit on: strictly earlier, from ``first`` (or the trailing ``window``)."""
    lo = first if window is None else max(first, test - window)
    return list(range(lo, test))


def walk_forward(df: pl.DataFrame, tests: list[int], first: int, window: int | None, *, totals: bool) -> pl.DataFrame:
    """Score each test season with constants fit on earlier seasons only."""
    frames = []
    for s in tests:
        seasons = train_seasons(s, first, window)
        assert seasons and max(seasons) < s, (s, seasons)
        c = fit_constants(df.filter(pl.col("season").is_in(seasons)), totals=totals)
        frames.append(predict(df.filter(pl.col("season") == s), c).with_columns(**{k: pl.lit(v) for k, v in c.items()}))
    return pl.concat(frames)


# ---------------------------------------------------------------- metrics


def calibration_slope(y: np.ndarray, p: np.ndarray) -> tuple[float, float]:
    """Logistic recalibration ``y ~ a + b * logit(p)``: (intercept, slope); slope 1 = calibrated spread."""
    z = np.log(np.clip(p, 1e-6, 1 - 1e-6) / (1 - np.clip(p, 1e-6, 1 - 1e-6)))

    def nll(ab: np.ndarray) -> float:
        q = np.clip(1 / (1 + np.exp(-(ab[0] + ab[1] * z))), 1e-12, 1 - 1e-12)
        return float(-(y * np.log(q) + (1 - y) * np.log(1 - q)).sum())

    a, b = minimize(nll, np.array([0.0, 1.0]), method="Nelder-Mead", options={"xatol": 1e-8, "fatol": 1e-10}).x
    return float(a), float(b)


def cluster_ci(err_a: np.ndarray, err_b: np.ndarray, clusters: np.ndarray) -> tuple[float, float, float]:
    """Mean of ``err_a - err_b`` and its 95% CI from a (season, week) cluster bootstrap."""
    d = err_a - err_b
    keys, inv = np.unique(clusters, return_inverse=True)
    sums, ns = np.bincount(inv, weights=d), np.bincount(inv)
    idx = np.random.default_rng(SEED).integers(0, len(keys), size=(N_BOOT, len(keys)))
    boot = sums[idx].sum(1) / ns[idx].sum(1)
    lo, hi = np.percentile(boot, [2.5, 97.5])
    return float(d.mean()), float(lo), float(hi)


def score(p: pl.DataFrame) -> dict[str, object]:
    """MAE (vs market and an HFA-only baseline), Brier, log loss, ECE and calibration slope on one prediction set."""
    m = p["margin"].to_numpy().astype(float)
    err = np.abs(m - p["pred_margin"].to_numpy())
    clusters = (p["season"] * 100 + p["week"]).to_numpy()
    out: dict[str, object] = {
        "games": p.height,
        "mae": float(err.mean()),
        "rmse": float(np.sqrt(((m - p["pred_margin"].to_numpy()) ** 2).mean())),
    }
    hfa_only = np.abs(m - p["hfa"].to_numpy() * p["home"].to_numpy())
    out["mae_hfa_only"] = float(hfa_only.mean())
    mk = p.filter(pl.col("spread_line").is_not_null())
    if mk.height:
        mm = mk["margin"].to_numpy().astype(float)
        e_mod, e_mkt = np.abs(mm - mk["pred_margin"].to_numpy()), np.abs(mm - mk["spread_line"].to_numpy())
        d, lo, hi = cluster_ci(e_mod, e_mkt, (mk["season"] * 100 + mk["week"]).to_numpy())
        out |= {
            "market_games": mk.height,
            "mae_model_on_market_games": float(e_mod.mean()),
            "mae_market": float(e_mkt.mean()),
            "dmae_vs_market": d,
            "dmae_vs_market_ci95": [lo, hi],
        }
    d, lo, hi = cluster_ci(err, hfa_only, clusters)
    out |= {"dmae_vs_hfa_only": d, "dmae_vs_hfa_only_ci95": [lo, hi]}
    decided = p.filter(pl.col("margin") != 0)  # ties (rare) have no winner to score
    y, q = (decided["margin"] > 0).cast(pl.Float64).to_numpy(), decided["p_home"].to_numpy()
    a, b = calibration_slope(y, q)
    out |= {
        "decided_games": decided.height,
        "brier": brier_score(y, q),
        "log_loss": log_loss_score(y, q),
        "ece": ece(y, q),
        "cal_intercept": a,
        "cal_slope": b,
        "winner_accuracy": float(((q >= 0.5) == (y == 1)).mean()),
    }
    dm = decided.filter(pl.col("p_market").is_not_null())
    if dm.height:
        ym = (dm["margin"] > 0).cast(pl.Float64).to_numpy()
        out |= {
            "brier_model_on_market_games": brier_score(ym, dm["p_home"].to_numpy()),
            "brier_market": brier_score(ym, dm["p_market"].to_numpy()),
            "ece_market": ece(ym, dm["p_market"].to_numpy()),
        }
    if "pred_total" in p.columns:
        tk = p.filter(pl.col("total_line").is_not_null())
        out |= {
            "mae_total": float((p["total"] - p["pred_total"]).abs().mean()),
            "mae_total_market": float((tk["total"] - tk["total_line"]).abs().mean()),
        }
    return {
        k: (round(v, 4) if isinstance(v, float) else [round(x, 4) for x in v] if isinstance(v, list) else v)
        for k, v in out.items()
    }


# ---------------------------------------------------------------- data (network)


def load_games(seasons: list[int]) -> pl.DataFrame:
    """One row per regular-season or playoff game, with the prior-REG-games count of each team that season."""
    from sportsdataverse.nfl import load_nfl_schedule

    s = load_nfl_schedule(seasons).filter(pl.col("result").is_not_null())
    g = s.select(
        pl.col("game_id").cast(pl.Utf8),
        "season",
        "week",
        post=pl.col("game_type") != "REG",
        home_team="home_team",
        away_team="away_team",
        home=(pl.col("location") != "Neutral").cast(pl.Float64),
        margin=pl.col("result").cast(pl.Float64),
        total=pl.col("total").cast(pl.Float64),
        spread_line=pl.col("spread_line").cast(pl.Float64),
        total_line=pl.col("total_line").cast(pl.Float64),
    )
    long = pl.concat([g.filter(~pl.col("post")).select("season", "week", team=c) for c in ("home_team", "away_team")])
    prior = []
    for side in ("home_team", "away_team"):
        n = (
            g.select("game_id", "season", "week", team=side)
            .join(long, on=["season", "team"], suffix="_r")
            .filter(pl.col("week_r") < pl.col("week"))
            .group_by("game_id")
            .agg(pl.len().alias(f"{side}_prior"))
        )
        prior.append(n)
    g = g.join(prior[0], on="game_id", how="left").join(prior[1], on="game_id", how="left").fill_null(0)
    return g.filter((pl.col("home_team_prior") >= MIN_PRIOR_GAMES) & (pl.col("away_team_prior") >= MIN_PRIOR_GAMES))


def summaries_ratings(season: int, cutoffs: list[int], *, check_published: bool) -> pl.DataFrame:
    """Team summaries ``net_adj_epa`` as of each cutoff week (regular-season plays with ``week < cutoff`` only)."""
    from sportsdataverse.nfl import load_nfl_model_pbp, nfl_adjusted_epa_ledger

    pbp = load_nfl_model_pbp([season]).filter(pl.col("season_type") == "REG")
    rows = []
    for w in cutoffs:
        prior = pbp.filter(pl.col("week") < w)
        assert prior.height and prior["week"].max() < w  # type: ignore[operator]
        led = nfl_adjusted_epa_ledger(prior, influence=False)
        rows.append(
            led.group_by("team_id").agg(pl.col("net_adj_epa").first().alias("net")).with_columns(cutoff=pl.lit(w))
        )
    out = pl.concat(rows).select(pl.lit(season).alias("season"), "cutoff", team="team_id", net="net")
    if check_published:
        from sportsdataverse._codegen_runtime import _fetch_release_parquet

        pub = np.sort(_fetch_release_parquet(SUMMARIES_URL.format(season=season))["net_adj_epa"].to_numpy())
        full = np.sort(out.filter(pl.col("cutoff") == max(cutoffs))["net"].to_numpy())
        # published ids are ESPN ints, the rebuild's are abbreviations: compare the 32 values, sorted
        assert len(pub) == len(full) and float(np.abs(pub - full).max()) < 1e-9, (
            f"{season}: rebuild != published team summaries"
        )
    return out


def spine_ratings(season: int) -> pl.DataFrame:
    """Published ``nfl_ratings_weekly`` vintages (``as_of_week`` W holds games strictly before week W)."""
    from sportsdataverse.nfl import load_nfl_ratings_weekly

    v = load_nfl_ratings_weekly([season])
    return v.select(
        pl.col("season").cast(pl.Int64),
        pl.col("as_of_week").cast(pl.Int64).alias("cutoff"),
        team="team_id",
        net="adj_net",
        off="adj_off_epa",
        dfn="adj_def_epa",
    )


def attach(games: pl.DataFrame, ratings: pl.DataFrame) -> pl.DataFrame:
    """Each team's latest rating with ``cutoff <= game week`` (built from weeks < cutoff <= week: pregame)."""
    r = ratings.with_columns(pl.col("season").cast(pl.Int64), pl.col("cutoff").cast(pl.Int64)).sort("cutoff")
    g = games.with_columns(pl.col("season").cast(pl.Int64), pl.col("week").cast(pl.Int64)).sort("week")
    for side, tag in (("home_team", "h"), ("away_team", "a")):
        assert g.schema[side] == r.schema["team"]
        rr = r.rename(
            {c: f"{tag}_{c}" for c in r.columns if c not in ("season", "team", "cutoff")} | {"cutoff": f"{tag}_cutoff"}
        )
        g = g.join_asof(
            rr,
            left_on="week",
            right_on=f"{tag}_cutoff",
            by_left=["season", side],
            by_right=["season", "team"],
            strategy="backward",
            check_sortedness=False,  # both sides are sorted on the asof key above
        ).drop("team", strict=False)
    g = g.with_columns(diff=pl.col("h_net") - pl.col("a_net"))
    if "h_off" in g.columns:
        g = g.with_columns(matchup_sum=pl.col("h_off") + pl.col("a_dfn") + pl.col("a_off") + pl.col("h_dfn"))
    assert (g["h_cutoff"] <= g["week"]).all() and (g["a_cutoff"] <= g["week"]).all()  # leakage guard
    return g


def build(seasons: list[int], kind: str, work: Path, *, check_published: bool) -> pl.DataFrame:
    """Games with as-of ratings for ``kind`` (``summaries`` / ``spine``), cached per season under ``work``."""
    work.mkdir(parents=True, exist_ok=True)
    frames = []
    for s in seasons:
        path = work / f"{kind}_{s}.parquet"
        if not path.exists():
            t0 = time.time()
            games = load_games([s])
            if kind == "summaries":
                reg_max = int(games.filter(~pl.col("post"))["week"].max() or 0)
                ratings = summaries_ratings(
                    s, list(range(MIN_PRIOR_GAMES + 1, reg_max + 2)), check_published=check_published
                )
            else:
                ratings = spine_ratings(s)
            attach(games, ratings).write_parquet(path)
            _log(f"  {kind} {s}: {time.time() - t0:.1f}s")
        frames.append(pl.read_parquet(path))
    df = pl.concat(frames, how="diagonal_relaxed")
    missing = df.filter(pl.col("diff").is_null())
    assert missing.height == 0, (
        f"{kind}: {missing.height} games without both ratings, e.g. {missing['game_id'].head(3).to_list()}"
    )
    return df


# ---------------------------------------------------------------- the lost 2023 fit


def reproduce_lost_fit() -> dict[str, float]:
    """Re-derive ``NFL_CONSTANTS['modern']`` from the committed 2023 fixtures (offline)."""
    from sportsdataverse.nfl.nfl_ratings import efficiency_ratings

    pbp = pl.read_parquet(FIXTURES / "pbp_2023_sample.parquet")
    res = pl.read_parquet(FIXTURES / "results_2023.parquet")
    frames = []
    for w in range(5, 19):
        r = efficiency_ratings(pbp.filter(pl.col("week") < w)).select(
            team="team_id", net="adj_net", off="adj_off_epa", dfn="adj_def_epa"
        )
        g = res.filter(pl.col("week") == w)
        for side, tag in (("home_team_id", "h"), ("away_team_id", "a")):
            g = g.join(r.rename({c: f"{tag}_{c}" for c in ("net", "off", "dfn")}), left_on=side, right_on="team")
        frames.append(g)
    d = pl.concat(frames).select(
        diff=pl.col("h_net") - pl.col("a_net"),
        home=(~pl.col("neutral_site").cast(pl.Boolean)).cast(pl.Float64),
        margin=(pl.col("home_score") - pl.col("away_score")).cast(pl.Float64),
        total=(pl.col("home_score") + pl.col("away_score")).cast(pl.Float64),
        matchup_sum=pl.col("h_off") + pl.col("a_dfn") + pl.col("a_off") + pl.col("h_dfn"),
    )
    assert d.height == 208, d.height
    return fit_constants(d, totals=True)


# ---------------------------------------------------------------- report


def plots(preds: pl.DataFrame, kind: str, out: Path) -> list[str]:
    """Reliability diagram (model vs market, ECE annotated) and binned margin calibration."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    files = []
    d = preds.filter((pl.col("margin") != 0) & pl.col("p_market").is_not_null())
    y = (d["margin"] > 0).cast(pl.Float64).to_numpy()
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    ax.plot([0, 1], [0, 1], color="#999", lw=1, ls="--", label="perfect")
    for col, label, color in (("p_home", "model", "#1f77b4"), ("p_market", "market spread", "#d62728")):
        t = calibration_table(y, d[col].to_numpy(), n_bins=10)
        ax.plot(
            t["mean_pred"],
            t["mean_actual"],
            marker="o",
            color=color,
            label=f"{label} (ECE {ece(y, d[col].to_numpy()):.3f})",
        )
        for r in t.iter_rows(named=True):
            ax.annotate(
                str(r["n"]),
                (r["mean_pred"], r["mean_actual"]),
                fontsize=6,
                color=color,
                xytext=(3, -8),
                textcoords="offset points",
            )
    ax.set(
        xlabel="predicted home win probability",
        ylabel="observed home win rate",
        title=f"NFL pregame, {kind} input: walk-forward reliability\n(bin counts beside points; ties dropped)",
    )
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    files.append(f"reliability_{kind}.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)

    b = (
        preds.with_columns(bin=(pl.col("pred_margin") / 3).round() * 3)
        .group_by("bin")
        .agg(
            pred=pl.col("pred_margin").mean(),
            act=pl.col("margin").mean(),
            n=pl.len(),
            se=pl.col("margin").std() / pl.len().sqrt(),
        )
        .filter(pl.col("n") >= 20)
        .sort("bin")
    )
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    lim = float(b["pred"].abs().max() or 10) + 3
    ax.plot([-lim, lim], [-lim, lim], color="#999", lw=1, ls="--", label="perfect")
    ax.errorbar(b["pred"], b["act"], yerr=1.96 * b["se"], fmt="o", color="#1f77b4", label="model (mean, 95% CI)")
    ax.set(
        xlabel="predicted home margin (3-point bins, n >= 20)",
        ylabel="mean actual home margin",
        title=f"NFL pregame, {kind} input: walk-forward margin calibration",
    )
    ax.legend(loc="upper left", fontsize=8)
    fig.tight_layout()
    files.append(f"margin_calibration_{kind}.png")
    fig.savefig(out / files[-1], dpi=130)
    plt.close(fig)
    return files


def run_input(kind: str, args: argparse.Namespace) -> dict[str, object]:
    """Walk-forward both windows, choose by log loss, fit the final constants, score the current season once."""
    totals = kind == "spine"
    seasons = list(range(args.first, args.last + 1))
    df = build(seasons, kind, args.work, check_published=kind == "summaries")
    tests = list(range(args.first_test, args.last + 1))
    wf = {w: walk_forward(df, tests, args.first, n, totals=totals) for w, n in WINDOWS.items()}
    wf_scores = {w: score(p) for w, p in wf.items()}
    window = min(wf_scores, key=lambda w: wf_scores[w]["log_loss"])  # type: ignore[arg-type,return-value]
    final_seasons = train_seasons(args.last + 1, args.first, WINDOWS[window])
    final = fit_constants(df.filter(pl.col("season").is_in(final_seasons)), totals=totals)
    per_season = [{"season": s, **score(wf[window].filter(pl.col("season") == s))} for s in tests]
    result: dict[str, object] = {
        "constants": {k: round(v, 4) for k, v in final.items()},
        "window": window,
        "fit_seasons": [final_seasons[0], final_seasons[-1]],
        "fit_games": df.filter(pl.col("season").is_in(final_seasons)).height,
        "walk_forward_test_seasons": [tests[0], tests[-1]],
        "walk_forward": wf_scores,
        "walk_forward_by_season": per_season,
        "by_week": {
            label: score(wf[window].filter(cond))
            for label, cond in (
                ("weeks_3_5", (pl.col("week") <= 5) & ~pl.col("post")),
                ("weeks_6_plus", (pl.col("week") > 5) & ~pl.col("post")),
                ("playoffs", pl.col("post")),
            )
            if wf[window].filter(cond).height
        },
    }
    if args.oos:
        oos = build([args.oos], kind, args.work / "oos", check_published=False)
        result["out_of_sample"] = {
            "season": args.oos,
            "through_week": int(oos["week"].max() or 0),
            **score(predict(oos, final).with_columns(**{k: pl.lit(v) for k, v in final.items()})),
        }
    if not args.no_plots:
        args.work.mkdir(parents=True, exist_ok=True)
        result["plots"] = plots(wf[window], kind, args.work)
    return result


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("reproduce", help="re-derive NFL_CONSTANTS['modern'] from the committed 2023 fixtures")
    r = sub.add_parser("run", help="walk-forward fit for both inputs")
    r.add_argument("--first", type=int, default=2006)
    r.add_argument("--last", type=int, default=2025)
    r.add_argument("--first-test", type=int, default=2011)
    r.add_argument("--oos", type=int, default=2026, help="season scored once with the final constants (0: skip)")
    r.add_argument("--inputs", nargs="+", default=["summaries", "spine"], choices=["summaries", "spine"])
    r.add_argument("--work", type=Path, default=DEFAULT_WORK, help="cache + plots (gitignored)")
    r.add_argument("--no-plots", action="store_true")
    r.add_argument("--no-write", action="store_true", help="print, do not write pregame_constants.json")
    args = ap.parse_args(argv)
    lost = reproduce_lost_fit()
    _log("lost 2023 fit: " + json.dumps({k: round(v, 4) for k, v in lost.items()}))
    if args.cmd == "reproduce":
        return 0
    if not (args.first < args.first_test <= args.last and (args.oos == 0 or args.oos > args.last)):
        ap.error("need --first < --first-test <= --last, and --oos 0 or a season after --last")
    t0 = time.time()
    payload: dict[str, object] = {"lost_2023_fit_reproduced": {k: round(v, 4) for k, v in lost.items()}}
    for kind in args.inputs:
        payload[kind] = run_input(kind, args)
        _log(f"{kind}: {json.dumps(payload[kind]['constants'])} window={payload[kind]['window']}")  # type: ignore[index]
    _log(f"elapsed {time.time() - t0:.0f}s")
    text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    if args.no_write:
        (args.work / "pregame_constants.dryrun.json").write_text(text, encoding="utf-8", newline="\n")
        _log(f"dry run: wrote {args.work / 'pregame_constants.dryrun.json'}")
        return 0
    OUT_JSON.write_text(text, encoding="utf-8", newline="\n")
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    OUT_JSON.with_name(OUT_JSON.name + ".sha256").write_text(
        f"{sha}  {OUT_JSON.name}\n", encoding="utf-8", newline="\n"
    )
    _log(f"wrote {OUT_JSON}  sha256 {sha}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
