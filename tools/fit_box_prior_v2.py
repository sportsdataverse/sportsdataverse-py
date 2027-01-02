"""Fit and gate box prior v2 and the REML season rating (BB-D38), NBA regular seasons 1997-2026.

Stages (each skips work already on disk under ``OUT``):

* ``panel`` -- per season: the RAPM sufficient statistics (:func:`~sportsdataverse.nba.nba_box_prior.season_gram`),
  the full-season box-prior features and the ages. Inputs: the ``nba_stats_possessions`` release assets
  (``--poss-dir`` holding ``nba_possessions_{end year}.parquet``, else the loader) and the hoopR-nba-stats-raw
  store (``--raw``, a checkout or an ``http(s)://`` base): ``leaguegamelog`` (box), ``leaguedashplayerbiostats``
  (age) and the historical ``playerindex`` of the last season (height, listed position: one static value per
  player, so the chronological split reads a height captured after its cut; a height does not move with games).
* ``prior`` -- per season ``s``: the career target over :func:`box_prior_training_seasons` (walk-forward from
  2006, leave-season-out through 2005) centered on ``s``, the cross-fitted prior model, and ``s``'s prior.
* ``gate`` -- per complete season 1998-2026: five game-grouped folds and one chronological split (fit on the
  games before the date by which 60% of the season's games were played, score the rest). Each split fits on
  the training games only (the v2 prior's features rebuilt from them) and scores the held-out possessions'
  points under: ``adj`` (today's ``nba_adj_rapm``: the previous season's SPM prior times
  ``ADJ_RAPM_PRIOR_SCALE`` at the frozen penalty (2, and the equal-weight SPM, when the committed gate ran),
  read from ``--adj-prior``, the ``*_prior_next.parquet`` of ``tools/fit_adj_rapm_penalty.py``), ``rapm``
  (plain, frozen penalty), ``v2`` (v2 prior, REML penalties: the candidate), ``v2_fixed`` (v2 prior at the
  adjusted-RAPM penalty), ``adj_reml`` (the previous season's SPM unscaled, REML penalties) and ``prior``
  (the v2 prior alone). A player absent from the training games is scored at his prior: last season's SPM times the
  scale under ``adj``, the league average (0) under the v2 methods, which have no box line for him. Also the
  full-season v2 rating per season.
* ``report`` -- pooled held-out error per method, paired differences against ``adj`` and of ``v2_fixed``
  against ``v2`` (basis points of MSE, SE over seasons, all seasons and the strictly walk-forward 2006+), REML penalties and prior weights per season, and the long-window oracle check: Spearman and
  spread of the pooled 2020-2026 prior against an outside 8-season RAPM (``--oracle``, not redistributed;
  only the summary numbers are written) beside the current SPM / BPM / adjusted RAPM (``--impact-dir``, the
  ``nba_player_impact_{yr}.parquet`` release files). Writes ``report.json`` and ``gate.parquet``, which
  ``tests/fixtures/bb_box_prior_v2`` commits.

``--league wnba`` (NM-0407) runs the same stages on WNBA regular seasons 1997-2026 (single calendar years):
``wnba_possessions_{year}.parquet``, the wehoop-wnba-stats-raw store, regular-season ``game_id`` ``102``,
the WNBA ``RAPM_PENALTY`` / ``ADJ_RAPM_*`` and padding
:data:`~sportsdataverse.wnba.wnba_current_impact.WNBA_BOX_PRIOR_PAD_POSS`. Without ``--adj-prior`` the gate skips
``adj`` / ``adj_reml`` and ``report`` measures every method against plain ``rapm``
(``tests/fixtures/wnba_current_impact`` commits that run's ``gate`` and ``report``).

``--height-free`` fits the prior without a player's listed height and position (:data:`BODY_FEATURES`); age and
every box rate stay. It is off by default and no published file uses it. ``panel`` is the same either way, so
link or copy its files into an ``OUT`` of their own: a folder that already holds the other kind of model stops
the run. ``report`` says which kind it read.

Usage::

    uv run --frozen python tools/fit_box_prior_v2.py panel OUT --poss-dir DIR --raw DIR
    uv run --frozen python tools/fit_box_prior_v2.py prior OUT
    uv run --frozen python tools/fit_box_prior_v2.py gate OUT --poss-dir DIR --raw DIR --adj-prior DIR
    uv run --frozen python tools/fit_box_prior_v2.py report OUT --oracle CSV --impact-dir DIR
    uv run --frozen python tools/fit_box_prior_v2.py panel OUT --league wnba --poss-dir DIR --raw DIR  # etc.
    uv run --frozen python tools/fit_box_prior_v2.py prior FREE --height-free  # FREE holds the panel's files
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path
from typing import NamedTuple

import numpy as np
import polars as pl
from sklearn.model_selection import GroupKFold

from sportsdataverse.nba.nba_adj_rapm import ADJ_RAPM_PENALTY, ADJ_RAPM_PRIOR_SCALE, _fit_prior_ridge
from sportsdataverse.nba._joint_impact_build import BODY_FEATURES
from sportsdataverse.nba.nba_box_prior import (
    BOX_PRIOR_FEATURES,
    BOX_PRIOR_PAD_POSS,
    BoxPriorModel,
    apply_box_prior,
    box_prior_features,
    box_prior_training_seasons,
    career_rapm_target,
    season_gram,
    SeasonGram,
    train_box_prior,
)
from sportsdataverse.nba.nba_player_positions import _position_to_num
from sportsdataverse.nba.nba_possessions import nba_raw_store_season_frame
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY, build_rapm_design
from sportsdataverse.nba.nba_reml_rapm import REML_PENALTY_BOUNDS, fit_reml_prior_ridge, nba_reml_rapm
from sportsdataverse.wnba.wnba_current_impact import WNBA_BOX_PRIOR_PAD_POSS


class League(NamedTuple):  # not a dataclass: the tests load this file without registering it in sys.modules
    """What differs between the leagues this tool fits; the season ranges below are the same for both."""

    name: str  #: file prefix: ``{name}_possessions_{season}.parquet``, ``{name}_{s}_prior_next.parquet``
    league_id: str  #: the key of ``RAPM_PENALTY`` / ``ADJ_RAPM_*``
    rs_prefix: str  #: regular-season ``game_id`` prefix
    raw: str  #: the default -raw store
    pad_poss: float  #: :func:`box_prior_features` padding


LEAGUES = {
    "nba": League("nba", "00", "002", "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-raw/main/nba_stats/json", BOX_PRIOR_PAD_POSS),
    "wnba": League("wnba", "10", "102", "https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-stats-raw/main/wnba_stats/json", WNBA_BOX_PRIOR_PAD_POSS),
}  # fmt: skip
#: The league this run fits, set once by ``--league`` (ponytail: a module global; pass a League through if two
#: leagues ever run in one process). ``tools/fit_current_impact.py`` sets it the same way.
LG = LEAGUES["nba"]
#: ``--height-free``, set once like :data:`LG`: the prior reads nobody's listed height or position. Off by default.
HEIGHT_FREE = False

#: Complete regular seasons (fit 2026-11-10): the career target's span and the priors fit. 2026-27 is in
#: progress and its player game logs are not in the raw store yet, so its prior is a publish-time follow-up.
SEASONS = range(1997, 2027)
COMPLETE = SEASONS
GATE_SEASONS = range(1998, 2027)
FOLDS = 5
CHRONO_SHARE = 0.6
_OFF = [f"off_player_{i}" for i in range(1, 6)]
_DEF = [f"def_player_{i}" for i in range(1, 6)]


def _poss(season: int, poss_dir: str | None) -> pl.DataFrame:
    if poss_dir:
        p = pl.read_parquet(f"{poss_dir}/{LG.name}_possessions_{season}.parquet")
    elif LG.name == "wnba":  # single calendar year
        from sportsdataverse.wnba.wnba_loaders import load_wnba_stats_possessions

        p = load_wnba_stats_possessions(season)
    else:
        from sportsdataverse.nba.nba_loaders import load_nba_stats_possessions

        p = load_nba_stats_possessions(season - 1)
    p = p.with_columns(pl.col("game_id").cast(pl.Utf8))
    return p.filter(pl.col("game_id").str.starts_with(LG.rs_prefix)).drop_nulls(["points", *_OFF, *_DEF])


def _logs(season: int, raw: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    def get(variant: str) -> pl.DataFrame:
        f = nba_raw_store_season_frame("leaguegamelog", season, variant, raw_store_dir=raw)
        if f is None:
            raise SystemExit(f"{season} leaguegamelog/{variant} is not in the raw store {raw}")
        return f.with_columns(
            pl.col("game_id").cast(pl.Utf8),
            pl.col("player_id" if "player_id" in f.columns else "team_id").cast(pl.Int64),
        )

    p, t = (f.with_columns(pl.col("team_id").cast(pl.Int64)) for f in (get("regular-season_p"), get("regular-season")))
    return p, _repair_team_logs(t, p) if LG.name == "wnba" else t


def _repair_team_logs(team: pl.DataFrame, player: pl.DataFrame) -> pl.DataFrame:
    """WNBA team game logs with the minutes and turnovers the publishing build gives them.

    The source's team ``min`` is wrong in some early seasons (2000 and 2003), and ``tov`` near zero before 2001.
    The build that publishes the prior (``_repair_team_logs`` in wehoop-wnba-stats-data) replaces minutes by the
    sum of the team's players and takes the larger of the turnovers and that sum. The fit has to read the same
    inputs: unrepaired, 2000's and 2003's rates differ from the ones the fitted model is applied to.
    """
    number = [pl.col(c).cast(pl.Float64, strict=False) for c in ("min", "tov")]
    sums = player.group_by("game_id", "team_id").agg(number[0].sum().alias("_m"), number[1].sum().alias("_t"))
    return (
        team.join(sums, on=["game_id", "team_id"], how="left", validate="1:1")
        .with_columns(
            pl.col("_m").fill_null(0.0).alias("min"),
            pl.max_horizontal(number[1].fill_null(0.0), pl.col("_t").fill_null(0.0)).alias("tov"),
        )
        .drop("_m", "_t")
    )


def _height(h: str | None) -> float | None:
    if not h or "-" not in str(h):
        return None
    ft, inch = str(h).split("-", 1)
    try:
        return 12.0 * float(ft) + float(inch)
    except ValueError:
        return None


def _bio(raw: str, seasons: range = SEASONS) -> tuple[pl.DataFrame, pl.DataFrame]:
    """``(ages: player_id, season, age)`` over ``seasons`` and ``(static: player_id, height_in, position_num)``."""
    rows, missing = [], []
    for s in seasons:
        b = nba_raw_store_season_frame("leaguedashplayerbiostats", s, "regular-season_totals", raw_store_dir=raw)
        if b is None:  # absent or a failed fetch: never fill a whole season's ages silently
            missing.append(s)
            continue
        rows.append(
            b.select(
                pl.col("player_id").cast(pl.Int64), pl.lit(s, pl.Int64).alias("season"), pl.col("age").cast(pl.Float64)
            )
        )
    if missing:
        raise SystemExit(f"leaguedashplayerbiostats is missing for seasons {missing} in the raw store {raw}")
    ages = pl.concat(rows).unique(["player_id", "season"])
    idx = nba_raw_store_season_frame("playerindex", max(seasons), None, raw_store_dir=raw)
    if idx is None:
        raise SystemExit(f"playerindex/{max(seasons)} is not in the raw store {raw}")
    static = idx.select(
        pl.col("person_id").cast(pl.Int64).alias("player_id"),
        pl.col("height").map_elements(_height, return_dtype=pl.Float64).alias("height_in"),
        pl.col("position").map_elements(_position_to_num, return_dtype=pl.Float64).alias("position_num"),
    ).unique("player_id")
    return ages, static


def _fill_ages(ages: pl.DataFrame, players: pl.DataFrame) -> pl.DataFrame:
    """Every (player, season) of ``players`` gets an age: his own, else the nearest captured season's +/- the gap."""
    have = ages.rename({"season": "s0", "age": "a0"})
    j = players.join(have, on="player_id", how="left").with_columns(
        (pl.col("season") - pl.col("s0")).abs().alias("gap")
    )
    near = j.sort("gap").group_by("player_id", "season").first()
    return near.select("player_id", "season", (pl.col("a0") + (pl.col("season") - pl.col("s0"))).alias("age"))


def panel(out: Path, poss_dir: str | None, raw: str, seasons: range = SEASONS) -> None:
    out.mkdir(parents=True, exist_ok=True)
    ages, static = _bio(raw, seasons)
    static.write_parquet(out / "static.parquet")
    seen = []
    for s in seasons:
        g_f, f_f = out / f"gram_{s}.npz", out / f"feat_{s}.parquet"
        poss = _poss(s, poss_dir)
        players = pl.DataFrame(
            {
                "player_id": pl.Series(
                    sorted(set(np.concatenate([poss[c].to_numpy() for c in _OFF + _DEF]).tolist())), dtype=pl.Int64
                )
            }
        )
        seen.append(players.with_columns(pl.lit(s, pl.Int64).alias("season")))
        if g_f.exists() and f_f.exists():
            continue
        t0 = time.time()
        g = season_gram(poss)
        np.savez_compressed(g_f, pids=g.pids, gram=g.gram, xty=g.xty, counts=g.counts, n=g.n, ysum=g.ysum)
        pl_logs, tm_logs = _logs(s, raw)
        bio = _fill_ages(ages, players.with_columns(pl.lit(s, pl.Int64).alias("season"))).join(
            static, on="player_id", how="left"
        )
        feats = box_prior_features(pl_logs, tm_logs, poss, bio, pad_poss=LG.pad_poss)
        feats.with_columns(pl.lit(s, pl.Int64).alias("season")).write_parquet(f_f)
        print(f"{s}: n={g.n:,} P={g.pids.size} feats={feats.height} {time.time() - t0:.0f}s", flush=True)
    _fill_ages(ages, pl.concat(seen)).write_parquet(out / "ages.parquet")


def _gram(out: Path, s: int) -> SeasonGram:
    z = np.load(out / f"gram_{s}.npz")
    return SeasonGram(
        pids=z["pids"], gram=z["gram"], xty=z["xty"], counts=z["counts"], n=int(z["n"]), ysum=float(z["ysum"])
    )


def _save_model(m: BoxPriorModel, f: Path) -> None:
    np.savez(f, o_coef=m.o_coef, o_intercept=m.o_intercept, d_coef=m.d_coef, d_intercept=m.d_intercept,
             season=m.season, train_seasons=np.asarray(m.train_seasons), feature_names=np.asarray(m.feature_names))  # fmt: skip


def _load_model(f: Path) -> BoxPriorModel:
    z = np.load(f)
    return BoxPriorModel(
        feature_names=[str(x) for x in z["feature_names"]], o_coef=z["o_coef"], o_intercept=z["o_intercept"],
        d_coef=z["d_coef"], d_intercept=z["d_intercept"], season=int(z["season"]), train_seasons=[int(x) for x in z["train_seasons"]],
    )  # fmt: skip


def _features() -> list[str] | None:
    """The prior's inputs: every one by default, all but :data:`BODY_FEATURES` with ``--height-free``."""
    return [f for f in BOX_PRIOR_FEATURES if f not in BODY_FEATURES] if HEIGHT_FREE else None


def _same_kind(model: BoxPriorModel, f: Path) -> BoxPriorModel:
    """``model`` (read from ``f``), or stop: a folder holds models with height or without it, never both."""
    reads_body = any(n in BODY_FEATURES for n in model.feature_names)
    if reads_body == HEIGHT_FREE:
        has, want = ("reads", "without") if reads_body else ("does not read", "with")
        raise SystemExit(f"{f} {has} height and position, and this run is {want} --height-free: use another OUT")
    return model


def _one_kind(out: Path) -> None:
    """Stop before anything is written when OUT holds a model of the other kind, whatever else is there."""
    for f in sorted(out.glob("model_*.npz")):
        _same_kind(_load_model(f), f)


def _prior_for(
    s: int, grams: dict[int, SeasonGram], ages: pl.DataFrame, feats: dict[int, pl.DataFrame]
) -> tuple[BoxPriorModel, list[int]]:
    """Season ``s``'s prior model and its training seasons: the career target and the panel never read ``s``."""
    train = box_prior_training_seasons(s, grams)
    if s in train:
        raise AssertionError(f"the prior for {s} would train on {s}")
    target = career_rapm_target(
        {t: grams[t] for t in train}, ages, seasons=train, center=s, penalty=RAPM_PENALTY[LG.league_id]
    )
    pan = pl.concat([feats[t] for t in train]).join(
        target.select("player_id", "season", "o_target", "d_target"), on=["player_id", "season"], how="inner"
    )
    return train_box_prior(pan, season=s, features=_features()), train


def prior(out: Path) -> None:
    _one_kind(out)
    grams = {s: _gram(out, s) for s in COMPLETE}
    ages = pl.read_parquet(out / "ages.parquet")
    feats = {s: pl.read_parquet(out / f"feat_{s}.parquet") for s in SEASONS}
    if not (out / "career_target_all.parquet").exists():  # the long-window oracle check of the target itself
        career_rapm_target(
            grams, ages, seasons=COMPLETE, center=2023, penalty=RAPM_PENALTY[LG.league_id]
        ).write_parquet(out / "career_target_all.parquet")
    for s in SEASONS:
        f_m, f_p = out / f"model_{s}.npz", out / f"prior_{s}.parquet"
        if f_m.exists() and f_p.exists():
            continue
        t0 = time.time()
        model, train = _prior_for(s, grams, ages, feats)
        for stale in (out / f"gate_{s}.parquet", out / f"rating_{s}.parquet"):
            stale.unlink(missing_ok=True)  # scored with the model this one replaces
        _save_model(model, f_m)
        apply_box_prior(feats[s], model).join(
            feats[s].select("player_id", "poss", "def_poss"), on="player_id"
        ).write_parquet(f_p)
        print(
            f"prior {s}: train {train[0]}-{train[-1]} ({len(train)}) {time.time() - t0:.0f}s",
            flush=True,
        )


def _predict(test: pl.DataFrame, coef: dict[int, tuple[float, float]], intercept: float) -> np.ndarray:
    """Points per held-out possession: intercept + offense coefficients + defense coefficients."""
    off = test.select(_OFF).to_numpy().astype(np.int64)
    de = test.select(_DEF).to_numpy().astype(np.int64)
    oc = np.vectorize(lambda p: coef.get(int(p), (0.0, 0.0))[0], otypes=[float])(off)
    dc = np.vectorize(lambda p: coef.get(int(p), (0.0, 0.0))[1], otypes=[float])(de)
    return intercept + oc.sum(1) + dc.sum(1)


def _coef_map(pids: list, beta: np.ndarray, fallback: dict[int, tuple[float, float]]) -> dict[int, tuple[float, float]]:
    """Per-possession ``{pid: (offense, defense)}``: the fit for training players, ``fallback`` (the prior) else."""
    P = len(pids)
    m = dict(fallback)
    m.update({int(p): (float(beta[i]), float(beta[P + i])) for i, p in enumerate(pids)})
    return m


def _prior_vec(pids: list, prior: dict[int, tuple[float, float]], scale: float = 1.0) -> np.ndarray:
    """Per-possession prior mean ``(2P,)`` from a per-100 ``{pid: (o, d)}``."""
    o = np.array([prior.get(int(p), (0.0, 0.0))[0] for p in pids])
    d = np.array([prior.get(int(p), (0.0, 0.0))[1] for p in pids])
    return scale * np.concatenate([o, -d]) / 100.0


def _per_poss(prior: dict[int, tuple[float, float]], scale: float = 1.0) -> dict[int, tuple[float, float]]:
    return {p: (scale * o / 100.0, -scale * d / 100.0) for p, (o, d) in prior.items()}


def _split_rows(
    s: int, split: str, train: pl.DataFrame, test: pl.DataFrame, v2_prior: dict, adj_prior: dict | None
) -> list[dict]:
    """One split's held-out rows per method; with no ``adj_prior`` (no ``--adj-prior``) ``adj`` / ``adj_reml`` are skipped."""
    X, y, pids = build_rapm_design(train)
    yt = test["points"].to_numpy().astype(np.float64)
    rows = []

    def score(method: str, coef: dict, intercept: float, **extra) -> None:
        e = yt - _predict(test, coef, intercept)
        rows.append({"season": s, "split": split, "method": method, "sse": float(e @ e), "n": int(yt.size), **extra})

    lid = LG.league_id
    if adj_prior is not None:
        k = ADJ_RAPM_PRIOR_SCALE[lid]
        f = _fit_prior_ridge(X, y, _prior_vec(pids, adj_prior, k), alpha=ADJ_RAPM_PENALTY[lid], n_samples=0)
        score("adj", _coef_map(pids, f.coef, _per_poss(adj_prior, k)), f.intercept)
    f = fit_reml_prior_ridge(X, y, np.zeros(2 * len(pids)), lambdas=(RAPM_PENALTY[lid],) * 2)
    score("rapm", _coef_map(pids, f.coef, {}), f.intercept)
    mu = _prior_vec(pids, v2_prior)
    counts = np.asarray(X.sum(axis=0)).ravel()
    P = len(pids)
    for method, lam in (("v2", None), ("v2_fixed", (ADJ_RAPM_PENALTY[lid],) * 2)):
        f = fit_reml_prior_ridge(X, y, mu, lambdas=lam)
        pw_o = float((f.prior_weight[:P] * counts[:P]).sum() / counts[:P].sum())
        pw_d = float((f.prior_weight[P:] * counts[P:]).sum() / counts[P:].sum())
        score(
            method,
            _coef_map(pids, f.coef, _per_poss(v2_prior)),
            f.intercept,
            lambda_o=f.lambda_o,
            lambda_d=f.lambda_d,
            prior_weight_o=pw_o,
            prior_weight_d=pw_d,
        )
    if adj_prior is not None:
        f = fit_reml_prior_ridge(X, y, _prior_vec(pids, adj_prior))
        score(
            "adj_reml",
            _coef_map(pids, f.coef, _per_poss(adj_prior)),
            f.intercept,
            lambda_o=f.lambda_o,
            lambda_d=f.lambda_d,
        )
    score("prior", _per_poss(v2_prior), float((y - X @ mu).mean()))
    return rows


def _prior_dict(frame: pl.DataFrame) -> dict[int, tuple[float, float]]:
    cols = ("ospm", "dspm") if "ospm" in frame.columns else ("o_prior", "d_prior")
    return {int(r[0]): (float(r[1]), float(r[2])) for r in frame.select("player_id", *cols).iter_rows()}


def _split_inputs(
    poss: pl.DataFrame,
    pl_logs: pl.DataFrame,
    tm_logs: pl.DataFrame,
    bio: pl.DataFrame,
    model: BoxPriorModel,
    tr_games: list[str],
) -> tuple[pl.DataFrame, pl.DataFrame, dict[int, tuple[float, float]]]:
    """One split's training possessions, held-out possessions and v2 prior (features from training games only)."""
    train = poss.filter(pl.col("game_id").is_in(tr_games))
    test = poss.filter(~pl.col("game_id").is_in(tr_games))
    feats = box_prior_features(pl_logs, tm_logs, poss, bio, game_ids=tr_games, pad_poss=LG.pad_poss)
    return train, test, _prior_dict(apply_box_prior(feats, model))


def gate(out: Path, poss_dir: str | None, raw: str, adj_dir: str | None) -> None:
    _one_kind(out)
    static = pl.read_parquet(out / "static.parquet")
    ages = pl.read_parquet(out / "ages.parquet")
    for s in GATE_SEASONS:
        f_g, f_r = out / f"gate_{s}.parquet", out / f"rating_{s}.parquet"
        if f_g.exists() and f_r.exists():
            continue
        t0 = time.time()
        poss = _poss(s, poss_dir)
        pl_logs, tm_logs = _logs(s, raw)
        bio = ages.filter(pl.col("season") == s).join(static, on="player_id", how="left")
        model = _load_model(out / f"model_{s}.npz")
        adj_prior = _prior_dict(pl.read_parquet(f"{adj_dir}/{LG.name}_{s - 1}_prior_next.parquet")) if adj_dir else None
        full_prior = _prior_dict(pl.read_parquet(out / f"prior_{s}.parquet"))
        nba_reml_rapm(poss, full_prior, penalty="reml").with_columns(pl.lit(s, pl.Int64).alias("season")).write_parquet(
            f_r
        )
        games = poss["game_id"].unique().sort()
        gid = poss["game_id"].to_numpy()
        splits = [
            (f"fold{k}", poss["game_id"].gather(tr).unique())
            for k, (tr, _) in enumerate(GroupKFold(n_splits=FOLDS).split(gid, groups=gid))
        ]
        dates = pl_logs.select("game_id", "game_date").unique("game_id").sort("game_date")
        cut = dates["game_date"][int(CHRONO_SHARE * dates.height)]
        splits.append(("chrono", dates.filter(pl.col("game_date") < cut)["game_id"]))
        rows = []
        for name, tr_games in splits:
            train, test, v2_prior = _split_inputs(poss, pl_logs, tm_logs, bio, model, tr_games.to_list())
            rows += _split_rows(s, name, train, test, v2_prior, adj_prior)
        pl.DataFrame(rows).write_parquet(f_g)
        print(f"gate {s}: {len(games)} games, chrono cut {cut} {time.time() - t0:.0f}s", flush=True)


def _summ(v: np.ndarray) -> list[float]:
    return [float(v.mean()), float(v.std(ddof=1) / np.sqrt(v.size)), int(v.size)]


def _oracle(out: Path, oracle: str, impact_dir: str) -> dict:
    """The long-window oracle check: pooled 2020-2026 RS ratings vs an outside 8-season RAPM (Spearman, std at Poss >= 10k)."""
    e = pl.read_csv(oracle, schema_overrides={"ID": pl.Int64}).rename({"ID": "player_id"})
    sha = hashlib.sha256(Path(oracle).read_bytes()).hexdigest()
    yrs = range(2020, 2027)
    cur = pl.concat(
        [pl.read_parquet(f"{impact_dir}/nba_player_impact_{y}.parquet") for y in yrs], how="diagonal_relaxed"
    ).filter(pl.col("season_type") == "Regular Season")
    cur = cur.with_columns(pl.col("player_id").cast(pl.Int64))
    new = pl.concat([pl.read_parquet(out / f"rating_{y}.parquet") for y in yrs]).rename({"off_poss": "w"})
    new = new.with_columns((pl.col("o_box_prior") + pl.col("d_box_prior")).alias("box_prior_v2"))

    def pool(f: pl.DataFrame, cols: list[str], w: str) -> pl.DataFrame:
        return f.group_by("player_id").agg(*[((pl.col(c) * pl.col(w)).sum() / pl.col(w).sum()).alias(c) for c in cols])

    tgt = pl.read_parquet(out / "career_target_all.parquet").filter(pl.col("season").is_in(list(yrs)))
    tgt = tgt.with_columns((pl.col("o_target") + pl.col("d_target")).alias("career_target"))
    g = pool(cur, ["spm", "bpm", "rapm", "adj_rapm"], "off_poss").join(
        pool(new, ["box_prior_v2", "reml_rapm"], "w"), on="player_id", how="full", coalesce=True
    )
    g = g.join(pool(tgt, ["career_target"], "off_poss"), on="player_id", how="left")
    assert e.schema["player_id"] == g.schema["player_id"]
    j = e.join(g, on="player_id", how="inner")
    assert j.height >= 1100, f"oracle match fell to {j.height}"
    # career_target is the 1997-2026 fit centered on 2023: in-sample to the oracle window (a sanity row, not a gate)
    res = {
        "matched": j.height,
        "oracle_sha256": sha,
        "window": "2019-20 to 2026-27 regular seasons, captured 2026-11-02",
    }
    for thr in (0, 10_000):
        k = j.filter(pl.col("Poss") >= thr).drop_nulls()
        res[f"poss_ge_{thr}"] = {
            "n": k.height,
            "spearman": {c: round(k.select(pl.corr("Tot", c, method="spearman")).item(), 3) for c in ["spm", "bpm", "rapm", "adj_rapm", "box_prior_v2", "reml_rapm", "career_target"]},
            "std": {c: round(float(k[c].std()), 2) for c in ["Tot", "spm", "bpm", "rapm", "adj_rapm", "box_prior_v2", "reml_rapm", "career_target"]},
        }  # fmt: skip
    return res


def league_record() -> dict:
    """What ``--league`` set for this run, written into each report so a fixture names its league."""
    return {
        "name": LG.name,
        "league_id": LG.league_id,
        "pad_poss": LG.pad_poss,
        "rapm_penalty": RAPM_PENALTY[LG.league_id],
        **({"height_free": True} if HEIGHT_FREE else {}),
    }


def report(out: Path, oracle: str | None, impact_dir: str | None) -> None:
    _one_kind(out)  # the report names the kind of prior it read
    missing = [s for s in GATE_SEASONS if not (out / f"model_{s}.npz").exists()]
    if missing:
        raise SystemExit(f"{out} has no model for {missing}: the report cannot say which prior its gate read")
    g = pl.concat([pl.read_parquet(out / f"gate_{s}.parquet") for s in GATE_SEASONS], how="diagonal_relaxed")
    g.write_parquet(out / "gate.parquet")
    res: dict = {"league": league_record()}
    for kind, filt in (("heldout", pl.col("split").str.starts_with("fold")), ("chrono", pl.col("split") == "chrono")):
        per = (
            g.filter(filt)
            .group_by("season", "method")
            .agg((pl.col("sse").sum() / pl.col("n").sum()).alias("mse"))
            .pivot("method", index="season", values="mse")
            .sort("season")
        )
        r = {
            "pooled_mse": {
                m: float(
                    g.filter(filt & (pl.col("method") == m))["sse"].sum()
                    / g.filter(filt & (pl.col("method") == m))["n"].sum()
                )
                for m in per.columns
                if m != "season"
            }
        }
        base = "adj" if "adj" in per.columns else "rapm"  # no --adj-prior: plain RAPM is the baseline
        for m in per.columns:
            if m in ("season", base):
                continue
            d = (per[base] - per[m]).to_numpy() * 1e4
            r[f"{base}_minus_{m}_bp"] = [*_summ(d), int((d > 0).sum())]
            wf = per.filter(pl.col("season") >= 2006)
            dw = (wf[base] - wf[m]).to_numpy() * 1e4
            r[f"{base}_minus_{m}_bp_2006plus"] = [*_summ(dw), int((dw > 0).sum())]
        # the penalty rule itself: positive = the fixed adjusted-RAPM penalty beats the REML pick
        for lab, frame in (("", per), ("_2006plus", per.filter(pl.col("season") >= 2006))):
            d = (frame["v2"] - frame["v2_fixed"]).to_numpy() * 1e4
            r[f"v2_minus_v2_fixed_bp{lab}"] = [*_summ(d), int((d > 0).sum())]
        res[kind] = r
    lam = (
        g.filter((pl.col("method") == "v2") & pl.col("split").str.starts_with("fold"))
        .group_by("season")
        .agg(
            pl.col("lambda_o").median(),
            pl.col("lambda_d").median(),
            pl.col("prior_weight_o").mean(),
            pl.col("prior_weight_d").mean(),
        )
        .sort("season")
    )
    res["reml_by_season"] = lam.to_dicts()
    ratings = pl.concat([pl.read_parquet(out / f"rating_{s}.parquet") for s in GATE_SEASONS])
    regular = pl.col("off_poss") >= LG.pad_poss  # the spread among regulars: NBA 1,000 poss, WNBA 325 (the padding)
    res["full_season"] = ratings.group_by("season").agg(
        pl.col("lambda_o").first(), pl.col("lambda_d").first(),
        ((pl.col("o_prior_weight") * pl.col("off_poss")).sum() / pl.col("off_poss").sum()).alias("prior_weight_o"),
        ((pl.col("d_prior_weight") * pl.col("def_poss")).sum() / pl.col("def_poss").sum()).alias("prior_weight_d"),
        pl.col("reml_rapm").filter(regular).std().alias("sd_reml_rapm"),
        (pl.col("o_box_prior") + pl.col("d_box_prior")).filter(regular).std().alias("sd_box_prior"),
    ).sort("season").to_dicts()  # fmt: skip
    wo, wd = pl.col("o_prior_weight") * pl.col("off_poss"), pl.col("d_prior_weight") * pl.col("def_poss")
    res["prior_weight_all_seasons"] = ratings.select(
        (wo.sum() / pl.col("off_poss").sum()).alias("offense"),
        (wd.sum() / pl.col("def_poss").sum()).alias("defense"),
        ((wo.sum() + wd.sum()) / (pl.col("off_poss").sum() + pl.col("def_poss").sum())).alias("net"),
        (pl.col("lambda_o") >= 0.99 * REML_PENALTY_BOUNDS[1]).filter(pl.col("player_id") == pl.col("player_id").first().over("season")).sum().alias("seasons_offense_at_bound"),
    ).to_dicts()[0]  # fmt: skip
    if oracle and impact_dir:
        res["oracle_8yr"] = _oracle(out, oracle, impact_dir)
    (out / "report.json").write_text(json.dumps(res, indent=1), encoding="utf-8", newline="\n")
    print(json.dumps({k: v for k, v in res.items() if k not in ("reml_by_season", "full_season")}, indent=1))
    with pl.Config(tbl_rows=-1, tbl_cols=-1, float_precision=3):
        print(pl.DataFrame(res["full_season"]))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="fit_box_prior_v2")
    ap.add_argument("stage", choices=["panel", "prior", "gate", "report"])
    ap.add_argument("out", type=Path)
    ap.add_argument("--league", choices=sorted(LEAGUES), default="nba")
    ap.add_argument("--poss-dir", default=None)
    ap.add_argument("--last", type=int, default=SEASONS[-1], help="last season to read (panel)")
    ap.add_argument("--raw", default=None, help="a -raw store checkout or http(s) base; default the league's on GitHub")
    ap.add_argument("--adj-prior", default=None)
    ap.add_argument("--oracle", default=None)
    ap.add_argument("--impact-dir", default=None)
    ap.add_argument("--height-free", action="store_true", help="fit the prior without listed height and position")
    a = ap.parse_args(argv)
    global LG, HEIGHT_FREE
    LG = LEAGUES[a.league]
    HEIGHT_FREE = a.height_free
    if a.oracle and LG.name != "nba":
        raise SystemExit("--oracle compares against NBA player_impact files: NBA only")
    a.raw = a.raw or LG.raw
    if a.stage == "panel":
        panel(a.out, a.poss_dir, a.raw, range(SEASONS[0], a.last + 1))
    elif a.stage == "prior":
        prior(a.out)
    elif a.stage == "gate":
        gate(a.out, a.poss_dir, a.raw, a.adj_prior)
    else:
        report(a.out, a.oracle, a.impact_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
