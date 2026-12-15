"""Fit the adjusted-RAPM ridge penalty per league: game-grouped CV, pooled over seasons, at the prior.

The companion of ``tools/fit_rapm_penalty.py`` (#1121) for :func:`sportsdataverse.nba.nba_adj_rapm`,
whose ridge shrinks toward a box prior: the previous season's SPM (regular season and playoffs
blended by minutes, the ``player_impact`` producers' carry), trained on that season's plain RAPM at
:data:`~sportsdataverse.nba.nba_rapm.RAPM_PENALTY`. The response is residualized on the prior
(``y - k X prior``) and fit with an unpenalized intercept, as ``nba_adj_rapm`` does, so the curves
here are #1121's, evaluated on the residualized problem. The fitted value is frozen in
:data:`sportsdataverse.nba.nba_adj_rapm.ADJ_RAPM_PENALTY` with a comment citing this script.

``k`` scales the prior (:data:`PRIOR_SCALES`; ``k = 1`` is the prior as fit, ``k = 0`` is plain RAPM).
Every ``k`` shares one eigen-decomposition per fold, so the second shrinkage source, the prior's
own width, is scored on the same held-out games as the penalty.

Stages:

* ``spm`` (same inputs as ``curves``) fits the prior's own penalty first. Per league and regular season
  it writes the SPM training rows (``box_features`` joined to that season's plain RAPM) and the
  player-grouped 5-fold CV error of :func:`~sportsdataverse.nba.nba_spm.train_spm` (minute-weighted) at
  every :data:`SPM_ALPHAS` point, then prints the pooled pick and writes ``spm_cv.parquet``, which
  ``tests/fixtures/bb_adj_rapm_penalty`` commits so a test re-derives
  :data:`~sportsdataverse.nba.nba_spm.SPM_ALPHA_WEIGHTED`. Run it before ``curves``: the ``weighted``
  prior rule is ``train_spm(..., weight="min", alpha=SPM_ALPHA_WEIGHTED)``.

The minute-weighted stages fit an UNSHIPPED alternative (2026-11-26): ``train_spm``'s default is the
equal-weight fit at ``SPM_ALPHA`` 100 with ``ADJ_RAPM_PRIOR_SCALE`` 2, the published configuration (the
``equal`` prior rule). The weighted rule's constants are ``SPM_ALPHA_WEIGHTED`` and
``ADJ_RAPM_PRIOR_SCALE_WEIGHTED``; it fails the NBA producer's ``r_rapm_adj_min`` publish floor.
* ``curves`` (network: the possessions / schedule release assets; the leaguegamelog captures of the
  -raw stores, a local checkout or an ``http(s)://`` base) writes one ``.npz`` per league and season
  (regular season): the grouped-CV SSE per fold, ``k`` and grid point, the leave-one-possession-out
  MSE at ``k = 1`` (the old rule's criterion), the coefficient path per ``k``, and the season's plain
  RAPM and SPM (the forecast target and the prior baseline).
* ``report`` reads them and prints, per league: the pooled pick per ``k``, the per-season spread of
  adjusted RAPM at the old rule's pick and at the frozen value, and next-season R^2 / Spearman
  (against next season's plain RAPM) of adjusted RAPM before and after, plain RAPM and SPM. It writes
  ``report.json`` and ``cv_sse.parquet`` (pooled grouped-CV error per league, season, ``k`` and grid
  point), which ``tests/fixtures/bb_adj_rapm_penalty`` commits so a test re-derives the constant.

Usage::

    uv run --frozen python tools/fit_adj_rapm_penalty.py spm OUT_DIR --nba-raw DIR --wnba-raw DIR
    uv run --frozen python tools/fit_adj_rapm_penalty.py curves OUT_DIR --nba-raw DIR --wnba-raw DIR
    uv run --frozen python tools/fit_adj_rapm_penalty.py report OUT_DIR
    # the paired comparison against the equal-weight prior at its #1150 scale (a second, baseline OUT):
    uv run --frozen python tools/fit_adj_rapm_penalty.py curves BASE_DIR --prior-rule equal --nba-raw DIR --wnba-raw DIR
    uv run --frozen python tools/fit_adj_rapm_penalty.py report OUT_DIR --baseline BASE_DIR
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
from scipy.sparse import csr_matrix
from scipy.stats import spearmanr
from sklearn.model_selection import GroupKFold, KFold

sys.path.insert(0, str(Path(__file__).resolve().parent))
from fit_rapm_penalty import FOLDS, GRID, SEASON_TYPES, _rows  # noqa: E402

from sportsdataverse.nba import box_features, nba_box_logs, nba_raw_store_season_frame, nba_spm, train_spm  # noqa: E402
from sportsdataverse.nba.nba_rapm import DEFAULT_RAPM_ALPHAS, build_rapm_design, nba_rapm  # noqa: E402
from sportsdataverse.nba.nba_spm import SPM_ALPHA, SPM_ALPHA_WEIGHTED  # noqa: E402

#: Prior scales scored (``k = 1``: the prior as fit; ``k = 0``: no prior, plain RAPM).
PRIOR_SCALES = (0.0, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0, 4.0)
#: The scale frozen in ``ADJ_RAPM_PRIOR_SCALE_WEIGHTED`` (both leagues; the weighted alternative): where next-season R^2 and Spearman peak and
#: held-out game error is at or near its minimum (see the report). 2 for the equal-weight SPM prior (#1150).
CHOSEN_SCALE = 1.5
#: league -> (season end years, training end years, league id, year-over-year possession floor,
#: scale-check off_poss floor). Training is every complete season (fit 2026-11-09: NBA 2026-27 is in
#: progress, WNBA 2026 is complete). The first season has no prior (the producers' chain starts there).
LEAGUES = {
    "nba": (range(1997, 2027), range(1997, 2027), "00", 2000, 300),
    "wnba": (range(1997, 2027), range(1997, 2027), "10", 1000, 300),
}
#: ``train_spm`` penalties the ``spm`` stage scores (raw per-100 features, minute weights at mean 1).
SPM_ALPHAS = (0.0, 0.1, 1.0, 3.0, 10.0, 30.0, 100.0, 300.0, 1000.0)
SPM_FOLDS = 5
#: ``train_spm`` keywords of the prior ``curves`` chains: ``weighted`` is the unshipped alternative; ``equal`` is the
#: equal-weight alpha-100 fit before minute weighting, run into a second OUT for ``report --baseline``. ``curves``
#: records the rule it ran in ``OUT/curves_config.json`` and refuses to resume an OUT written under another one (or an
#: unstamped OUT from before the stamp: rerun into a fresh OUT, or write the stamp by hand once the rule is confirmed).
PRIOR_RULES: dict[str, dict] = {
    "weighted": {"weight": "min", "alpha": SPM_ALPHA_WEIGHTED},
    "equal": {"weight": None, "alpha": SPM_ALPHA},
}
#: The prior scale the ``equal`` rule shipped with (#1150), the baseline ``report --baseline`` pairs against.
BASELINE_SCALE = 2.0
_CHUNK = 20_000
_RETRIES = 4


def _season_str(league: str, season: int) -> str:
    return f"{season - 1}-{str(season)[2:]}" if league == "nba" else str(season)


def _logs(league: str, season: int, stype: str, raw: str) -> dict[str, pl.DataFrame]:
    """One season type's player and team box logs from a -raw store's leaguegamelog captures."""
    lid = LEAGUES[league][2]
    slug = "regular-season" if stype == "Regular Season" else "playoffs"

    def fetch(**kw):
        variant = slug + ("_p" if kw["player_or_team_abbreviation"] == "P" else "")
        frame = nba_raw_store_season_frame("leaguegamelog", season, variant, raw_store_dir=raw)
        if frame is None:
            raise SystemExit(f"{league} {season} leaguegamelog/{variant} is not in the raw store {raw}")
        return frame

    return nba_box_logs(_season_str(league, season), season_type=stype, league_id=lid, fetch=fetch)


def _blend(rs: pl.DataFrame, po: pl.DataFrame | None) -> pl.DataFrame:
    """Minute-weighted RS + playoff SPM, the producers' carry; a player in one frame keeps its values."""
    if po is None or po.height == 0:
        return rs.select("player_id", "ospm", "dspm")
    assert rs.schema["player_id"] == po.schema["player_id"], "player_id dtypes differ between RS and playoff SPM"
    j = rs.join(po, on="player_id", how="full", coalesce=True, suffix="_po")
    w, wp = pl.col("min").fill_null(0), pl.col("min_po").fill_null(0)
    tot = w + wp
    return j.select(
        "player_id",
        *[
            pl.when(tot == 0)
            .then(pl.col(c).fill_null(pl.col(f"{c}_po")))
            .otherwise((pl.col(c).fill_null(0) * w + pl.col(f"{c}_po").fill_null(0) * wp) / tot)
            .alias(c)
            for c in ("ospm", "dspm")
        ],
    )


def _in_order(frame: pl.DataFrame, col: str, pids: list) -> np.ndarray:
    """``frame[col]`` in ``pids`` order (NaN for a player it lacks), by lookup: no join can reorder it."""
    look = dict(zip(frame["player_id"].cast(pl.Int64).to_list(), frame[col].to_list()))
    return np.array([np.nan if look.get(int(p)) is None else look[int(p)] for p in pids], dtype=np.float64)


def _with_retry(fn, *args):
    for i in range(_RETRIES):
        try:
            return fn(*args)
        except Exception as e:  # noqa: BLE001 -- release 5xx / timeouts; the last one re-raises
            if i == _RETRIES - 1:
                raise
            print(f"  retry {i + 1}: {type(e).__name__}: {str(e)[:100]}", flush=True)
            time.sleep(15 * (i + 1))


def _decomp(X: csr_matrix) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    n = X.shape[0]
    mean = np.asarray(X.mean(axis=0)).ravel()
    lam, vec = np.linalg.eigh((X.T @ X).toarray() - n * np.outer(mean, mean))
    return np.maximum(lam, 0.0), vec, mean


def _proj(X: csr_matrix, vec: np.ndarray, mean: np.ndarray, Y: np.ndarray) -> np.ndarray:
    """``V' X_c' (Y - mean Y)`` for every column of ``Y`` ``(n, K)``."""
    n = X.shape[0]
    return vec.T @ (np.asarray(X.T @ Y) - n * np.outer(mean, Y.mean(axis=0)))


def season_curves(X: csr_matrix, Y: np.ndarray, games: np.ndarray, grid: np.ndarray = GRID) -> dict[str, np.ndarray]:
    """Grouped-CV SSE ``(K, F, A)``, coefficient path ``(K, 2P, A)`` and LOO MSE of column 2 (``k = 1``).

    ``Y`` holds one residualized response per prior scale; the intercept-fitted ridge of each shares
    the eigen-decomposition of the centered Gram matrix, per fold and on the whole season.
    """
    n, K = Y.shape
    lam, vec, mean = _decomp(X)
    inv = 1.0 / (lam[:, None] + grid[None, :])
    C = _proj(X, vec, mean, Y)  # (2P, K)
    coef = np.einsum("pq,qk,qa->kpa", vec, C, inv)
    k1 = PRIOR_SCALES.index(1.0)
    y1, ybar = Y[:, k1], float(Y[:, k1].mean())
    loo = np.zeros(grid.size)
    for start in range(0, n, _CHUNK):
        rows = slice(start, min(start + _CHUNK, n))
        z = np.asarray(X[rows] @ vec) - mean @ vec
        lever = 1.0 / n + (z**2) @ inv
        resid = (y1[rows] - ybar)[:, None] - z @ (C[:, k1][:, None] * inv)
        loo += ((resid / (1.0 - lever)) ** 2).sum(axis=0)
    folds = min(FOLDS, np.unique(games).size)
    cv_sse = np.zeros((K, folds, grid.size))
    cv_n = np.zeros(folds)
    for f, (train, test) in enumerate(GroupKFold(n_splits=folds).split(X, Y[:, 0], games)):
        t_lam, t_vec, t_mean = _decomp(X[train])
        t_C = _proj(X[train], t_vec, t_mean, Y[train])
        t_inv = 1.0 / (t_lam[:, None] + grid[None, :])
        Xt = np.asarray(X[test] @ t_vec) - t_mean @ t_vec  # (m, 2P) in the eigenbasis
        for k in range(K):
            pred = Xt @ (t_C[:, k][:, None] * t_inv) + Y[train, k].mean()
            cv_sse[k, f] = ((Y[test, k][:, None] - pred) ** 2).sum(axis=0)
        cv_n[f] = test.size
    return {"cv_sse": cv_sse, "cv_n": cv_n, "coef": coef, "loo_mse": loo / n}


def curves(out: Path, raw: dict[str, str], prior_rule: str = "weighted") -> None:
    """One ``.npz`` per league and regular season (skipping those written), carrying the prior forward.

    Seasons are reused only from an OUT whose ``curves_config.json`` matches this run's prior rule and its
    ``train_spm`` keywords; an OUT written under another rule, or with curves and no record, raises.
    """
    out.mkdir(parents=True, exist_ok=True)
    cfg = {"prior_rule": prior_rule, **PRIOR_RULES[prior_rule]}
    stamp = out / "curves_config.json"
    if stamp.exists():
        if (old := json.loads(stamp.read_text())) != cfg:
            raise SystemExit(f"{out} holds curves fit under {old}, not {cfg}: use another OUT")
    elif any(out.glob("*_rs.npz")):
        raise SystemExit(f"{out} holds curves with no recorded prior rule: use another OUT")
    stamp.write_text(json.dumps(cfg))
    for league, (seasons, _, lid, *_) in LEAGUES.items():
        prior: pl.DataFrame | None = None
        for season in seasons:
            f = out / f"{league}_{season}_rs.npz"
            p_next = out / f"{league}_{season}_prior_next.parquet"
            if f.exists() and p_next.exists():
                prior = pl.read_parquet(p_next)
                continue
            t0 = time.time()
            poss, sched = _with_retry(_rows, league, season)
            poss = poss.with_columns(pl.col("game_id").cast(pl.Utf8))
            games = sched.filter(pl.col("season_type") == SEASON_TYPES["rs"]).select(
                pl.col("game_id").cast(pl.Utf8).unique()
            )
            part = poss.join(games, on="game_id", how="semi").drop_nulls(["game_id", "points"])
            X, y, pids = build_rapm_design(part)
            kept = part.drop_nulls([f"{s}_player_{i}" for s in ("off", "def") for i in range(1, 6)])
            gid = kept["game_id"].rank("dense").cast(pl.Int64).to_numpy()
            # this season's plain RAPM (the target next year) and SPM (next season's prior)
            rapm = nba_rapm(part, league_id=lid)
            logs = _logs(league, season, "Regular Season", raw[league])
            bf = box_features(logs["player"], logs["team"])
            coef_spm = train_spm(bf, rapm.select("player_id", "o_rapm", "d_rapm"), **PRIOR_RULES[prior_rule])
            spm = nba_spm(bf, coef_spm)
            # a season with playoff games must have its playoff capture (the next season's prior blends it
            # in): a miss raises, except in the last season, whose prior no fitted season reads
            spm_po = None
            if sched.filter(pl.col("season_type") == SEASON_TYPES["po"]).height:
                try:
                    lpo = _logs(league, season, "Playoffs", raw[league])
                except SystemExit:
                    if season != max(seasons):
                        raise
                    print(f"  {league} {season}: no playoff capture; its prior (unused) is regular season only")
                else:
                    spm_po = (
                        nba_spm(box_features(lpo["player"], lpo["team"]), coef_spm) if lpo["player"].height else None
                    )
            P = len(pids)
            pm = np.zeros(2 * P)
            if prior is not None:
                look = {int(r[0]): (r[1], r[2]) for r in prior.select("player_id", "ospm", "dspm").iter_rows()}
                for i, pid in enumerate(pids):
                    o, d = look.get(int(pid), (0.0, 0.0))
                    pm[i], pm[P + i] = o / 100.0, -d / 100.0
            Xp = np.asarray(X @ pm).ravel()
            Y = np.column_stack([y - k * Xp for k in PRIOR_SCALES])
            res = season_curves(X, Y, gid)
            counts = np.asarray(X.sum(axis=0)).ravel()
            np.savez_compressed(
                f, pids=np.asarray(pids), counts=counts, prior=pm, has_prior=prior is not None,
                rapm=_in_order(rapm, "rapm", pids), spm=_in_order(spm, "spm", pids), **res,
            )  # fmt: skip
            prior = _blend(spm, spm_po)
            prior.write_parquet(p_next)
            print(
                f"{league} {season}: n={X.shape[0]:,} P={P} prior={'yes' if res and pm.any() else 'no'} {time.time() - t0:.0f}s",
                flush=True,
            )


def spm_cv(rows: pl.DataFrame, alphas=SPM_ALPHAS) -> np.ndarray:
    """Player-grouped CV error of minute-weighted ``train_spm`` per penalty, on one season's own target.

    ``rows`` is one row per player (``box_features`` joined to the season's plain RAPM), so a plain
    ``KFold`` over rows is grouped by player. The error is the held-out squared error of the offense
    and defense predictions, each row weighted by its minutes over the training rows' mean minutes.
    """
    if not rows["player_id"].is_unique().all():
        raise ValueError("spm_cv needs one row per player (the KFold over rows is the player grouping)")
    rows = rows.sort("player_id")  # the seeded folds are row positions: fix the order so they are the same players
    sse = np.zeros(len(alphas))
    for tr, te in KFold(SPM_FOLDS, shuffle=True, random_state=0).split(np.arange(rows.height)):
        train, test = rows[tr], rows[te]
        w = (test["min"] / train["min"].mean()).to_numpy()
        for k, a in enumerate(alphas):
            pred = nba_spm(test, train_spm(train, train.select("player_id", "o_rapm", "d_rapm"), weight="min", alpha=a))
            assert (pred["player_id"] == test["player_id"]).all()
            err = (test["o_rapm"] - pred["ospm"]) ** 2 + (test["d_rapm"] - pred["dspm"]) ** 2
            sse[k] += float((w * err.to_numpy()).sum())
    return sse


def spm(out: Path, raw: dict[str, str]) -> None:
    """Write each season's SPM training rows (skipping those written), then the pooled CV per penalty."""
    out.mkdir(parents=True, exist_ok=True)
    recs = []
    for league, (seasons, train, lid, *_) in LEAGUES.items():
        for season in seasons:
            f = out / f"{league}_{season}_spm_rows.parquet"
            if not f.exists():
                t0 = time.time()
                poss, sched = _with_retry(_rows, league, season)
                poss = poss.with_columns(pl.col("game_id").cast(pl.Utf8))
                games = sched.filter(pl.col("season_type") == SEASON_TYPES["rs"]).select(
                    pl.col("game_id").cast(pl.Utf8).unique()
                )
                part = poss.join(games, on="game_id", how="semi").drop_nulls(["game_id", "points"])
                rapm = nba_rapm(part, league_id=lid)
                logs = _logs(league, season, "Regular Season", raw[league])
                bf = box_features(logs["player"], logs["team"])
                assert bf.schema["player_id"] == rapm.schema["player_id"] == pl.Int64
                rows = bf.join(
                    rapm.select("player_id", "o_rapm", "d_rapm", "rapm", "off_poss", "def_poss"), on="player_id"
                )
                rows.write_parquet(f)
                print(
                    f"{league} {season}: {rows.height} SPM rows ({bf.height} box) {time.time() - t0:.0f}s", flush=True
                )
            rows = pl.read_parquet(f)
            sse = spm_cv(rows)
            recs.append(
                {"league": league, "season": season, "alpha": list(SPM_ALPHAS), "sse": sse.tolist(), "n": rows.height}
            )
    cv = pl.DataFrame(recs).explode("alpha", "sse")
    cv.write_parquet(out / "spm_cv.parquet")
    for league, (_, train, *_) in LEAGUES.items():
        pooled = (
            cv.filter((pl.col("league") == league) & pl.col("season").is_in(list(train)))
            .group_by("alpha")
            .agg(pl.col("sse").sum())
            .sort("alpha")
        )
        best = pooled.sort("sse")["alpha"][0]
        rel = (pooled["sse"] / pooled["sse"].min()).round(5).to_list()
        print(f"== {league}: pooled SPM penalty pick {best:g}; error / min per penalty {dict(zip(SPM_ALPHAS, rel))}")


def _pick(curve: np.ndarray) -> float:
    return float(GRID[int(np.argmin(curve))])


def _adj(z: dict, k: int, alpha: float) -> pl.DataFrame:
    """One season's adjusted RAPM at prior scale index ``k`` and grid penalty ``alpha`` (per 100)."""
    a = int(np.argmin(np.abs(np.log(GRID) - np.log(alpha))))
    P = z["pids"].size
    beta = PRIOR_SCALES[k] * z["prior"] + z["coef"][k, :, a]
    o, d = 100 * beta[:P], -100 * beta[P:]
    return pl.DataFrame(
        {
            "player_id": z["pids"].astype(np.int64),
            "v": o + d,
            "off_poss": z["counts"][:P],
            "poss": z["counts"][:P] + z["counts"][P:],
        }
    )


def _col(z: dict, name: str) -> pl.DataFrame:
    P = z["pids"].size
    return pl.DataFrame(
        {
            "player_id": z["pids"].astype(np.int64),
            "v": z[name],
            "off_poss": z["counts"][:P],
            "poss": z["counts"][:P] + z["counts"][P:],
        }
    )


def _forecast(frames: dict[int, pl.DataFrame], target: dict[int, pl.DataFrame], floor: int) -> dict[str, list]:
    """Next-season fit to the target (next season's plain RAPM): Spearman and R^2 of a line fit the pair before."""
    pairs = {}
    for t, a in frames.items():
        if t + 1 in target:
            assert a.schema["player_id"] == target[t + 1].schema["player_id"], "player_id dtypes differ across seasons"
            p = (
                a.filter(pl.col("poss") >= floor)
                .join(
                    target[t + 1].filter(pl.col("poss") >= floor).select("player_id", pl.col("v").alias("nxt")),
                    on="player_id",
                )
                .drop_nans()
            )
            if p.height >= 30:
                pairs[t] = p
    sp, r2 = {}, {}
    for t, p in pairs.items():
        x, y = p["v"].to_numpy(), p["nxt"].to_numpy()
        sp[t] = float(spearmanr(x, y)[0])
        if t - 1 in pairs:
            q = pairs[t - 1]
            b, a0 = np.polyfit(q["v"].to_numpy(), q["nxt"].to_numpy(), 1)
            r2[t] = float(1 - ((y - (a0 + b * x)) ** 2).sum() / ((y - y.mean()) ** 2).sum())
    return {"spearman": sp, "r2": r2}


def _summ(d: dict[int, float]) -> list[float]:
    v = np.array(list(d.values()))
    return [float(v.mean()), float(v.std(ddof=1) / np.sqrt(v.size)), int(v.size)] if v.size > 1 else [float("nan")] * 3


def _paired(a: dict[int, float], b: dict[int, float]) -> list[float]:
    keys = sorted(set(a) & set(b))
    return _summ({k: a[k] - b[k] for k in keys})


def _vs_baseline(z: dict, zb: dict, train, frozen: float, frozen_b: float, plain: dict, floor: int) -> dict:
    """This prior at (CHOSEN_SCALE, frozen) minus the baseline's at (BASELINE_SCALE, its frozen), paired by season.

    Held-out MSE (basis points) is paired on the same games: both OUTs read the same possessions, which the
    caller checks through the ``k = 0`` (no prior) curves. Next-season Spearman / R^2 are against the same
    plain-RAPM targets.
    """
    kc, kb = PRIOR_SCALES.index(CHOSEN_SCALE), PRIOR_SCALES.index(BASELINE_SCALE)

    def mse(zz, ki, alpha):
        return {s: float(zz[s]["cv_sse"][ki][:, np.isclose(GRID, alpha)].sum() / zz[s]["cv_n"].sum()) for s in train}

    m_new, m_old = mse(z, kc, frozen), mse(zb, kb, frozen_b)
    f_new = _forecast({s: _adj(v, kc, frozen) for s, v in z.items()}, plain, floor)
    f_old = _forecast({s: _adj(v, kb, frozen_b) for s, v in zb.items()}, plain, floor)
    d = _paired(m_new, m_old)
    return {
        "heldout_mse_bp": [d[0] * 1e4, d[1] * 1e4, d[2]],
        "seasons_lower_mse": int(sum(m_new[s] < m_old[s] for s in train)),
        **{m: _paired(f_new[m], f_old[m]) for m in ("spearman", "r2")},
        "baseline_forecast": {m: _summ(f_old[m]) for m in ("spearman", "r2")},
    }


def _league_report(out: Path, league: str, baseline: Path | None = None) -> dict:
    seasons, train, _, floor, sc_floor = LEAGUES[league]
    z = {s: dict(np.load(f)) for s in seasons if (f := out / f"{league}_{s}_rs.npz").exists()}
    missing = sorted(set(train) - set(z))
    if missing:
        raise SystemExit(f"{league}: no curves for training seasons {missing}; run `curves` first")
    old_grid = np.isin(np.round(GRID, 6), np.round(DEFAULT_RAPM_ALPHAS, 6))
    pooled = {k: sum(z[s]["cv_sse"][ki].sum(axis=0) for s in train) for ki, k in enumerate(PRIOR_SCALES)}
    picks = {k: _pick(c) for k, c in pooled.items()}
    k1, kc = PRIOR_SCALES.index(1.0), PRIOR_SCALES.index(CHOSEN_SCALE)
    frozen = picks[CHOSEN_SCALE]
    n_tot = sum(z[s]["cv_n"].sum() for s in train)
    best_mse = {k: float(pooled[k].min() / n_tot) for k in PRIOR_SCALES}
    # per-season held-out MSE at each k's pooled pick, paired against k = 1 (SE over seasons)
    per = {
        k: {s: float(z[s]["cv_sse"][ki][:, np.isclose(GRID, picks[k])].sum() / z[s]["cv_n"].sum()) for s in train}
        for ki, k in enumerate(PRIOR_SCALES)
    }
    vs_k1 = {f"{k}": [x * 1e4 for x in _paired(per[k], per[1.0])[:2]] + [len(train)] for k in PRIOR_SCALES}
    rows, before, after, plain, spm = [], {}, {}, {}, {}
    for s, v in sorted(z.items()):
        old = float(GRID[old_grid][int(np.argmin(v["loo_mse"][old_grid]))])
        b, a = _adj(v, k1, old), _adj(v, kc, frozen)
        before[s], after[s], plain[s], spm[s] = b, a, _col(v, "rapm"), _col(v, "spm")
        q = lambda f: float(f.filter(pl.col("off_poss") >= sc_floor)["v"].std())  # noqa: E731
        rows.append({"season": s, "old_pick": old, "sd_adj_before": q(b), "sd_adj_after": q(a), "sd_rapm": q(plain[s]),
                     "sd_spm": q(spm[s]), "n": int(b.filter(pl.col("off_poss") >= sc_floor).height)})  # fmt: skip
    fc = {
        name: _forecast(fr, plain, floor)
        for name, fr in (("adj_before", before), ("adj_after", after), ("rapm", plain), ("spm", spm))
    }
    for k in PRIOR_SCALES:  # each prior scale at its own pooled pick
        ki = PRIOR_SCALES.index(k)
        fc[f"adj_k{k}"] = _forecast({s: _adj(v, ki, picks[k]) for s, v in z.items()}, plain, floor)
    stab = {name: _forecast(fr, fr, floor)["spearman"] for name, fr in (("adj_before", before), ("adj_after", after))}
    vs_base = None
    if baseline is not None:
        zb = {s: dict(np.load(f)) for s in seasons if (f := baseline / f"{league}_{s}_rs.npz").exists()}
        if set(zb) != set(z):
            raise SystemExit(f"{league}: the baseline has seasons {sorted(zb)}, this OUT {sorted(z)}")
        k0 = PRIOR_SCALES.index(0.0)
        for s in z:  # k = 0 fits no prior: identical curves prove both OUTs read the same possessions and folds
            if not np.allclose(z[s]["cv_sse"][k0], zb[s]["cv_sse"][k0], rtol=1e-9):
                raise SystemExit(f"{league} {s}: the k = 0 curves differ, so the two OUTs read different possessions")
        frozen_b = _pick(sum(zb[s]["cv_sse"][PRIOR_SCALES.index(BASELINE_SCALE)].sum(axis=0) for s in train))
        vs_base = {"baseline_frozen": frozen_b, **_vs_baseline(z, zb, train, frozen, frozen_b, plain, floor)}
    return {
        "vs_baseline": vs_base,
        "frozen": frozen, "scale": CHOSEN_SCALE, "picks": {f"{k}": p for k, p in picks.items()}, "best_mse": best_mse, "mse_vs_k1_bp": vs_k1,
        "seasons": rows,
        "forecast": {n: {m: _summ(d) for m, d in f.items()} for n, f in fc.items()},
        "after_minus_before": {m: _paired(fc["adj_after"][m], fc["adj_before"][m]) for m in ("spearman", "r2")},
        "after_minus_rapm": {m: _paired(fc["adj_after"][m], fc["rapm"][m]) for m in ("spearman", "r2")},
        "rank_stability": {n: _summ(d) for n, d in stab.items()},
        "rank_stability_after_minus_before": _paired(stab["adj_after"], stab["adj_before"]),
    }  # fmt: skip


def report(out: Path, baseline: Path | None = None) -> None:
    for d, rule in ((out, "weighted"), (baseline, "equal")):
        stamp = d / "curves_config.json" if d else None
        if stamp and stamp.exists() and json.loads(stamp.read_text())["prior_rule"] != rule:
            raise SystemExit(f"{d} holds curves fit under another prior rule than {rule!r}")
    res = {lg: _league_report(out, lg, baseline) for lg in LEAGUES}
    (out / "report.json").write_text(json.dumps(res, indent=1))
    sse = [
        {
            "league": lg,
            "season": s,
            "k": k,
            "alpha": GRID.tolist(),
            "sse": np.load(f)["cv_sse"][ki].sum(axis=0).tolist(),
        }
        for lg, (seasons, *_) in LEAGUES.items()
        for s in seasons
        if (f := out / f"{lg}_{s}_rs.npz").exists()
        for ki, k in enumerate(PRIOR_SCALES)
    ]
    pl.DataFrame(sse).explode("alpha", "sse").write_parquet(out / "cv_sse.parquet")
    with pl.Config(tbl_rows=-1, tbl_cols=-1, tbl_width_chars=250, float_precision=3):
        for lg, r in res.items():
            print(
                f"\n== {lg}: frozen {r['frozen']:,.0f} at prior scale {r['scale']}; pooled picks per scale {r['picks']}"
            )
            print("held-out MSE vs k=1, basis points (mean, SE):", r["mse_vs_k1_bp"])
            print(pl.DataFrame(r["seasons"]))
            print("forecast (mean, SE, pairs):", json.dumps(r["forecast"]))
            print("after - before:", r["after_minus_before"], "after - rapm:", r["after_minus_rapm"])
            print("rank stability:", r["rank_stability"], "after - before:", r["rank_stability_after_minus_before"])
            if r["vs_baseline"]:
                print("this prior minus the baseline (mean, SE, seasons):", json.dumps(r["vs_baseline"]))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="fit_adj_rapm_penalty")
    ap.add_argument("stage", choices=["spm", "curves", "report"])
    ap.add_argument("out", type=Path)
    ap.add_argument(
        "--nba-raw", default="https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-stats-raw/main/nba_stats/json"
    )
    ap.add_argument(
        "--wnba-raw",
        default="https://raw.githubusercontent.com/sportsdataverse/wehoop-wnba-stats-raw/main/wnba_stats/json",
    )
    ap.add_argument("--league", choices=list(LEAGUES), default=None, help="spm / curves for one league only")
    ap.add_argument("--prior-rule", choices=list(PRIOR_RULES), default="weighted", help="curves: the SPM prior's fit")
    ap.add_argument("--baseline", type=Path, default=None, help="report: an OUT of `curves --prior-rule equal`")
    a = ap.parse_args(argv)
    if a.league and a.stage != "report":
        for other in [lg for lg in LEAGUES if lg != a.league]:
            LEAGUES.pop(other)
    if a.stage == "spm":
        spm(a.out, {"nba": a.nba_raw, "wnba": a.wnba_raw})
    elif a.stage == "curves":
        curves(a.out, {"nba": a.nba_raw, "wnba": a.wnba_raw}, a.prior_rule)
    else:
        report(a.out, a.baseline)
    return 0


if __name__ == "__main__":
    sys.exit(main())
