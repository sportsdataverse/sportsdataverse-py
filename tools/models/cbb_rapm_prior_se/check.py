"""Are a box-prior RAPM's standard errors honest once the prior's own error is added? (ACC-2026-0236)

``solve_rapm_league(prior_mean=...)`` shrinks to a box-score prior and, by default, treats that prior as
known. The college producers measured the result on 2026-09-02: refit on odd and even games, the men's
2024 ratings agree within two sampling standard errors for 80% / 91% / 83% of players (offense, defense,
net) where 95.4% is nominal, so the box prior was never published
(``ops/experiments/rapm_se_calibration.py`` in ncaa-mbb-hoops-data). ``prior_variance=True`` adds the
missing term; this script asks the same split-half question of it, with the producers' own code for
everything but the standard error of the prior.

Rule, written before any number below was computed
--------------------------------------------------
* **Data.** Published stats.ncaa.org possessions, rosters and player boxes (the producer repositories).
  Men 2017, 2019, 2022, 2024; women 2022, 2024. Men 2019 and 2024 are the two seasons the fault was
  found on; the other four have not been looked at for this question.
* **Estimators.** ``spm`` (one season, box prior) and ``pooled_spm`` (three seasons, box prior), with
  the producers' frozen settings. ``flat`` is not affected and not refitted.
* **Prior error.** :func:`jackknife_prior_se`: delete one game at a time from a player's own box score
  and recompute their prior. Nothing in it is tuned, and it reads the same half's games as the prior.
  The box model's coefficients are held fixed, and both halves share them, so their own error is neither in
  the term nor visible to this check.
* **Pass.** The producers' gate 5(d), unchanged: sampling-SE coverage of ``orapm``, ``drapm`` and
  ``rapm_net`` all inside [0.92, 0.98], for both estimators in all six seasons.
* **Also reported, not part of the pass:** the spread of z (1 is right), how much wider the published
  posterior errors get, and gate 5(b), Spearman(possessions, ``rapm_net_se``) <= -0.80, on the full season.
* **Whatever the result,** the option stays off by default and no published file changes. A fail is
  recorded here as a fail; the jackknife is not adjusted and scored again on these seasons.

Result, 2026-12-26: a fail. With the term, nine of the twelve cells are inside the band, all six of ``pooled_spm``
among them. The three misses are ``spm`` on offense only: men 2022 (0.9199), men 2024 (0.9157) and women 2022 (0.9170).
Without the term no cell passes. Coverage of offense / defense / net:

==========  =====================  ======================  =====================  =======================
season      ``spm``, prior fixed   ``spm``, with the term  ``pooled_spm``, fixed  ``pooled_spm``, with it
==========  =====================  ======================  =====================  =======================
men 2017    0.820 / 0.912 / 0.842  0.924 / 0.941 / 0.932   0.856 / 0.938 / 0.877  0.941 / 0.959 / 0.946
men 2019    0.804 / 0.919 / 0.844  0.930 / 0.948 / 0.934   0.845 / 0.941 / 0.873  0.943 / 0.964 / 0.947
men 2022    0.814 / 0.922 / 0.844  0.920 / 0.950 / 0.933   0.866 / 0.946 / 0.887  0.943 / 0.966 / 0.953
men 2024    0.808 / 0.915 / 0.836  0.916 / 0.947 / 0.936   0.850 / 0.939 / 0.873  0.936 / 0.964 / 0.950
women 2022  0.695 / 0.848 / 0.728  0.917 / 0.950 / 0.926   0.761 / 0.880 / 0.787  0.935 / 0.962 / 0.943
women 2024  0.723 / 0.851 / 0.753  0.922 / 0.946 / 0.929   0.781 / 0.883 / 0.812  0.935 / 0.958 / 0.943
==========  =====================  ======================  =====================  =======================

The spread of the offense z is 1.11 to 1.15 in ``spm`` and 1.04 to 1.08 in ``pooled_spm``. The published
posterior errors would widen little (the median ``orapm_se`` by 1.0% to 2.2%), and gate 5(b) holds in all twelve cells;
without the term ``pooled_spm`` misses it for the women's 2024 season (-0.795).
A share can move by a player or so between runs, because the producers' code does not fix the row order of its
sums. Men 2022 misses by one player; the other two miss by more, so the verdict does not hang on that.

Usage::

    uv run python tools/models/cbb_rapm_prior_se/check.py --league mbb --producer <ncaa-mbb-hoops-data> --season 2024
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl

from sportsdataverse.mbb.mbb_ncaa_rapm_league import (
    DEFAULT_RIDGE_LAMBDA,
    aggregate_stints,
    season_slice,
    solve_rapm_league,
    split_half_se_check,
    stack_seasons,
)

HERE = Path(__file__).resolve().parent
SEASONS = {"mbb": (2017, 2019, 2022, 2024), "wbb": (2022, 2024)}
#: Each league's exposure shrink, frozen by the producers' development seasons.
SHRINK_K = {"mbb": 100.0, "wbb": 0.0}
#: Below this many games a player's own jackknife is not usable; the pooled per-possession variance is.
MIN_GAMES = 3
COLS = ("orapm", "drapm", "rapm_net")


def _spm_predict(tot: np.ndarray, poss: np.ndarray, mins: np.ndarray, names: list[str], spm: dict) -> np.ndarray:
    """``(n, 2)`` offense and defense priors from box totals: the producers' ``box_features`` + ``spm_prior`` math."""
    c = {k: tot[:, i] for i, k in enumerate(names)}
    with np.errstate(divide="ignore", invalid="ignore"):
        rates = [100.0 * c[k] / poss for k in names] + [
            c["pts"] / (2.0 * (c["fga"] + 0.44 * c["fta"])),
            (c["fgm"] + 0.5 * c["tpm"]) / c["fga"],
            c["tpa"] / c["fga"],
            c["fta"] / c["fga"],
            mins / poss,
        ]
    x = np.column_stack(rates)
    z = (np.where(np.isfinite(x), x, 0.0) - spm["mean"]) / spm["sd"]
    return np.column_stack([z @ spm["models"][s][0] + spm["models"][s][1] for s in ("orapm", "drapm")])


def jackknife_prior_se(
    box: pl.DataFrame, names: list[str], spm: dict, exposure: pl.DataFrame, shrink_k: float
) -> pl.DataFrame:
    """Delete-one-game jackknife of each player's box prior: ``orapm_prior_se``, ``drapm_prior_se``, ``prior_od_cov``.

    ``box`` has a row per player and game (``person_id``, ``contest_id``, ``o_poss``, ``mins``, the box
    counts). A player with fewer than :data:`MIN_GAMES` games takes the possession-weighted average of
    ``variance * possessions`` over the others, divided by their own possessions. The exposure shrink
    ``poss / (poss + k)`` scales the error as it scales the prior.
    """
    g = (
        box.group_by("person_id", "contest_id")
        .agg(pl.col("o_poss", "mins", *names).sum())
        .filter(pl.col("o_poss") > 0)
        .sort("person_id", "contest_id")
    )
    cols = ["o_poss", "mins", *names]
    one = g.select(cols).to_numpy().astype(np.float64)
    total = g.select(pl.col(cols).sum().over("person_id")).to_numpy().astype(np.float64)
    left = total - one
    pred = _spm_predict(left[:, 2:], left[:, 0], left[:, 1], names, spm)
    n = pl.len().over("person_id")
    j = g.select("person_id", "o_poss").with_columns(
        pl.Series("o", pred[:, 0]), pl.Series("d", pred[:, 1]), n.alias("n")
    )
    keep = j.filter(pl.col("n") >= MIN_GAMES).with_columns(
        (pl.col(c) - pl.col(c).mean().over("person_id")).alias(c) for c in ("o", "d")
    )
    f = (pl.col("n").first() - 1) / pl.col("n").first()
    var = keep.group_by("person_id").agg(
        (f * (pl.col("o") ** 2).sum()).alias("vo"),
        (f * (pl.col("d") ** 2).sum()).alias("vd"),
        (f * (pl.col("o") * pl.col("d")).sum()).alias("c"),
    )
    p = g.group_by("person_id").agg(pl.col("o_poss").sum()).join(var, on="person_id", how="left")
    have = p.drop_nulls()
    w = have["o_poss"].cast(pl.Float64)
    pooled = {k: float((have[k] * w * w).sum() / w.sum()) for k in ("vo", "vd", "c")}
    out = (
        p.with_columns(pl.col(k).fill_null(pooled[k] / pl.col("o_poss")) for k in pooled)
        .rename({"person_id": "player_id"})
        .join(exposure, on="player_id", how="inner")
    )
    s = pl.col("poss") / (pl.col("poss") + shrink_k)
    return out.select(
        "player_id",
        (s * pl.col("vo").sqrt()).alias("orapm_prior_se"),
        (s * pl.col("vd").sqrt()).alias("drapm_prior_se"),
        (s * s * pl.col("c")).alias("prior_od_cov"),
    )


def _producer(root: Path) -> tuple[Any, Any]:
    """The producer's ``build_rapm_league`` and ``rapm_stabilization`` modules, reading ``root``'s own files."""
    sys.path[:0] = [str(root / "ops" / "experiments"), str(root / "ops")]
    import build_rapm_league as brl  # type: ignore[import-not-found]
    import rapm_stabilization as stab  # type: ignore[import-not-found]

    stab._file = brl._data_file
    return brl, stab


def run(lg: str, season: int, root: Path) -> dict[str, Any]:
    """Split-half coverage of both estimators for one season, with the prior's error left out and added."""
    brl, stab = _producer(root)
    names = list(stab._BOX_COUNTS)
    bridge = brl.person_bridge(lg)
    resolved, usable = {}, {}
    for s in range(season - 3, season + 1):
        got = brl.resolve_season(lg, s, bridge)
        usable[s] = got["usable_fraction"] if got else 0.0
        if usable[s] >= brl.USABLE_FRACTION_FLOOR:
            resolved[s] = brl.to_person(got["resolved"], bridge, s)
    pool = [s for s in range(season - brl.MULTI_YEAR_WINDOW + 1, season) if s in resolved]
    if season not in resolved or len(pool) != brl.MULTI_YEAR_WINDOW - 1:
        raise SystemExit(f"{lg} {season}: a season is under the usable floor: {usable}")
    base = {s: stab._fit(aggregate_stints(resolved[s]))[0] for s in range(season - 3, season) if s in resolved}
    spm = stab.fit_spm(lg, season, bridge, base)
    box = (
        pl.read_parquet(brl._data_file(lg, "player_box", season))
        .select(pl.col("contest_id").cast(pl.Int64, strict=False), "player_id", "mins", "o_poss", *names)
        .join(bridge.filter(pl.col("season") == season).select("player_id", "person_id"), on="player_id", how="inner")
    )

    def design(part: pl.DataFrame, half: int | None, pooled: bool) -> tuple[pl.DataFrame, pl.DataFrame]:
        st = aggregate_stints(part)
        if not pooled:
            return st, st
        old = {s: resolved[s] if half is None else resolved[s].filter(pl.col("contest_id") % 2 == half) for s in pool}
        return st, stack_seasons(
            {**{s: aggregate_stints(r) for s, r in old.items()}, season: st}, season, brl.DECAY[lg]
        )

    def inputs(part: pl.DataFrame, half: int | None, pooled: bool) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
        st, x = design(part, half, pooled)
        ids = part["contest_id"].unique()
        exposure = stab._exposure(st)
        prior = stab.spm_prior(spm, stab.box_features(lg, season, bridge, set(ids.to_list())), exposure, SHRINK_K[lg])
        se = jackknife_prior_se(
            box.filter(pl.col("contest_id").is_in(ids.implode())), names, spm, exposure, SHRINK_K[lg]
        )
        return st, x, prior.join(se, on="player_id", how="left")

    def solve(
        st: pl.DataFrame, x: pl.DataFrame, prior: pl.DataFrame, pooled: bool, widen: bool
    ) -> tuple[pl.DataFrame, dict]:
        players, info = solve_rapm_league(x, ridge_lambda=DEFAULT_RIDGE_LAMBDA, prior_mean=prior, prior_variance=widen)
        return (season_slice(players, st) if pooled else players), info

    lo, hi = brl.SE_SAMPLING_COVERAGE_BAND
    out: dict[str, Any] = {"league": lg, "season": season, "usable_fraction": usable[season], "band": [lo, hi]}
    for name, pooled in (("spm", False), ("pooled_spm", True)):
        cell: dict[str, Any] = {}
        full = {}
        # One input for both solves: rebuilding it reorders the prior's rows, which moves a rating by up to 3e-8.
        season_inputs = inputs(resolved[season], None, pooled)
        for label, widen in (("prior_fixed", False), ("prior_variance", True)):
            _, s = split_half_se_check(resolved[season], refit=lambda p, h: solve(*inputs(p, h, pooled), pooled, widen))
            full[label], info = solve(*season_inputs, pooled, widen)
            cov = {c: s[f"coverage_sampling_{c}"] for c in COLS}
            cell[label] = {
                "n_players": s["n_players"],
                "coverage": cov,
                "z_sd": {c: s[f"z_sd_sampling_{c}"] for c in COLS},
                "posterior_coverage_net": s["coverage_rapm_net"],
                "pass": all(lo <= v <= hi for v in cov.values()),
                "poss_se_spearman": poss_se_spearman(full[label]),
                "prior_se_mean": info.get("prior_se_mean"),
            }
            print(lg, season, name, label, {k: round(v, 4) for k, v in cov.items()}, cell[label]["pass"], flush=True)
        j = full["prior_fixed"].join(full["prior_variance"], on="player_id", suffix="_w")
        if j.height != full["prior_fixed"].height or not all(j[c].equals(j[f"{c}_w"]) for c in COLS):
            raise RuntimeError("prior_variance moved a rating")
        cell["median_widening"] = {
            f"{c}_se{k}": float((j[f"{c}_se{k}_w"] / j[f"{c}_se{k}"]).median()) for c in COLS for k in ("", "_sampling")
        }
        out[name] = cell
    return out


def poss_se_spearman(players: pl.DataFrame) -> float:
    """Spearman of possessions with the published net standard error (the producers' gate 5(b))."""
    x = players.select((pl.col("off_poss") + pl.col("def_poss")).alias("p"), "rapm_net_se")
    return float(x.select(pl.corr("p", "rapm_net_se", method="spearman")).item())


def main() -> int:
    ap = argparse.ArgumentParser(description="Split-half coverage of the box-prior RAPM standard errors")
    ap.add_argument("--league", choices=tuple(SEASONS), required=True)
    ap.add_argument("--producer", type=Path, required=True, help="checkout of ncaa-{mbb,wbb}-hoops-data")
    ap.add_argument("--season", type=int, nargs="*", help="default: the rule's seasons")
    a = ap.parse_args()
    for season in a.season or SEASONS[a.league]:
        res = run(a.league, season, a.producer.resolve())
        path = HERE / f"result_{a.league}_{season}.json"
        path.write_text(json.dumps(res, indent=2) + "\n", encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
