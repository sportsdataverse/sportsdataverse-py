"""Fit the shrinkage constants of ``cfb_special_teams_phase`` and score its pre-registered gate.

Pre-registered (2014-2023 train, 2024-2025 holdout reported only):

* plays: the released pbp of FBS-vs-FBS games (schedule divisions), the corrupt 2024 game removed, through the
  module's own row selection (punt, kickoff and FG rows with EPA, not garbage time by the score-margin rule);
* split-half by the game parity of the phase's own team (games ordered by season type, week, game id); per season
  ``c`` = covariance of the halves' raw values across teams, ``v`` = mean of their variances, ``h`` = harmonic mean
  of the half opportunity counts; noise per opportunity ``e = (v - c) h``; ``k = sum(e) / sum(c)`` over the train
  seasons (no signal, ``k`` infinite, when ``sum(c) <= 0``);
* gate: per phase, the train-mean split-half Spearman-Brown of the shrunk value (each half shrunk with its own league
  mean and counts, at the frozen ``k``) >= the raw value's;
* FG: per kicker-season ``d`` = sum of ``made - p`` minus ``n`` times the season's league mean, ``V`` = sum of
  ``p (1 - p)``; ``tau2 = sum(d^2 - V) / sum(n (n - 1))`` and ``kappa = (sum V / sum n) / tau2 - 1`` over the train
  kicker-seasons; the shrunk kicker value's year-over-year Pearson correlation is reported (train and holdout pairs).

Input: the cfbfastR-cfb-data checkout's released pbp and schedule parquets::

    uv run python tools/fit_cfb_special_teams_phase.py --data-repo ../cfbfastR-dev/cfbfastR-cfb-data --out build/st

Writes ``halves.csv``, ``fg_kickers.csv``, ``split_half_by_season.csv``, ``summary.csv`` and ``meta.json`` and
prints the constants.
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.cfb.cfb_special_teams_phase import (
    PHASES,
    _fg_attempts,
    _fg_kicker_values,
    _fill_make_prob,
    _frame,
    _kept,
    _phase_plays,
)

TRAIN = tuple(range(2014, 2024))
HOLDOUT = (2024, 2025)
BAD_GAMES = ("401635537",)
_PBP_COLUMNS = (
    "game_id",
    "seasonType",
    "week",
    "pos_team",
    "pos_team_id",
    "def_pos_team_id",
    "EPA",
    "punt",
    "kickoff_play",
    "fg_attempt",
    "fg_made",
    "fg_make_prob",
    "fg_kicker_player_id",
    "period",
    "pos_score_diff_start",
    "season",
    "start.yardsToEndzone",
)


def _head(repo: Path) -> str:
    sha = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    dirty = subprocess.run(["git", "-C", str(repo), "status", "--porcelain"], capture_output=True, text=True).stdout
    return sha + ("+dirty" if dirty.strip() else "")


def load_season(data_repo: Path, season: int) -> pl.DataFrame:
    """Released pbp of one season's FBS-vs-FBS games, every play type."""
    pbp = pl.read_parquet(data_repo / f"cfb/pbp/parquet/play_by_play_{season}.parquet", columns=list(_PBP_COLUMNS))
    sched = pl.read_parquet(
        data_repo / f"cfb/cfb_schedules/parquet/cfb_schedules_{season}.parquet",
        columns=["game_id", "home_division", "away_division"],
    )
    fbs = sched.filter((pl.col("home_division") == "fbs") & (pl.col("away_division") == "fbs")).select(
        game_id=pl.col("game_id").cast(pl.Utf8)
    )
    pbp = pbp.with_columns(game_id=pl.col("game_id").cast(pl.Utf8))
    assert pbp.schema["game_id"] == fbs.schema["game_id"]
    return pbp.join(fbs, on="game_id", how="semi").filter(~pl.col("game_id").is_in(BAD_GAMES))


def season_halves(plays: pl.DataFrame, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Per phase, team and half (odd/even game of the rated team): raw, n, and the half's league mean m; FG kickers."""
    df = _fill_make_prob(_frame(plays))
    kept = _kept(df)
    order = df.select("game_id", "seasonType", "week").unique("game_id")
    units = _phase_plays(kept).join(order, on="game_id", how="left")
    parity = (
        units.select("phase", "team_id", "game_id", "seasonType", "week")
        .unique()
        .sort("seasonType", "week", "game_id")
        .with_columns(odd=pl.int_range(pl.len()).over("phase", "team_id") % 2 == 0)
        .select("phase", "team_id", "game_id", "odd")
    )
    u = units.join(parity, on=["phase", "team_id", "game_id"], how="left")
    halves = (
        u.group_by("phase", "odd", "team_id")
        .agg(raw=pl.col("v").mean(), n=pl.len())
        .join(u.group_by("phase", "odd").agg(m=pl.col("v").mean()), on=["phase", "odd"])
        .with_columns(season=pl.lit(season))
    )
    fg = _fg_kicker_values(_fg_attempts(kept), 0.0).drop("shrunk").with_columns(season=pl.lit(season))
    return halves, fg


def split_half(halves: pl.DataFrame, k: dict[str, float] | None) -> pl.DataFrame:
    """Per season and phase: raw split-half stats (and the shrunk value's, when ``k`` is given)."""
    rows = []
    for (season, phase), h in halves.group_by("season", "phase", maintain_order=True):
        a, b = h.filter(pl.col("odd")), h.filter(~pl.col("odd"))
        both = a.join(b, on="team_id", suffix="_2")
        assert both.height >= 10, f"{season} {phase}: {both.height} teams in both halves"
        n1, n2 = both["n"].cast(pl.Float64).to_numpy(), both["n_2"].cast(pl.Float64).to_numpy()
        values = {"raw": (both["raw"].to_numpy(), both["raw_2"].to_numpy())}
        if k is not None:
            kp = k[phase]
            m1, m2 = both["m"].to_numpy(), both["m_2"].to_numpy()
            values["shrunk"] = (
                m1 + n1 / (n1 + kp) * (values["raw"][0] - m1),
                m2 + n2 / (n2 + kp) * (values["raw"][1] - m2),
            )
        n = np.concatenate([n1, n2])
        for value, (x, y) in values.items():
            r = float(np.corrcoef(x, y)[0, 1])
            c = float(np.cov(x, y)[0, 1])
            v = float((np.var(x, ddof=1) + np.var(y, ddof=1)) / 2)
            hm = float(len(n) / np.sum(1.0 / n))
            rows.append(
                {
                    "season": season,
                    "phase": phase,
                    "value": value,
                    "teams": both.height,
                    "r": r,
                    "sb": 2 * r / (1 + r),
                    "cov": c,
                    "var": v,
                    "h": hm,
                    "noise": (v - c) * hm,
                }
            )
    return pl.DataFrame(rows)


def fit_k(sh: pl.DataFrame) -> dict[str, float]:
    """``k`` per phase: train ratio of sums of noise over covariance (infinite with no signal)."""
    t = sh.filter(pl.col("season").is_in(TRAIN) & (pl.col("value") == "raw"))
    out = {}
    for phase in PHASES:
        p = t.filter(pl.col("phase") == phase)
        assert p.height == len(TRAIN), phase
        c = float(p["cov"].sum())
        out[phase] = float(p["noise"].sum()) / c if c > 0 else math.inf
    return out


def fit_kappa(fg: pl.DataFrame) -> float:
    """Beta-binomial prior strength by moments over the train kicker-seasons (infinite with no signal)."""
    t = fg.filter(pl.col("season").is_in(TRAIN))
    n = t["n"].cast(pl.Float64).to_numpy()
    d = t["dsum"].to_numpy() - n * t["mu"].to_numpy()
    v = t["v"].to_numpy()
    tau2 = float(np.sum(d**2 - v) / np.sum(n * (n - 1)))
    return float(np.sum(v) / np.sum(n)) / tau2 - 1 if tau2 > 0 else math.inf


def gate(sh: pl.DataFrame) -> pl.DataFrame:
    """Per phase: train-mean SB of raw and shrunk, seasons where shrunk >= raw, holdout means, and the verdict."""
    w = sh.pivot(on="value", index=["season", "phase"], values="sb")
    tr, ho = w.filter(pl.col("season").is_in(TRAIN)), w.filter(pl.col("season").is_in(HOLDOUT))
    out = tr.group_by("phase").agg(
        sb_raw=pl.col("raw").mean(),
        sb_shrunk=pl.col("shrunk").mean(),
        seasons_shrunk_ge_raw=(pl.col("shrunk") >= pl.col("raw")).sum(),
    )
    hold = ho.group_by("phase").agg(sb_raw_holdout=pl.col("raw").mean(), sb_shrunk_holdout=pl.col("shrunk").mean())
    order = {p: i for i, p in enumerate(PHASES)}
    return (
        out.join(hold, on="phase", how="left")
        .with_columns(passed=pl.col("sb_shrunk") >= pl.col("sb_raw"))
        .sort(pl.col("phase").replace_strict(order, return_dtype=pl.Int64))
    )


def fg_yoy(fg: pl.DataFrame, kappa: float) -> pl.DataFrame:
    """Year-over-year Pearson of the kicker value (raw and shrunk) over kickers with attempts in s and s+1.

    ``r_*`` correlate the values as published (the pre-registered reading); ``r_*_centred`` take the season's league
    mean out first, which the level correlation otherwise mixes in. "holdout" pairs end in 2024 or 2025.
    """
    n = pl.col("n").cast(pl.Float64)
    k = (
        fg.group_by("season", "kicker_id")
        .agg(n=pl.col("n").sum(), dsum=pl.col("dsum").sum(), mu=pl.col("mu").first())
        .with_columns(raw=pl.col("dsum") / n)
        .with_columns(shrunk=pl.col("mu") + n / (n + kappa) * (pl.col("raw") - pl.col("mu")))
    )
    nxt = k.with_columns(season=pl.col("season") - 1).select(
        "season", "kicker_id", raw_next="raw", shrunk_next="shrunk", mu_next="mu"
    )
    pairs = k.join(nxt, on=["season", "kicker_id"])
    rows = []
    for label, seasons in (("train", TRAIN[:-1]), ("holdout", (2023, 2024))):
        p = pairs.filter(pl.col("season").is_in(seasons))
        rows.append(
            {
                "pairs": label,
                "n_pairs": p.height,
                "r_raw": float(np.corrcoef(p["raw"], p["raw_next"])[0, 1]),
                "r_shrunk": float(np.corrcoef(p["shrunk"], p["shrunk_next"])[0, 1]) if math.isfinite(kappa) else None,
                "r_raw_centred": float(np.corrcoef(p["raw"] - p["mu"], p["raw_next"] - p["mu_next"])[0, 1]),
                "r_shrunk_centred": float(np.corrcoef(p["shrunk"] - p["mu"], p["shrunk_next"] - p["mu_next"])[0, 1])
                if math.isfinite(kappa)
                else None,
            }
        )
    return pl.DataFrame(rows)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-repo", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    meta = {"sdv_py": _head(Path(__file__).parent.parent), "data_repo": _head(a.data_repo)}
    (a.out / "meta.json").write_text(json.dumps(meta, indent=1))
    hs, fs = [], []
    for season in (*TRAIN, *HOLDOUT):
        h, f = season_halves(load_season(a.data_repo, season), season)
        hs.append(h)
        fs.append(f)
        print(season, "done", flush=True)
    halves, fg = pl.concat(hs), pl.concat(fs)
    halves.write_csv(a.out / "halves.csv")
    fg.write_csv(a.out / "fg_kickers.csv")
    k = fit_k(split_half(halves, None))
    sh = split_half(halves, k)
    sh.write_csv(a.out / "split_half_by_season.csv")
    g = gate(sh)
    g.write_csv(a.out / "summary.csv")
    kappa = fit_kappa(fg)
    yoy = fg_yoy(fg, kappa)
    yoy.write_csv(a.out / "fg_yoy.csv")
    with pl.Config(tbl_rows=50, tbl_cols=20, tbl_width_chars=250, float_precision=4):
        print(g)
        print(yoy)
    print("_K_PHASE = {")
    for phase in PHASES:
        print(f'    "{phase}": {k[phase]:.1f},')
    print("}")
    print(f"_FG_KAPPA = {kappa:.1f}")


if __name__ == "__main__":
    main()
