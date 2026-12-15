"""NFL N1.4 gate: should ``nfl_ratings.efficiency_ratings`` move onto the ``current`` adjusted-EPA engine?

The NFL opponent-adjustment track's N1 backtest (2026-11-27; its result is in the
:mod:`sportsdataverse.nfl.nfl_adjusted_epa` module docstring) chose the ``current`` engine
(``cfb_adjusted_epa(method="current")``, the CFB 43/37/27/21 margin rule; in sdv-py
:func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger`) for nfl-data's team summaries. Its item N1.4 keeps
``efficiency_ratings`` where it is until a separate gate on its own prediction backtest passes. This is that
gate: the N1 protocol, with today's ``efficiency_ratings`` as the reference arm.

Pins (written before anything was scored; none is tuned on the scored seasons):

* **Plays.** The ``nfl_model_pbp`` release (``load_nfl_model_pbp``, or ``--pbp-dir`` holding
  ``model_pbp_{season}.parquet``), regular season only.
* **Reference (``efficiency``).** ``efficiency_ratings`` exactly as :func:`sportsdataverse.nfl.nfl_ratings`
  fits it: ``config=tapered_ratings_config(RatingsConfig(), plays)`` and
  ``hfa_prior=season_hfa_prior(season)[0]``; rating ``adj_net``. (N1 scored the untapered default; this arm
  is what ships.)
* **Candidate (``current``).** :func:`sportsdataverse.nfl.nfl_adjusted_epa_ledger` on the same plays; rating
  = mean ``adj_off_epa`` minus mean ``adj_def_epa`` over the team's games (the N1 definition, which is
  ``net_adj_epa``).
* **Rating at week w.** Each arm fit on plays from weeks < w.
* **Scored games.** REG weeks >= 4, both teams with >= 3 games before week w (counted from the season's
  games), both arms rating both teams (paired). A game with no final result is not scored.
* **Margin model.** ``margin = scale * (home rating - away rating) + hfa * home`` (home = 0 at a neutral
  site). Each 2014-2023 season's two coefficients from the other nine; 2024 and 2025 from all of 2014-2023.
* **CI.** Paired MAE delta (current - efficiency), bootstrap over (season, week) clusters, 2,000 draws, seed 7.
* **Gate (the N1.3 thresholds, not re-chosen).** Pass only if the pooled 2014-2023 delta is < 0 with its
  95% upper bound < 0, no 2014-2023 season's delta is above +0.25, and the pooled 2024-2025 delta is <= 0.
  The holdout is scored once, and only after the 2014-2023 part passes (``score holdout`` refuses
  otherwise). A pass moves nothing by itself: the move and the refit of everything downstream of
  ``adj_net`` (the pregame model's constants) is its own change, with owner approval.

Caveat recorded with the pins: N1 already read the ``current`` arm's 2024-2025 holdout once (against
``pre598``), so that arm's holdout is not untouched; this gate's holdout comparison is new only in its
reference arm.

Result (2026-12-14, scored after the pins were committed; plays: the local nfl-data
``nfl/model_pbp`` 1999-2026 files written 2026-12-13): **FAIL on the 2014-2023 part, holdout not
scored.** 2,126 games; MAE ``efficiency`` 10.650 vs ``current`` 10.578; pooled delta -0.071
(95% cluster bootstrap [-0.148, +0.003]), so the upper bound is not below 0. No season is above
+0.25 (largest 2015 +0.214). ``efficiency_ratings`` stays on its engine.

Usage::

    python tools/validation/nfl_efficiency_n14_gate.py predict --out DIR [--pbp-dir DIR] 2014 ... 2025
    python tools/validation/nfl_efficiency_n14_gate.py score train --out DIR
    python tools/validation/nfl_efficiency_n14_gate.py score holdout --out DIR
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.nfl.nfl_adjusted_epa import nfl_adjusted_epa_ledger
from sportsdataverse.nfl.nfl_loaders import load_nfl_model_pbp
from sportsdataverse.nfl.nfl_prediction_constants import RatingsConfig, season_hfa_prior
from sportsdataverse.nfl.nfl_ratings import efficiency_ratings, tapered_ratings_config

TRAIN, HOLDOUT = list(range(2014, 2024)), [2024, 2025]
REF, CAND = "efficiency", "current"
MAX_SEASON_DELTA = 0.25
MIN_GAMES = 150  # a full season scores 207-224 (weeks 4+, both teams with 3 prior games)
N_BOOT, SEED = 2000, 7


def season_plays(season: int, pbp_dir: Path | None) -> pl.DataFrame:
    """Regular-season plays of one season, ``game_id`` as Utf8."""
    pbp = pl.read_parquet(pbp_dir / f"model_pbp_{season}.parquet") if pbp_dir else load_nfl_model_pbp([season])
    return pbp.filter(pl.col("season_type") == "REG").with_columns(pl.col("game_id").cast(pl.Utf8))


def season_games(plays: pl.DataFrame) -> pl.DataFrame:
    """One row per game: week, teams, home margin (``result``) and the home indicator."""
    return plays.group_by("game_id").agg(
        pl.col("week", "home_team", "away_team", "result").first(),
        home=pl.when(pl.col("location").first() == "Neutral").then(0).otherwise(1),
    )


def rate_efficiency(prior: pl.DataFrame, season: int) -> pl.DataFrame:
    """``adj_net`` as :func:`nfl_ratings` fits it (tapered home prior)."""
    cfg = RatingsConfig()
    hfa = season_hfa_prior(season, cfg) or (None, None)
    r = efficiency_ratings(prior, config=tapered_ratings_config(cfg, prior), hfa_prior=hfa[0])
    return r.select("team_id", rating="adj_net")


def rate_current(prior: pl.DataFrame) -> pl.DataFrame:
    """The ``current`` engine's season figure: mean adjusted offense minus mean adjusted defense."""
    ledger = nfl_adjusted_epa_ledger(prior)
    return ledger.group_by("team_id").agg(rating=pl.col("adj_off_epa").mean() - pl.col("adj_def_epa").mean())


def predict(season: int, pbp_dir: Path | None) -> pl.DataFrame:
    """Walk-forward rating differences of both arms for every scored game of ``season``."""
    plays = season_plays(season, pbp_dir)
    games = season_games(plays)
    long = pl.concat([games.select("week", t="home_team"), games.select("week", t="away_team")])
    out = []
    for w in sorted(games.filter(pl.col("week") >= 4)["week"].unique().to_list()):
        ok = long.filter(pl.col("week") < w).group_by("t").agg(n=pl.len()).filter(pl.col("n") >= 3)["t"]
        wk = games.filter(
            (pl.col("week") == w) & pl.col("home_team").is_in(ok.implode()) & pl.col("away_team").is_in(ok.implode())
        )
        prior = plays.filter(pl.col("week") < w)
        for arm, r in ((REF, rate_efficiency(prior, season)), (CAND, rate_current(prior))):
            if r.schema["team_id"] != wk.schema["home_team"]:
                raise TypeError(f"team key dtypes differ: {r.schema['team_id']} vs {wk.schema['home_team']}")
            out.append(
                wk.join(r.rename({"team_id": "home_team", "rating": "rh"}), on="home_team", how="left")
                .join(r.rename({"team_id": "away_team", "rating": "ra"}), on="away_team", how="left")
                .select(
                    "game_id",
                    "week",
                    "home",
                    margin=pl.col("result").cast(pl.Float64),
                    diff=pl.col("rh") - pl.col("ra"),
                    arm=pl.lit(arm),
                    season=pl.lit(season),
                )
            )
    return pl.concat(out)


def errors(preds: pl.DataFrame, test: list[int], fit_on: Callable[[int], list[int]]) -> pl.DataFrame:
    """Absolute errors of the margin model, its coefficients fit on ``fit_on(season)``."""
    errs = []
    for s in test:
        for arm in (REF, CAND):
            tr = preds.filter(pl.col("season").is_in(fit_on(s)) & (pl.col("arm") == arm))
            te = preds.filter((pl.col("season") == s) & (pl.col("arm") == arm))
            c = np.linalg.lstsq(np.column_stack([tr["diff"], tr["home"]]), tr["margin"].to_numpy(), rcond=None)[0]
            err = (te["margin"] - (c[0] * te["diff"] + c[1] * te["home"])).abs()
            errs.append(te.select("season", "week", "game_id", "arm").with_columns(err=err, scale=c[0], hfa=c[1]))
    return pl.concat(errs)


def deltas(errs: pl.DataFrame, seasons: list[int]) -> list[dict]:
    """Per-season and pooled paired MAE delta (current - efficiency) with the cluster-bootstrap 95% CI."""
    wide = errs.pivot(on="arm", index=["season", "week", "game_id"], values="err")
    rng, rows = np.random.default_rng(SEED), []
    for scope, df in [*((str(s), wide.filter(pl.col("season") == s)) for s in seasons), ("pooled", wide)]:
        d = (
            df.with_columns(d=pl.col(CAND) - pl.col(REF))
            .group_by("season", "week")
            .agg(s=pl.col("d").sum(), n=pl.len())
            .sort("season", "week")
        )
        s_, n_ = d["s"].to_numpy(), d["n"].to_numpy()
        idx = rng.integers(0, len(s_), size=(N_BOOT, len(s_)))
        lo, hi = np.percentile(s_[idx].sum(1) / n_[idx].sum(1), [2.5, 97.5])
        rows.append(
            {
                "scope": scope,
                "n": int(n_.sum()),
                f"mae_{REF}": float(df[REF].mean()),
                f"mae_{CAND}": float(df[CAND].mean()),
                "delta": float(s_.sum() / n_.sum()),
                "lo": float(lo),
                "hi": float(hi),
            }
        )
    return rows


def _fmt(row: dict) -> str:
    """A result row with floats shown to 3 places (the gate compares unrounded values)."""
    return str({k: round(v, 3) if isinstance(v, float) else v for k, v in row.items()})


def train_passes(rows: list[dict]) -> bool:
    """The 2014-2023 half of the gate: pooled delta and its upper bound < 0, no season above +0.25."""
    pooled = next(r for r in rows if r["scope"] == "pooled")
    return (
        pooled["delta"] < 0
        and pooled["hi"] < 0
        and all(r["delta"] <= MAX_SEASON_DELTA for r in rows if r["scope"] != "pooled")
    )


def main(argv: list[str] | None = None) -> int:
    """CLI: ``predict`` writes per-season walk-forward predictions; ``score`` grades a part.

    Args:
        argv: Arguments (default ``sys.argv[1:]``).

    Returns:
        Process exit code: 0 when the scored part passes, 1 when it fails or
        ``score holdout`` is refused because the train part did not pass.
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("predict")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--pbp-dir", type=Path)
    p.add_argument("seasons", type=int, nargs="+")
    s = sub.add_parser("score")
    s.add_argument("part", choices=["train", "holdout"])
    s.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)
    a.out.mkdir(parents=True, exist_ok=True)
    if a.cmd == "predict":
        for season in a.seasons:
            df = predict(season, a.pbp_dir)
            df.write_parquet(a.out / f"preds_{season}.parquet")
            print(f"{season}: {df.filter(pl.col('arm') == REF).height} games, null diffs {df['diff'].null_count()}")
        return 0
    preds = pl.concat([pl.read_parquet(a.out / f"preds_{x}.parquet") for x in TRAIN + HOLDOUT])
    unrated = preds.filter(pl.col("diff").is_null())
    if not unrated.is_empty():
        raise ValueError(f"an arm failed to rate a scored team: {unrated.head()}")
    preds = preds.drop_nulls("margin")  # a suspended game (2022_17_BUF_CIN) has no result to score
    per_season = preds.filter(pl.col("arm") == REF).group_by("season").len()
    if (short := per_season.filter(pl.col("len") < MIN_GAMES)).height:
        raise ValueError(f"seasons with fewer than {MIN_GAMES} scored games: {short.to_dicts()}")
    train = deltas(errors(preds, TRAIN, lambda x: [y for y in TRAIN if y != x]), TRAIN)
    passed = train_passes(train)
    lines = [f"N1.4 train 2014-2023 (delta = {CAND} - {REF}, negative = better)", *map(_fmt, train)]
    lines.append(f"train part: {'PASS' if passed else 'FAIL'}")
    ok = passed
    if a.part == "holdout":
        if not passed:
            print("\n".join([*lines, "holdout not scored: the 2014-2023 part failed"]))
            return 1
        hold = deltas(errors(preds, HOLDOUT, lambda x: TRAIN), HOLDOUT)
        pooled = next(r for r in hold if r["scope"] == "pooled")
        lines += ["N1.4 holdout 2024-2025", *map(_fmt, hold)]
        ok = pooled["delta"] <= 0
        lines.append(f"gate: {'PASS' if ok else 'FAIL'}")
    text = "\n".join(lines)
    (a.out / f"n14_{a.part}.txt").write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
