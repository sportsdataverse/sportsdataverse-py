"""Do the bonus and timeouts left improve college live win probability in close late games?

Run (any IP: the ESPN pbp / schedule / team-box releases)::

    uv run python tools/models/mbb_prediction/foul_timeout_design.py --league mbb
    uv run python tools/models/mbb_prediction/foul_timeout_design.py --league wbb

The rule below was written before any score was seen.

Inputs. Both are counted from the plays, each play reading only itself and earlier plays of its game:

* ``bonus_edge``: the home team's bonus state less the away team's. A team's state is set by its opponent's
  counted fouls (``PersonalFoul``; ESPN names no technical class, so technicals do not count) in the half, or in
  the quarter for women: 0 none, 1 the bonus (seventh of a half, fifth of a quarter), 2 the double bonus (tenth
  of a half). An overtime continues the last regulation period's count.
* ``timeout_edge``: timeouts the away team has called less those the home team has. Both teams start with the
  same allowance and gain the same in overtime, so this is home timeouts left less away timeouts left, without
  having to know which of the two allowances (media or non-media game) applies. The rule that a team can lose an
  unused first-half timeout is ignored.

Designs. ``today`` is the shipped booster's feature list, refitted here so both sides see the same seasons
(the shipped booster was itself fit on 2025). ``bonus_timeouts`` adds both inputs, each under a +1 constraint, and
is the only design the rule reads. ``bonus_only`` and ``timeouts_only`` are described, never chosen between.

Seasons. Rounds by early stopping on 2023 (fit on 2022), then a refit on 2022 + 2023, for each design. 2025 is
scored once. 2026 and 2024, the booster's holdout and confirmation seasons, are not read. Every design is fit
with three seeds and its loss is the mean of the three, so a difference between two seeds is not read as a
finding.

Pass mark, for each league on its own. The test plays are the one-possession ones (margin of 3 or less) in the last
four minutes of regulation or of an overtime, End Period and End Game rows left out, with the ratings
prior (home court alone where a game has no ratings). All three:

1. log loss at least 0.001 lower than ``today``, and the 95% interval (paired bootstrap over games) below 0;
2. over all of 2025's plays (the same End rows left out), the interval's upper end no higher than +0.0005;
3. on the test plays, a calibration slope no further from 1 than ``today``'s, give or take 0.02.

A pass is a reason to ask for a refit, which has gates and a holdout of its own; this script changes no booster. A
fail is recorded, and the same inputs are not tried again on 2025 with other settings.

Writes ``in_game_wp_<lg>_foul_timeout_design.json`` beside this script. ``count_check`` there compares the foul
counts with the release's own ``team_fouls_period`` on every counted foul of 2025.

Result, 2026-12-26: a fail in both leagues, on the first check. The counts equal the release's on every counted foul
of 2025, to five decimals of the share; the release applies the same foul rule in this package's own code, so that
checks the counting and not ESPN's feed. Log loss change against ``today`` (95% interval), 2025:

=======  ======================  ============================  ============================  ================
league   late close plays        ``bonus_timeouts``, late      ``bonus_timeouts``, all       slope, new / old
=======  ======================  ============================  ============================  ================
men      67,866 in 2,245 games   +0.00026 (-0.00015, 0.00066)  +0.00010 (-0.00001, 0.00020)  0.875 / 0.881
women    51,212 in 1,658 games   +0.00069 (-0.00069, 0.00195)  +0.00013 (-0.00045, 0.00060)  0.768 / 0.763
=======  ======================  ============================  ============================  ================

Women miss the all-plays check too. Described, not chosen: ``bonus_only`` moves the men's late close plays by
-0.00049 (-0.00076, -0.00021), half of what the rule asks for, and all plays by -0.00026 (-0.00033, -0.00020); the
women's do not move. No refit is asked for.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import polars as pl
import xgboost as xgb

REPO = Path(__file__).resolve().parents[3]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from sportsdataverse.mbb.mbb_game_predict import in_game_features  # noqa: E402
from sportsdataverse.nba.nba_game_page import game_regulation_periods, ot_adjusted_seconds  # noqa: E402
from tools.models.mbb_prediction import train_in_game_wp as fit  # noqa: E402

HERE = Path(__file__).resolve().parent
FIT_SEASONS = (2022, 2023)
TEST_SEASON = 2025
SEEDS = (42, 43, 44)
LAST_SECONDS = 240.0
ONE_POSSESSION = 3.0
MIN_GAIN = 0.001
ALL_PLAYS_LIMIT = 0.0005
SLOPE_SLACK = 0.02
#: the fouls of a half (or quarter) that open the bonus and the double bonus
BONUS = {2: (7, 10), 4: (5, None)}
DESIGNS: dict[str, tuple[str, ...]] = {
    "today": (),
    "bonus_timeouts": ("bonus_edge", "timeout_edge"),
    "bonus_only": ("bonus_edge",),
    "timeouts_only": ("timeout_edge",),
}
_TIMEOUTS = ("ShortTimeOut", "RegularTimeOut")
_ENDS = ("End Period", "End Game")


def foul_timeout_state(pbp: pl.DataFrame, regulation_periods: int) -> pl.DataFrame:
    """``bonus_edge`` and ``timeout_edge`` after each play, with the two foul counts they come from.

    Args:
        pbp: Plays in play order with ``game_id``, ``period_number``, ``type_text``, ``team_id`` and ``home_team_id``.
        regulation_periods: 2 for halves, 4 for quarters.

    Returns:
        One row per input row: ``home_fouls`` and ``away_fouls`` (counted in the half or quarter so far),
        ``bonus_edge`` and ``timeout_edge``.
    """
    team, home = pl.col("team_id").cast(pl.Int64), pl.col("home_team_id").cast(pl.Int64)
    is_home = (team == home).fill_null(False)
    is_away = ((team != home) & (team != 0)).fill_null(False)
    foul = (pl.col("type_text") == "PersonalFoul").fill_null(False)
    timeout = pl.col("type_text").is_in(_TIMEOUTS).fill_null(False)
    period = pl.min_horizontal(pl.col("period_number").cast(pl.Int64), pl.lit(regulation_periods)).alias("_fper")
    first, double = BONUS[regulation_periods]

    def state(fouls: str) -> pl.Expr:
        s = (pl.col(fouls) >= first).cast(pl.Int32)
        return s if double is None else s + (pl.col(fouls) >= double).cast(pl.Int32)

    return (
        pbp.with_columns(period)
        .with_columns(
            (foul & is_home).cast(pl.Int32).cum_sum().over("game_id", "_fper").alias("home_fouls"),
            (foul & is_away).cast(pl.Int32).cum_sum().over("game_id", "_fper").alias("away_fouls"),
            ((timeout & is_away).cast(pl.Int32) - (timeout & is_home).cast(pl.Int32))
            .cum_sum()
            .over("game_id")
            .alias("timeout_edge"),
        )
        .select(
            "home_fouls",
            "away_fouls",
            (state("away_fouls") - state("home_fouls")).alias("bonus_edge"),
            "timeout_edge",
        )
    )


def count_check(lg: str) -> dict[str, float]:
    """How often the counts equal the release's ``team_fouls_period`` on the test season's counted fouls."""
    if lg == "wbb":
        from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp as load
    else:
        from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp as load
    cols = ["game_id", "period_number", "type_text", "team_id", "home_team_id", "order_index", "team_fouls_period"]
    raw = load([TEST_SEASON]).select(cols).sort("game_id", "order_index")
    n = pl.concat([raw, foul_timeout_state(raw, game_regulation_periods(lg, season=TEST_SEASON))], how="horizontal")
    own = pl.when(pl.col("team_id").cast(pl.Int64) == pl.col("home_team_id").cast(pl.Int64)).then("home_fouls")
    rows = n.filter((pl.col("type_text") == "PersonalFoul") & pl.col("team_fouls_period").is_not_null())
    same = rows.select((own.otherwise("away_fouls") == pl.col("team_fouls_period")).mean()).item()
    return {"counted_fouls": rows.height, "share_equal": round(float(same), 5)}


def season_frame(lg: str, season: int) -> pl.DataFrame:
    """``train_in_game_wp.season_raw`` with the two new inputs and the play's type beside its features."""
    reg = game_regulation_periods(lg, season=season)
    pbp = fit._load_pbp(lg, season)
    tagged = ot_adjusted_seconds(pbp, regulation_periods=reg)
    tagged = pl.concat([tagged, foul_timeout_state(tagged, reg)], how="horizontal")
    priors = fit._priors(lg, season)
    out = []
    for (gid,), g in tagged.join(fit._finished(tagged), on="game_id").group_by("game_id", maintain_order=True):
        hfa = fit._hfa_prior(lg, bool(g["neutral_site"][0]))
        f = in_game_features(g, priors.get(gid, hfa)).select(*fit._IN_GAME_FEATURES, "sec_left")
        out.append(
            f.with_columns(
                g["home_win"],
                g["type_text"],
                g["bonus_edge"].cast(pl.Float64),
                g["timeout_edge"].cast(pl.Float64),
                pl.lit(gid).alias("game_id"),
                pl.lit(gid in priors).alias("rated"),
                pl.lit(fit._logit(hfa)).alias("hfa_logit"),
            )
        )
    return pl.concat(out)


def _train(lg: str, frames: dict[int, pl.DataFrame], extra: tuple[str, ...]) -> tuple[list[xgb.Booster], int]:
    feats = [*fit._IN_GAME_FEATURES, *extra]
    mono = "(" + ",".join([*(str(fit._MONOTONE[f]) for f in fit._IN_GAME_FEATURES), *("1" for _ in extra)]) + ")"
    params = {**fit._XGB_PARAMS, "monotone_constraints": mono}

    def dm(df: pl.DataFrame) -> xgb.DMatrix:
        return xgb.DMatrix(df.select(feats).to_numpy(), label=df["home_win"].to_numpy(), feature_names=feats)

    a, b = (frames[s] for s in FIT_SEASONS)
    probe = xgb.train(params, dm(a), 1000, evals=[(dm(b), "val")], early_stopping_rounds=30, verbose_eval=False)
    rounds = int(probe.best_iteration) + 1
    both = dm(pl.concat([a, b]))
    return [xgb.train({**params, "seed": seed}, both, num_boost_round=rounds) for seed in SEEDS], rounds


def _mean_sums(per_seed: list[pl.DataFrame]) -> pl.DataFrame:
    """Per game, the loss sums averaged over the seeds."""
    return pl.concat(per_seed).group_by("game_id").agg(pl.col("n").first(), pl.col("se", "ll").mean()).sort("game_id")


def compare(lg: str) -> dict[str, Any]:
    """Fit every design, score the test season once and apply the pass mark (module docstring)."""
    frames = {}
    for s in FIT_SEASONS:
        frames[s] = fit.training_frame(season_frame(lg, s), fit.HFA_PRIOR_SHARE[lg], fit.KEEP_UNRATED[lg], s)[0]
        print(lg, s, frames[s].height, flush=True)
    models = {}
    for name, extra in DESIGNS.items():
        models[name] = _train(lg, frames, extra)
        print(lg, name, "rounds", models[name][1], flush=True)
    del frames
    test = season_frame(lg, TEST_SEASON).filter(~pl.col("type_text").is_in(_ENDS).fill_null(False))
    close = (pl.col("sec_left") <= LAST_SECONDS) & (pl.col("score_diff").abs() <= ONE_POSSESSION)
    views = {
        "late_close": test.filter(close),
        "all_plays": test,
        "late_close_game_page_prior": test.filter(close).with_columns(pl.col("hfa_logit").alias("pregame_logit")),
    }
    out: dict[str, Any] = {
        "league": lg,
        "fit_seasons": list(FIT_SEASONS),
        "test_season": TEST_SEASON,
        "seeds": list(SEEDS),
        "last_seconds": LAST_SECONDS,
        "one_possession": ONE_POSSESSION,
        "count_check": count_check(lg),
        "views": {
            v: {
                "plays": d.height,
                "games": d["game_id"].n_unique(),
                "share_bonus_edge": round(float((d["bonus_edge"] != 0).mean()), 4),  # type: ignore[arg-type]
                "share_timeout_edge": round(float((d["timeout_edge"] != 0).mean()), 4),  # type: ignore[arg-type]
            }
            for v, d in views.items()
        },
        "designs": {},
    }
    sums: dict[str, dict[str, pl.DataFrame]] = {}
    for name, (boosters, rounds) in models.items():
        feats = boosters[0].feature_names
        gain = boosters[0].get_score(importance_type="total_gain")
        cell: dict[str, Any] = {"rounds": rounds, "total_gain": {f: round(gain.get(f, 0.0), 3) for f in feats}}
        sums[name] = {}
        for view, d in views.items():
            x, y, per_seed, scores = d.select(feats).to_numpy(), d["home_win"].to_numpy(), [], []
            for b in boosters:
                p = b.inplace_predict(x).astype(np.float64)
                scores.append(fit.probability_metrics(y, p))
                rows = d.select("game_id", pl.col("home_win").alias("y")).with_columns(pl.Series("home_win_prob", p))
                per_seed.append(fit._game_sums(rows))
            cell[view] = {k: float(np.mean([s[k] for s in scores])) for k in scores[0]}
            cell[view]["log_loss_by_seed"] = [s["log_loss"] for s in scores]
            sums[name][view] = _mean_sums(per_seed)
        out["designs"][name] = cell
    for name in DESIGNS:
        if name != "today":
            out["designs"][name]["minus_today"] = {v: fit.paired_deltas(sums[name][v], sums["today"][v]) for v in views}
    new, old = out["designs"]["bonus_timeouts"], out["designs"]["today"]
    late, everything = (new["minus_today"][v]["log_loss"] for v in ("late_close", "all_plays"))
    off = {n: abs(d["late_close"]["calibration_slope"] - 1) for n, d in (("new", new), ("old", old))}
    out["rule"] = verdict(late, everything, off["new"], off["old"])
    return out


def verdict(late: dict[str, Any], everything: dict[str, Any], off_new: float, off_old: float) -> dict[str, Any]:
    """The pass mark: ``delta`` and ``ci95`` on both sets of plays, and how far each slope is from 1."""
    checks = {
        "late_close_gain": late["delta"] <= -MIN_GAIN and late["ci95"][1] < 0,
        "all_plays_no_worse": everything["ci95"][1] <= ALL_PLAYS_LIMIT,
        "calibration_slope": off_new <= off_old + SLOPE_SLACK,
    }
    return {"checks": checks, "passed": all(checks.values())}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--league", default="mbb", choices=sorted(fit.LEAGUES))
    lg = ap.parse_args().league
    report = compare(lg)
    (HERE / f"in_game_wp_{lg}_foul_timeout_design.json").write_text(
        json.dumps(report, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print(json.dumps({"rule": report["rule"], "count_check": report["count_check"]}, indent=2))
