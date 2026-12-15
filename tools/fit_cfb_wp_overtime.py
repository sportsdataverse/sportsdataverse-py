# tools/fit_cfb_wp_overtime.py
"""Fit the overtime correction to the CFB win-probability boosters.

The regulation boosters (``wp_spread`` / ``wp_naive``) were trained on a frame that
drops every game that reached overtime (cfbfastR-cfb-data
``model_training/ingest.py::clean_plays``, ``max_per > 4``). They therefore estimate
P(win | state, game settled in regulation): a tied game with 20 seconds left is
learned only from games somebody won in regulation, and an overtime state is pure
extrapolation. This script fits what turns that into P(win | state):

* ``wp_ot_reach.ubj`` -- P(game reaches overtime | regulation state), an XGBoost
  binary model on the regulation rows of EVERY game (label: the game went to OT).
  Scorers combine ``(1 - q) * wp_regulation + q * tie_value``.
* ``overtime.spread_slope`` -- P(win | overtime reached) = sigmoid(slope * spread).
* ``overtime.drive_model`` -- P(touchdown / field goal / no score) for the current
  overtime possession, a multinomial logistic on (yards to goal, down, distance, the
  offense's pregame spread), which :mod:`sportsdataverse.cfb.cfb_wp_overtime` rolls
  through the overtime rules.
* ``overtime.live_bound`` -- the floor/ceiling on a live overtime snap's value, fitted
  with a bounded 1-D minimizer and required to be interior.

``--overtime-only`` (sdv-py #633 / ACC-0203, ACC-0304) refits only the overtime roll on
top of the shipped card: the drive model's ``spread/10`` coefficients with every other
coefficient held at its shipped value, then the bound. ``wp_ot_reach.ubj``, the spread
slope and the base drive coefficients stay byte-for-byte, so regulation WP and the
overtime drive EP (``ot_drive_ep``, which reads the drive at spread 0) don't move.

Seasons: fit on 2004-2021 (early stopping on 2019-2021 held out of a 2004-2018 fit),
report on 2022-2025. Everything is written to the model card, which the runtime
reads, and the holdout is scored through the runtime itself, so the metrics are the
shipped code's. The card also pins the sha256 of the boosters it corrects.

The "before" values are the bundled boosters' own output on the published states
(:func:`base_wp`), not the published ``wp_before``: that column is the processor's
output, so it already carries this correction and comes from whichever boosters
processed that release.

**Refit whenever ``wp_spread.ubj`` or ``wp_naive.ubj`` changes** (the pin test in
``tests/cfb/test_cfb_wp_endgame.py`` fails until you do). If a retrain keeps the
overtime games, this correction double-counts overtime and should be retired.

Usage::

    uv run python -m tools.fit_cfb_wp_overtime --pbp-root /mnt/sdv_repos/cfbfastR-cfb-data/cfb \
        --report /tmp/wp_overtime_report.md --fixture-dir tests/cfb/fixtures/wp_overtime
    uv run python -m tools.fit_cfb_wp_overtime --overtime-only --pbp-root ... --fixture-dir ...
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path

import numpy as np
import polars as pl
import xgboost as xgb
from scipy.optimize import minimize, minimize_scalar
from sklearn.linear_model import LogisticRegression

from sportsdataverse.cfb import cfb_wp_overtime as rt
from sportsdataverse.cfb.model_cards import _MODEL_DIR, load_model_card
from sportsdataverse.cfb.model_vars import wp_final_names, wp_naive_final_names, wp_start_columns

MODEL_DIR = Path("sportsdataverse/cfb/models")
TRAIN = (2004, 2021)
EARLY_STOP_FIT, EARLY_STOP_VALID = (2004, 2018), (2019, 2021)
HOLDOUT = (2022, 2025)
#: The boosters this correction is fitted against (their sha256 goes in the card).
CORRECTS = ("wp_spread.ubj", "wp_naive.ubj")

#: WP-booster feature name -> published pbp column. The q model reads a subset of the
#: WP feature frame so the scorers can evaluate it on the frame they already built.
Q_SOURCES = {
    "adj_TimeSecsRem": "start.adj_TimeSecsRem",
    "pos_score_diff_start": "pos_score_diff_start",
    "down": "start.down",
    "distance": "start.distance",
    "yards_to_goal": "start.yardsToEndzone",
    "pos_team_timeouts_rem_before": "start.posTeamTimeouts",
    "def_pos_team_timeouts_rem_before": "start.defPosTeamTimeouts",
    "period": "period",
}
Q_PARAMS = {
    "objective": "binary:logistic",
    "eval_metric": "logloss",
    "eta": 0.05,
    "max_depth": 5,
    "min_child_weight": 50,
    "subsample": 0.8,
    "colsample_bytree": 0.9,
    "tree_method": "hist",
    "seed": 0,
}
#: Drive-outcome classes, in the order the card stores the coefficient rows.
DRIVE_CLASSES = ["touchdown", "field_goal", "no_score"]
#: Try conversion rates: the rates the try board in cfb_pbp.__process_wpa pins.
P_XP, P_2PT = 0.92, 0.46
#: The bound is fitted on (0, BOUND_MAX) by a bounded 1-D minimizer on 2004-21 log loss; a fit within
#: BOUND_EDGE of either end fails (the 2026-12-01 grid stopped at 0.10 with the loss still falling).
BOUND_MAX, BOUND_EDGE = 0.49, 0.005
#: The 2026-10-30 spec's grid, whose 2004-21 log loss the card records beside the fitted bound.
BOUNDS = (0.0, 0.02, 0.05, 0.08, 0.10, 0.12, 0.15, 0.20, 0.25)
#: What was compared on 2022-25 while the method was designed (recorded, not hidden).
CAVEATS = [
    "The regulation boosters being corrected were trained on 2004-2026, so the 2022-25 holdout is "
    "out of sample only for the correction (q, the spread slope, the drive model, the bound).",
    "During development the drive model's C (0.01-10), known vs inferred possession order and the "
    "try rates were compared on 2022-25 before the design was fixed; C = 1.0 is sklearn's default "
    "and the try rates are the ones cfb_pbp already pins.",
    "Overtime labels are noisy: ESPN's overtime feed has possession and score errors, so about 18% "
    "of 2004-25 live overtime snaps (15% in 2022-25) carry a margin their possession order cannot have; "
    "since 2026-12-15 those are valued at the tie value (ot_state_impossible).",
    "2026-12-15 refit, 2014-21 window: the second overtime got worse (Brier 0.205 -> 0.213, ECE 0.055 -> "
    "0.066, 346 snaps) while every other period and 2022-25's second overtime (0.212 -> 0.179) improved.",
    "A trial q with the shipped features and hyperparameters was early-stopped on 2022-25 and its "
    "2022-25 regulation calibration inspected before the design was fixed; the shipped q early-stops "
    "on 2019-21 only.",
    "live_bound shrinks live overtime snaps for noisy labels, and fourth-down overtime branches mix "
    "those bounded values with unbounded terminal ones. It never touches regulation. Since the "
    "2026-12-15 refit it is fitted after the impossible-state rule (ot_state_impossible), which took "
    "the 2004-21 optimum from past 0.25 to the interior.",
    "The impossible-state rule and the spread/10 drive term were chosen on 2004-21 and 2022-25 snaps "
    "while the method was designed (2026-12-15), against the alternatives of a second_level drive "
    "column (fit on drive outcomes, worse on both windows) and a shrink of level states toward the "
    "tie value (fit on 2004-21, it overshoots 2022-25).",
    "q has no spread feature: favoured leaders' overtime rate is over-predicted and underdog leaders' "
    "under-predicted by about 0.01-0.02 at 5-10 minutes (a WP effect under 0.01).",
]


def load_states(root: Path, seasons: range) -> pl.DataFrame:
    cols = [
        *Q_SOURCES.values(),
        *wp_start_columns,
        "season",
        "game_id",
        "game_play_number",
        "type.text",
        "start.pos_team.id",
        "homeTeamId",
        "start.pos_team_spread",
        "scrimmage_play",
        "wp_before",
    ]
    out = []
    for s in seasons:
        f = pl.read_parquet(root / f"pbp/parquet/play_by_play_{s}.parquet", columns=list(dict.fromkeys(cols)))
        periods = f.group_by("game_id").agg(maxp=pl.col("period").max(), minp=pl.col("period").min())
        sched = (
            pl.read_parquet(
                root / f"schedules/parquet/cfb_schedule_{s}.parquet", columns=["game_id", "home_winner", "status"]
            )
            .filter(pl.col("status") == "STATUS_FINAL")
            .select(pl.col("game_id").cast(pl.Int64), pl.col("home_winner").cast(pl.Boolean))
            .unique("game_id")
        )
        f = (
            f.join(periods, on="game_id")
            .filter(pl.col("minp") >= 1)
            .join(sched, on="game_id")
            .sort("game_id", "game_play_number")
            .with_columns(
                reached_ot=pl.col("maxp") > 4,
                won=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
                .then(pl.col("home_winner"))
                .otherwise(~pl.col("home_winner")),
                # the same first-team rule the pbp uses (stoppages and flags don't count)
                first_team=rt.ot_first_team(f.columns, ["game_id", "period"]),
                drive_td=pl.col("type.text")
                .str.contains("(?i)touchdown")
                .any()
                .over("game_id", "period", "start.pos_team.id"),
                drive_fg=(pl.col("type.text") == "Field Goal Good")
                .any()
                .over("game_id", "period", "start.pos_team.id"),
                # the same rule the pbp uses: has the period's first team scored on an earlier row
                first_scored=rt.ot_first_scored(f.columns, ["game_id", "period"]),
            )
            .with_columns(
                ot_second=(pl.col("period") >= 5) & (pl.col("start.pos_team.id") != pl.col("first_team")),
                # the rows the processor scored; the value itself is recomputed by base_wp
                published_wp=pl.col("wp_before").is_not_null(),
            )
            .drop("wp_before")
            .filter(pl.col("start.down").is_between(1, 4) & pl.col("won").is_not_null())
        )
        out.append(f)
    return pl.concat(out, how="diagonal_relaxed").with_columns(
        pl.col(c).cast(pl.Float64)
        for c in dict.fromkeys([*Q_SOURCES.values(), *wp_start_columns, "start.pos_team_spread"])
    )


def base_wp(states: pl.DataFrame, model_dir: Path) -> pl.DataFrame:
    """``states`` plus ``wp_before`` / ``wp_before_naive``: the bundled boosters' own output.

    The value the correction is applied to, fed the published state columns exactly as
    ``cfb_pbp`` feeds the boosters (``model_vars.wp_start_columns``, renamed to the booster's
    feature names; the 2H-kickoff flag as published).
    """
    X = states.select([pl.col(src).alias(name) for src, name in zip(wp_start_columns, wp_final_names)]).to_pandas()
    out = {}
    for col, name, feats in (
        ("wp_before", "wp_spread.ubj", wp_final_names),
        ("wp_before_naive", "wp_naive.ubj", wp_naive_final_names),
    ):
        booster = xgb.Booster()
        booster.load_model(str(model_dir / name))
        out[col] = pl.Series(col, booster.predict(xgb.DMatrix(X[list(feats)])).astype(np.float64))
    return states.with_columns(**out)


def between(f: pl.DataFrame, span) -> pl.DataFrame:
    return f.filter(pl.col("season").is_between(*span))


def q_matrix(f: pl.DataFrame, label: bool = True) -> xgb.DMatrix:
    x = f.select([pl.col(src).alias(name) for name, src in Q_SOURCES.items()]).to_pandas()
    return xgb.DMatrix(x, label=f["reached_ot"].cast(pl.Float64).to_numpy() if label else None)


def scores(p: np.ndarray, y: np.ndarray) -> dict:
    p = np.clip(p, 1e-6, 1 - 1e-6)
    return {
        "n": int(len(y)),
        "brier": round(float(np.mean((p - y) ** 2)), 5),
        "logloss": round(float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))), 5),
    }


def brier_delta_ci(game: np.ndarray, before: np.ndarray, after: np.ndarray, y: np.ndarray, n_boot: int = 400) -> dict:
    """Game-clustered bootstrap 95% interval for Brier(after) - Brier(before)."""
    _, idx = np.unique(game, return_inverse=True)
    d = np.bincount(idx, weights=(after - y) ** 2 - (before - y) ** 2)
    n = np.bincount(idx)
    rng = np.random.default_rng(0)
    draws = rng.integers(0, len(n), size=(n_boot, len(n)))
    boot = d[draws].sum(1) / n[draws].sum(1)
    return {
        "delta": round(float(d.sum() / n.sum()), 6),
        "ci95": [round(float(np.quantile(boot, 0.025)), 6), round(float(np.quantile(boot, 0.975)), 6)],
    }


def ot_inputs(f: pl.DataFrame) -> tuple:
    """:func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_live_wp`'s arguments, as ``cfb_pbp`` passes them."""
    return (
        f["pos_score_diff_start"].to_numpy(),
        f["start.down"].to_numpy(),
        f["start.distance"].to_numpy(),
        f["start.yardsToEndzone"].to_numpy(),
        rt.tie_value(f["start.pos_team_spread"].to_numpy()),
        f["ot_second"].to_numpy(),
        rt.ot_forced_two_point(f["season"].to_numpy(), f["period"].to_numpy()),
        f["first_scored"].to_numpy(),
    )


def drive_labels(f: pl.DataFrame) -> np.ndarray:
    return np.where(f["drive_td"].to_numpy(), 0, np.where(f["drive_fg"].to_numpy(), 1, 2))


def fit_spread_column(ot_train: pl.DataFrame, coef: np.ndarray, intercept: np.ndarray) -> np.ndarray:
    """The ``spread/10`` coefficients by maximum likelihood, every other coefficient held fixed.

    The no-score class is the reference (0), so a pick'em (spread 0) is exactly the shipped model.
    """
    label = drive_labels(ot_train)
    X = rt.drive_design(
        ot_train["start.yardsToEndzone"],
        ot_train["start.down"],
        ot_train["start.distance"],
        ot_train["start.pos_team_spread"].to_numpy(),
    )
    fixed = X[:, :-1] @ coef[:, :-1].T + intercept
    sp = X[:, -1]

    def nll(k: np.ndarray) -> float:
        z = fixed + sp[:, None] * np.array([k[0], k[1], 0.0])[None, :]
        z = z - z.max(axis=1, keepdims=True)
        return float(-np.mean(z[np.arange(len(label)), label] - np.log(np.exp(z).sum(axis=1))))

    res = minimize(nll, np.zeros(2), method="BFGS", options={"gtol": 1e-8})
    assert res.success, res.message
    return np.array([res.x[0], res.x[1], 0.0])


def choose_bound(ot_train: pl.DataFrame) -> tuple[float, dict]:
    """``live_bound`` by a bounded 1-D minimizer on 2004-21 log loss, through the runtime at bound 0.

    Fails when the fit lands within :data:`BOUND_EDGE` of either end of ``(0, BOUND_MAX)``.
    """
    raw = rt.ot_live_wp(*ot_inputs(ot_train))  # bound 0.0 while choosing
    y = ot_train["won"].cast(pl.Float64).to_numpy()
    res = minimize_scalar(
        lambda b: scores(np.clip(raw, b, 1 - b), y)["logloss"],
        bounds=(0.0, BOUND_MAX),
        method="bounded",
        options={"xatol": 1e-5},
    )
    bound = round(float(res.x), 4)
    assert BOUND_EDGE < bound < BOUND_MAX - BOUND_EDGE, f"live_bound {bound} is at an end of (0, {BOUND_MAX})"
    grid = {str(b): scores(np.clip(raw, b, 1 - b), y)["logloss"] for b in BOUNDS}
    return bound, {"fitted": scores(np.clip(raw, bound, 1 - bound), y)["logloss"], "grid": grid}


def calibration_table(f: pl.DataFrame, before: str, after: str) -> pl.DataFrame:
    return (
        f.with_columns(
            t=pl.when(pl.col("period") >= 5)
            .then(pl.lit("OT"))
            .when(pl.col("period") < 4)
            .then(pl.lit("Q1-3"))
            .otherwise(
                pl.col("start.adj_TimeSecsRem")
                .cut(
                    [30, 60, 120, 300, 600],
                    labels=["Q4 0-30s", "Q4 30-60s", "Q4 1-2m", "Q4 2-5m", "Q4 5-10m", "Q4 10-15m"],
                )
                .cast(pl.Utf8)
            ),
            d=pl.col("pos_score_diff_start")
            .clip(-9, 9)
            .cut([-9, -4, -1, 0, 3, 8], labels=["<=-9", "-8..-4", "-3..-1", "0", "1..3", "4..8", ">=9"])
            .cast(pl.Utf8),
            y=pl.col("won").cast(pl.Float64),
        )
        .group_by("t", "d")
        .agg(n=pl.len(), won=pl.col("y").mean(), before=pl.col(before).mean(), after=pl.col(after).mean())
        .with_columns(gap_before=pl.col("before") - pl.col("won"), gap_after=pl.col("after") - pl.col("won"))
        .sort("t", "d")
    )


def _reload(card_path: Path, card: dict) -> None:
    """Write the card and make the runtime re-read it."""
    card_path.write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")
    load_model_card.cache_clear()
    rt._params.cache_clear()
    rt._q_model.cache_clear()


def fit(args: argparse.Namespace, regulation: pl.DataFrame, overtime: pl.DataFrame) -> None:
    """Fit on 2004-2021 and write the booster + card (holdout metrics come after)."""
    # --- tie value: P(win | OT reached) = sigmoid(slope * pos_team_spread), one row per OT game -----
    games = (
        regulation.filter(pl.col("reached_ot") & pl.col("start.pos_team_spread").is_not_null())
        .group_by("game_id")
        .agg(pl.col("season").first(), pl.col("start.pos_team_spread").first().alias("sp"), pl.col("won").first())
    )

    def nll(b: float, f: pl.DataFrame) -> float:
        p = np.clip(1 / (1 + np.exp(-b * f["sp"].to_numpy())), 1e-6, 1 - 1e-6)
        y = f["won"].cast(pl.Float64).to_numpy()
        return float(-np.mean(y * np.log(p) + (1 - y) * np.log(1 - p)))

    slope = float(minimize_scalar(lambda b: nll(b, between(games, TRAIN)), bounds=(0, 0.5), method="bounded").x)

    # --- q: P(reach OT | regulation state) ------------------------------------------------------
    params = {**Q_PARAMS, "nthread": args.nthread}
    probe = xgb.train(
        params,
        q_matrix(between(regulation, EARLY_STOP_FIT)),
        num_boost_round=3000,
        evals=[(q_matrix(between(regulation, EARLY_STOP_VALID)), "valid")],
        early_stopping_rounds=50,
        verbose_eval=False,
    )
    rounds = probe.best_iteration + 1
    q_model = xgb.train(params, q_matrix(between(regulation, TRAIN)), num_boost_round=rounds)

    # --- OT drive outcome: multinomial logistic, C = sklearn's default -----------------------------
    ot_train = between(overtime, TRAIN)
    label = drive_labels(ot_train)
    design = rt.drive_design(
        ot_train["start.yardsToEndzone"],
        ot_train["start.down"],
        ot_train["start.distance"],
        ot_train["start.pos_team_spread"].to_numpy(),
    )
    drive = LogisticRegression(C=1.0, max_iter=5000).fit(design, label)

    args.out.mkdir(parents=True, exist_ok=True)
    q_model.save_model(str(args.out / "wp_ot_reach.ubj"))
    card = {
        "model_type": "wp_ot_reach",
        "xgboost_version": xgb.__version__,
        "objective": "binary:logistic",
        "features": list(Q_SOURCES),
        "n_features": len(Q_SOURCES),
        "label": "game reached overtime",
        "training_seasons": list(TRAIN),
        "early_stopping": {"fit_seasons": list(EARLY_STOP_FIT), "valid_seasons": list(EARLY_STOP_VALID)},
        "holdout_seasons": list(HOLDOUT),
        "n_training_rows": between(regulation, TRAIN).height,
        "hyperparameters": Q_PARAMS,
        "num_boost_round": rounds,
        "source": "cfbfastR-cfb-data cfb/pbp/parquet/play_by_play_{season}.parquet (published)",
        "trained_date": dt.date.today().isoformat(),
        "fitting_script": "tools/fit_cfb_wp_overtime.py",
        "corrects": {name: hashlib.sha256((args.out / name).read_bytes()).hexdigest() for name in CORRECTS},
        "overtime": {
            "spread_slope": round(slope, 6),
            "spread_slope_training_games": between(games, TRAIN).height,
            "p_extra_point": P_XP,
            "p_two_point": P_2PT,
            "possession_order": f"first snap of the period that is not one of {list(rt.NOT_A_SNAP)}",
            "drive_model": {
                "classes": DRIVE_CLASSES,
                "features": rt.DRIVE_DESIGN_COLUMNS,
                "coef": np.round(drive.coef_, 6).tolist(),
                "intercept": np.round(drive.intercept_, 6).tolist(),
                "training_rows": ot_train.height,
            },
            "live_bound": 0.0,
        },
        "caveats": CAVEATS,
    }
    card_path = args.out / "wp_ot_reach.card.json"
    _reload(card_path, card)
    # the runtime reproduces the fitted drive model (the design is shared, not copied)
    check = rt._drive_probs(
        ot_train["start.yardsToEndzone"],
        ot_train["start.down"],
        ot_train["start.distance"],
        ot_train["start.pos_team_spread"].to_numpy(),
    )
    assert np.allclose(check, drive.predict_proba(design), atol=1e-4), "runtime drive model != fitted"

    # --- live bound: fitted on 2004-21 overtime snaps, through the runtime ----------------------
    card["overtime"]["live_bound"], card["overtime"]["live_bound_train_logloss"] = choose_bound(ot_train)
    _reload(card_path, card)


def refit_overtime(args: argparse.Namespace, overtime: pl.DataFrame) -> None:
    """``--overtime-only``: the ``spread/10`` drive coefficients and the bound on the shipped card.

    Everything else in the card -- ``wp_ot_reach.ubj``, its sha256, the spread slope, the base drive
    coefficients, the try rates -- is kept as shipped.
    """
    card_path = args.out / "wp_ot_reach.card.json"
    card = json.loads(card_path.read_text(encoding="utf-8"))
    dm = card["overtime"]["drive_model"]
    n_base = len(rt.DRIVE_DESIGN_COLUMNS) - 1
    base = np.asarray(dm["coef"], dtype=float)[:, :n_base]
    intercept = np.asarray(dm["intercept"], dtype=float)
    ot_train = between(overtime, TRAIN)
    spread = fit_spread_column(ot_train, np.column_stack([base, np.zeros(3)]), intercept)
    dm["features"] = rt.DRIVE_DESIGN_COLUMNS
    dm["coef"] = np.round(np.column_stack([base, spread]), 6).tolist()
    dm["spread_column"] = {
        "fit": "maximum likelihood with every other coefficient at its 2026-12-01 value (no-score class = 0)",
        "fit_date": dt.date.today().isoformat(),
        "training_rows": ot_train.height,
    }
    card["overtime"]["live_bound"] = 0.0
    _reload(card_path, card)
    card["overtime"]["live_bound"], card["overtime"]["live_bound_train_logloss"] = choose_bound(ot_train)
    card["overtime"]["impossible_states"] = (
        "valued at tie_value: anyone ahead at a live snap, the first team not level, the second team "
        "level after the first team scored in the period (cfb_wp_overtime.ot_state_impossible)"
    )
    card["caveats"] = CAVEATS
    _reload(card_path, card)


def evaluate(args: argparse.Namespace, regulation: pl.DataFrame, overtime: pl.DataFrame) -> None:
    """Score the 2022-25 holdout with the SHIPPED runtime, and write the metrics into the card."""
    hold = between(regulation, HOLDOUT).filter((pl.col("scrimmage_play") == True) & pl.col("published_wp"))  # noqa: E712
    X = hold.select([pl.col(src).alias(name) for src, name in zip(wp_start_columns, wp_final_names)])
    X_naive = X.select(wp_naive_final_names)
    hold = hold.with_columns(
        wp_after_fix=pl.Series(rt.adjust_wp(hold["wp_before"].to_numpy(), X)),
        wp_naive_after_fix=pl.Series(rt.adjust_wp(hold["wp_before_naive"].to_numpy(), X_naive)),
        q=pl.Series(rt.reach_overtime_prob(X.to_pandas())),
    )
    oth = between(overtime, HOLDOUT)
    oth = oth.with_columns(wp_after_fix=pl.Series(rt.ot_live_wp(*ot_inputs(oth))))
    tied_ot = (oth["pos_score_diff_start"] == 0).to_numpy()
    level_ot = tied_ot & oth["ot_second"].to_numpy()

    y_reg = hold["won"].cast(pl.Float64).to_numpy()
    game = hold["game_id"].to_numpy()
    q4 = (hold["period"] == 4).to_numpy()
    tied_late = q4 & (hold["pos_score_diff_start"] == 0).to_numpy() & (hold["start.adj_TimeSecsRem"] <= 120).to_numpy()
    y_ot = oth["won"].cast(pl.Float64).to_numpy()
    before, after = hold["wp_before"].to_numpy(), hold["wp_after_fix"].to_numpy()
    metrics = {
        "regulation": {
            "before": scores(before, y_reg),
            "after": scores(after, y_reg),
            "brier_delta": brier_delta_ci(game, before, after, y_reg),
            "naive_before": scores(hold["wp_before_naive"].to_numpy(), y_reg),
            "naive_after": scores(hold["wp_naive_after_fix"].to_numpy(), y_reg),
        },
        "q4": {
            "before": scores(before[q4], y_reg[q4]),
            "after": scores(after[q4], y_reg[q4]),
            "brier_delta": brier_delta_ci(game[q4], before[q4], after[q4], y_reg[q4]),
        },
        "tied_last_2m": {
            "before": scores(before[tied_late], y_reg[tied_late]),
            "after": scores(after[tied_late], y_reg[tied_late]),
            "won": round(float(y_reg[tied_late].mean()), 4),
            "mean_before": round(float(before[tied_late].mean()), 4),
            "mean_after": round(float(after[tied_late].mean()), 4),
        },
        "overtime": {
            "before": scores(oth["wp_before"].to_numpy(), y_ot),
            "after": scores(oth["wp_after_fix"].to_numpy(), y_ot),
            "flat_half": scores(np.full(len(y_ot), 0.5), y_ot),
            # mean predicted - won on tied snaps and on the second team's level snaps (sdv-py #633 gates)
            "tied_gap": round(float(oth["wp_after_fix"].to_numpy()[tied_ot].mean() - y_ot[tied_ot].mean()), 4),
            "second_level_gap": round(
                float(oth["wp_after_fix"].to_numpy()[level_ot].mean() - y_ot[level_ot].mean()), 4
            ),
        },
        "q_logloss_holdout": scores(hold["q"].to_numpy(), hold["reached_ot"].cast(pl.Float64).to_numpy())["logloss"],
    }
    card_path = args.out / "wp_ot_reach.card.json"
    card = json.loads(card_path.read_text(encoding="utf-8"))
    if args.overtime_only:
        # the regulation blocks belong to q and the boosters, which this refit does not touch: they keep
        # the values (and fixtures) of the fit that made them, and only the overtime block is re-scored
        card["holdout_metrics"]["overtime"] = metrics["overtime"]
    else:
        card["holdout_metrics"] = metrics
    # the booster these metrics were computed with (a test pins it), and the caveats as they stand
    card["sha256"] = hashlib.sha256((args.out / "wp_ot_reach.ubj").read_bytes()).hexdigest()
    card["caveats"] = CAVEATS
    card_path.write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(metrics, indent=2))

    if args.fixture_dir:
        # the holdout rows the endgame test re-scores through the runtime (tied late + overtime)
        args.fixture_dir.mkdir(parents=True, exist_ok=True)
        if not args.overtime_only:
            hold.filter(pl.Series(tied_late)).select(
                "season", "game_id", "game_play_number", *wp_start_columns, "wp_before", "wp_before_naive", "won"
            ).write_parquet(args.fixture_dir / "tied_last_2m_2022_2025.parquet")
            # every Q4 one-score snap: the correction must hold or improve calibration there, not only tied
            hold.filter((pl.col("period") == 4) & (pl.col("pos_score_diff_start").abs() <= 8)).select(
                "season", "game_id", "game_play_number", *wp_start_columns, "wp_before", "won"
            ).write_parquet(args.fixture_dir / "q4_one_score_2022_2025.parquet")
        oth.select(
            "season",
            "game_id",
            "game_play_number",
            "period",
            "pos_score_diff_start",
            "start.down",
            "start.distance",
            "start.yardsToEndzone",
            "start.pos_team_spread",
            "ot_second",
            "first_scored",
            "wp_before",
            "won",
        ).write_parquet(args.fixture_dir / "overtime_2022_2025.parquet")

    if args.report:
        # Overtime labels are noisy per play (ESPN possession errors), so also score whole
        # possessions: the first snap of each, against the game's result.
        poss = (
            oth.sort("game_id", "game_play_number")
            .group_by("game_id", "period", "start.pos_team.id", maintain_order=True)
            .agg(
                pl.col("ot_second").first(),
                pl.col("pos_score_diff_start").first(),
                pl.col("won").first(),
                pl.col("wp_before").first(),
                pl.col("wp_after_fix").first(),
            )
            .group_by(pl.col("ot_second").alias("second"), pl.col("pos_score_diff_start").alias("margin"))
            .agg(
                n=pl.len(),
                won=pl.col("won").cast(pl.Float64).mean(),
                before=pl.col("wp_before").mean(),
                after=pl.col("wp_after_fix").mean(),
            )
            .filter(pl.col("n") >= 10)
            .sort("second", "margin")
        )
        reg_tab = calibration_table(hold.filter(pl.col("period") == 4), "wp_before", "wp_after_fix")
        ot_tab = calibration_table(oth, "wp_before", "wp_after_fix")
        with pl.Config(tbl_rows=200, tbl_formatting="MARKDOWN", tbl_hide_dataframe_shape=True, float_precision=3):
            args.report.write_text(
                f"# CFB WP overtime correction: holdout {HOLDOUT[0]}-{HOLDOUT[1]}\n\n"
                f"```json\n{json.dumps(metrics, indent=2)}\n```\n\n## Q4 (scrimmage plays)\n\n{reg_tab}\n\n"
                f"## Overtime (scrimmage plays, possession order known)\n\n{ot_tab}\n\n"
                f"## Overtime possessions (first snap), by possession order and margin\n\n{poss}\n",
                encoding="utf-8",
            )


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    ap.add_argument("--pbp-root", type=Path, default=Path("/mnt/sdv_repos/cfbfastR-cfb-data/cfb"))
    ap.add_argument("--out", type=Path, default=MODEL_DIR)
    ap.add_argument("--report", type=Path, default=None, help="write the calibration tables here (markdown)")
    ap.add_argument("--fixture-dir", type=Path, default=None, help="write the holdout rows the tests re-score")
    ap.add_argument("--nthread", type=int, default=8)
    ap.add_argument("--skip-fit", action="store_true", help="re-score the holdout with the committed artifacts")
    ap.add_argument(
        "--overtime-only",
        action="store_true",
        help="refit only the drive model's spread/10 column and the bound on the shipped card (q is kept)",
    )
    args = ap.parse_args()
    if args.out.resolve() != _MODEL_DIR.resolve():
        # the runtime this script fits through and scores with reads its card from the package
        ap.error(f"--out must be the package model directory ({_MODEL_DIR}); the runtime reads the card there")

    states = base_wp(load_states(args.pbp_root, range(TRAIN[0], HOLDOUT[1] + 1)), args.out)
    regulation = states.filter(pl.col("period") <= 4)
    overtime = states.filter(
        (pl.col("period") >= 5)
        & pl.col("start.yardsToEndzone").is_between(1, 99)
        & pl.col("start.distance").is_between(1, 99)
    )
    if args.overtime_only:
        refit_overtime(args, overtime)
    elif not args.skip_fit:
        fit(args, regulation, overtime)
    evaluate(args, regulation, overtime)


if __name__ == "__main__":
    main()
