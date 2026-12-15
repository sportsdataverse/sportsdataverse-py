# tools/validation/cfb_wp_overtime_gate.py
"""Gate record for the CFB overtime WP refit: the base runtime against the head runtime on the same rows.

The base is the overtime module and card at ``--base-ref`` (``git show``), executed in its own namespace
against the same bundled boosters, so "before" is the shipped code's own output rather than a copy of
it. Both are scored on the published 2014-2025 states (``tools.fit_cfb_wp_overtime.load_states``):

* overtime snaps by window (2014-21 in the fit, 2022-25 holdout) and period (OT1, OT2, OT3+): Brier,
  log loss, ECE and the reliability table (10 equal-width bins), the tied and second-team-level gaps,
  and possession first snaps by order and margin;
* the end of each half: Q2 and Q4 scrimmage snaps with two minutes or less and two to five minutes
  left, by margin (regulation must be bit-identical between base and head);
* the regulation -> overtime seam on games reprocessed with each code (``--seam-before`` /
  ``--seam-after``, from ``CFBPlayProcess`` on the captured ESPN finals);
* optionally (``--q-device-study``) the q booster refit on CUDA twice and on the CPU once with the
  card's hyperparameters, for the run-to-run and CPU-vs-GPU record (nothing is shipped from it).

The gates are those of the 2026-10-30 design for sdv-py #633 parts B and C: on the 2022-25 holdout the
second team's level gap and the tied-snap gap shrink and the log loss is no worse, the fitted bound is
interior, the card's ceilings only move down, and nothing outside overtime changes. Floors come from the
base's observed values; ``passed`` is their conjunction.

Usage::

    uv run python -m tools.validation.cfb_wp_overtime_gate --pbp-root <cfb root> \\
        --seam-before ot_main.parquet --seam-after ot_head.parquet --q-device-study \\
        --out-json tools/validation/reports/cfb_wp_overtime_gate_2026_12_15.json \\
        --out-md tools/validation/reports/cfb_wp_overtime_gate_2026_12_15.md
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import subprocess
import types
from pathlib import Path
from typing import Any, Optional

import numpy as np
import polars as pl
import xgboost as xgb

from sportsdataverse.cfb import cfb_wp_overtime as head
from sportsdataverse.cfb.model_cards import _MODEL_DIR
from sportsdataverse.cfb.model_vars import OT_SHOOTOUT_FROM_PERIOD, wp_final_names, wp_start_columns
from tools import fit_cfb_wp_overtime as fit

MODULE = "sportsdataverse/cfb/cfb_wp_overtime.py"
CARD = "sportsdataverse/cfb/models/wp_ot_reach.card.json"
SEASONS = (2014, 2025)
WINDOWS = {"fit_2014_21": (2014, 2021), "holdout_2022_25": fit.HOLDOUT}


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True, encoding="utf-8").stdout


def base_runtime(ref: str) -> types.ModuleType:
    """The overtime module and card at ``ref``, executed in a fresh namespace."""
    mod = types.ModuleType("_cfb_wp_overtime_base")
    exec(compile(_git("show", f"{ref}:{MODULE}"), f"{ref}:{MODULE}", "exec"), mod.__dict__)  # noqa: S102
    card = json.loads(_git("show", f"{ref}:{CARD}"))
    mod.load_model_card = lambda name: card  # the module reads its card through this global
    mod._params.cache_clear()
    return mod


def ece(p: np.ndarray, y: np.ndarray, bins: int = 10) -> tuple[float, list[dict]]:
    idx = np.minimum((p * bins).astype(int), bins - 1)
    total, table = 0.0, []
    for b in range(bins):
        m = idx == b
        if m.any():
            total += m.sum() * abs(p[m].mean() - y[m].mean())
            table.append(
                {
                    "bin": f"{b / bins:.1f}-{(b + 1) / bins:.1f}",
                    "n": int(m.sum()),
                    "pred": round(float(p[m].mean()), 4),
                    "won": round(float(y[m].mean()), 4),
                }
            )
    return round(total / len(p), 4), table


def summary(p: np.ndarray, y: np.ndarray) -> dict:
    out = fit.scores(p, y)
    out["ece"], out["reliability"] = ece(np.clip(p, 0, 1), y)
    out["mean_pred"], out["won"] = round(float(p.mean()), 4), round(float(y.mean()), 4)
    return out


def brier_delta(game: np.ndarray, before: np.ndarray, after: np.ndarray, y: np.ndarray) -> dict:
    """Game-clustered bootstrap (B = 2000, seed 0) for Brier(after) - Brier(before)."""
    _, idx = np.unique(game, return_inverse=True)
    d = np.bincount(idx, weights=(after - y) ** 2 - (before - y) ** 2)
    n = np.bincount(idx)
    draws = np.random.default_rng(0).integers(0, len(n), size=(2000, len(n)))
    boot = d[draws].sum(1) / n[draws].sum(1)
    return {
        "delta": round(float(d.sum() / n.sum()), 6),
        "ci95": [round(float(np.quantile(boot, 0.025)), 6), round(float(np.quantile(boot, 0.975)), 6)],
        "games": len(n),
    }


def overtime_rows(states: pl.DataFrame) -> pl.DataFrame:
    """The trainer's overtime snaps, less two-point shootout periods (one attempt each, not a drive)."""
    shootout = pl.lit(None, dtype=pl.Int64)
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        shootout = pl.when(pl.col("season") >= first_season).then(first_period).otherwise(shootout)
    return states.filter(
        (pl.col("period") >= 5)
        & pl.col("start.yardsToEndzone").is_between(1, 99)
        & pl.col("start.distance").is_between(1, 99)
        & ~(pl.col("period") >= shootout).fill_null(False)
    ).with_columns(
        pgrp=pl.when(pl.col("period") >= 7)
        .then(pl.lit("OT3+"))
        .otherwise(pl.format("OT{}", (pl.col("period") - 4).cast(pl.Int64)))
    )


def score_overtime(base: types.ModuleType, ot: pl.DataFrame) -> pl.DataFrame:
    args = fit.ot_inputs(ot)
    return ot.with_columns(
        wp_base=pl.Series(base.ot_live_wp(*args[:7])),  # the base had no first_scored argument
        wp_head=pl.Series(head.ot_live_wp(*args)),
    )


def overtime_block(ot: pl.DataFrame) -> dict:
    out: dict[str, Any] = {}
    for name, span in WINDOWS.items():
        f = fit.between(ot, span)
        y = f["won"].cast(pl.Float64).to_numpy()
        m, sec = f["pos_score_diff_start"].to_numpy(), f["ot_second"].to_numpy()
        masks = {"tied": m == 0, "second_level": (m == 0) & sec}
        block: dict[str, Any] = {"n": f.height, "games": f["game_id"].n_unique()}
        for arm in ("base", "head"):
            p = f[f"wp_{arm}"].to_numpy()
            block[arm] = {"all": summary(p, y)}
            for g in ("OT1", "OT2", "OT3+"):
                h = (f["pgrp"] == g).to_numpy()
                if h.any():
                    block[arm][g] = summary(p[h], y[h])
            for k, mk in masks.items():
                block[arm][f"{k}_gap"] = round(float(p[mk].mean() - y[mk].mean()), 4)
                block[arm][f"{k}_n"] = int(mk.sum())
        block["brier_delta_head_minus_base"] = brier_delta(
            f["game_id"].to_numpy(), f["wp_base"].to_numpy(), f["wp_head"].to_numpy(), y
        )
        block["possessions_first_snap"] = (
            f.sort("game_id", "game_play_number")
            .group_by("game_id", "period", "start.pos_team.id", maintain_order=True)
            .agg(pl.col("ot_second", "pos_score_diff_start", "won", "wp_base", "wp_head").first())
            .group_by(pl.col("ot_second").alias("second"), pl.col("pos_score_diff_start").alias("margin"))
            .agg(
                n=pl.len(),
                won=pl.col("won").cast(pl.Float64).mean().round(4),
                base=pl.col("wp_base").mean().round(4),
                head=pl.col("wp_head").mean().round(4),
            )
            .filter(pl.col("n") >= 10)
            .sort("second", "margin")
            .to_dicts()
        )
        out[name] = block
    return out


def end_of_half_block(base: types.ModuleType, states: pl.DataFrame) -> dict:
    reg = states.filter((pl.col("period") <= 4) & (pl.col("scrimmage_play") == True) & pl.col("published_wp"))  # noqa: E712
    X = reg.select([pl.col(src).alias(name) for src, name in zip(wp_start_columns, wp_final_names)])
    w = reg["wp_before"].to_numpy()
    p_head, p_base = head.adjust_wp(w, X), base.adjust_wp(w, X)
    reg = reg.with_columns(
        wp=pl.Series(p_head),
        clock=pl.when(pl.col("start.TimeSecsRem") <= 120)
        .then(pl.lit("last_2m"))
        .when(pl.col("start.TimeSecsRem") <= 300)
        .then(pl.lit("2_5m"))
        .otherwise(pl.lit("earlier")),
        margin=pl.col("pos_score_diff_start")
        .clip(-9, 9)
        .cut([-9, -4, -1, 0, 3, 8], labels=["<=-9", "-8..-4", "-3..-1", "0", "1..3", "4..8", ">=9"])
        .cast(pl.Utf8),
    )
    out: dict[str, Any] = {"regulation_max_abs_diff_head_vs_base": float(np.max(np.abs(p_head - p_base)))}
    for name, span in WINDOWS.items():
        f = fit.between(reg, span)
        block = {}
        for q in (2, 4):
            for clock in ("last_2m", "2_5m"):
                h = f.filter((pl.col("period") == q) & (pl.col("clock") == clock))
                y = h["won"].cast(pl.Float64).to_numpy()
                block[f"Q{q}_{clock}"] = summary(h["wp"].to_numpy(), y)
                block[f"Q{q}_{clock}"]["by_margin"] = (
                    h.group_by("margin")
                    .agg(
                        n=pl.len(),
                        won=pl.col("won").cast(pl.Float64).mean().round(4),
                        pred=pl.col("wp").mean().round(4),
                    )
                    .with_columns(gap=(pl.col("pred") - pl.col("won")).round(4))
                    .sort("margin")
                    .to_dicts()
                )
        out[name] = block
    return out


def seam_block(path: Optional[Path]) -> Optional[dict]:
    """Home WP across the regulation -> overtime break on games reprocessed with one code."""
    if path is None:
        return None
    f = pl.read_parquet(path).sort("game_id", "game_play_number")
    admin = pl.col("type.text").is_in([*head.NOT_A_SNAP, "End of Half", "End of Game", "End of Regulation"])
    real = f.filter(~admin.fill_null(False) & pl.col("home_wp_before").is_not_null())
    last = real.filter(pl.col("period") == 4).group_by("game_id").agg(pl.all().sort_by("game_play_number").last())
    first = (
        real.filter((pl.col("period") == 5) & pl.col("start.down").is_between(1, 4))
        .group_by("game_id")
        .agg(pl.all().sort_by("game_play_number").first())
    )
    j = last.select(
        "game_id", "homeTeamId", lteam="start.pos_team.id", lspread="start.pos_team_spread", horn="home_wp_after"
    ).join(first.select("game_id", snap="home_wp_before", snap_game_play="game_play_number"), on="game_id")
    home_spread = np.where(
        j["lteam"].to_numpy() == j["homeTeamId"].to_numpy(), j["lspread"].to_numpy(), -j["lspread"].to_numpy()
    )
    seam = np.abs(j["snap"].to_numpy() - head.tie_value(np.asarray(home_spread, dtype=float)))
    # overtime Timeout rows against the next real row's board in the same period (the chart's spikes)
    nxt = pl.when(pl.col("type.text") != "Timeout").then(pl.col("home_wp_before")).backward_fill().shift(-1)
    nxt_period = pl.when(pl.col("type.text") != "Timeout").then(pl.col("period")).backward_fill().shift(-1)
    t = (
        f.with_columns(nb=nxt.over("game_id"), npd=nxt_period.over("game_id"))
        .filter((pl.col("type.text") == "Timeout") & (pl.col("period") >= 5) & (pl.col("npd") == pl.col("period")))
        .with_columns(off=(pl.col("home_wp_before") - pl.col("nb")).abs())
    )
    return {
        "games": j.height,
        "first_snap_vs_tie_value": {
            "mean_abs": round(float(seam.mean()), 4),
            "p90_abs": round(float(np.quantile(seam, 0.9)), 4),
            "max_abs": round(float(seam.max()), 4),
            "games_over_0.10": int((seam > 0.10).sum()),
        },
        "horn_to_first_snap_max_abs": round(float((j["horn"] - j["snap"]).abs().max()), 6),
        "overtime_timeout_rows": {
            "n": t.height,
            "over_0.10_off_the_next_snap": int((t["off"] > 0.10).sum()),
            "max_abs": round(float(t["off"].max() or 0.0), 4),
        },
    }


def q_device_study(regulation: pl.DataFrame) -> dict:
    """q refit with the card's recipe on CUDA (twice) and the CPU, scored on 2022-25 (record only)."""
    card = json.loads((_MODEL_DIR / "wp_ot_reach.card.json").read_text(encoding="utf-8"))
    rounds = int(card["num_boost_round"])
    dtrain = fit.q_matrix(fit.between(regulation, fit.TRAIN))
    hold = fit.between(regulation, fit.HOLDOUT)
    dhold, y = fit.q_matrix(hold, label=False), hold["reached_ot"].cast(pl.Float64).to_numpy()
    runs, preds = {}, {}
    for name, device in (("cuda_1", "cuda"), ("cuda_2", "cuda"), ("cpu", "cpu")):
        booster = xgb.train({**fit.Q_PARAMS, "device": device, "nthread": 4}, dtrain, num_boost_round=rounds)
        raw = bytes(booster.save_raw("ubj"))
        booster.set_param({"device": "cpu"})
        preds[name] = booster.predict(dhold)
        runs[name] = {"device": device, "sha256": hashlib.sha256(raw).hexdigest(), **fit.scores(preds[name], y)}
    shipped = xgb.Booster()
    shipped.load_model(str(_MODEL_DIR / "wp_ot_reach.ubj"))
    preds["shipped"] = shipped.predict(dhold)
    runs["shipped"] = {"device": "cpu (2026-12-01 fit)", "sha256": card["sha256"], **fit.scores(preds["shipped"], y)}
    return {
        "recipe": {**fit.Q_PARAMS, "nthread": 4, "num_boost_round": rounds, "train_seasons": list(fit.TRAIN)},
        "xgboost": xgb.__version__,
        "runs": runs,
        "cuda_runs_identical": runs["cuda_1"]["sha256"] == runs["cuda_2"]["sha256"],
        "cuda_run_to_run_max_abs_dp": float(np.max(np.abs(preds["cuda_1"] - preds["cuda_2"]))),
        "cuda_vs_cpu_max_abs_dp": float(np.max(np.abs(preds["cuda_1"] - preds["cpu"]))),
        "cpu_refit_vs_shipped_max_abs_dp": float(np.max(np.abs(preds["cpu"] - preds["shipped"]))),
        "note": "Not shipped: the overtime-only refit keeps the CPU-fit shipped booster byte-for-byte. The CPU "
        "refit reads the 2026-12-14 published pbp, not the 2026-12-01 corpus the shipped booster was fit on, and "
        "CPU hist depends on the thread count (another nthread gives another sha256). The scores are over every "
        "2022-25 regulation row with a down; the card's q_logloss_holdout is over published scrimmage rows only.",
    }


def fourth_down_block(before: Optional[Path], after: Optional[Path]) -> Optional[dict]:
    """Fourth-down decisions of the same reprocessed games, base code against head code (the impact spot-check)."""
    if before is None or after is None:
        return None
    keys = ["game_id", "game_play_number"]
    cols = ["period", "go_wp", "fg_wp", "punt_wp", "go_boost", "fourth_down_recommendation"]
    j = (
        pl.read_parquet(before, columns=[*keys, *cols])
        .join(pl.read_parquet(after, columns=[*keys, *cols[1:]]), on=keys, suffix="_head")
        .filter(pl.col("go_wp").is_not_null() | pl.col("go_wp_head").is_not_null())
        .with_columns(pl.col("go_wp_head").fill_nan(None), pl.col("go_boost_head").fill_nan(None))
    )
    reg, ot = j.filter(pl.col("period") <= 4), j.filter(pl.col("period") >= 5)
    board = ot.filter(pl.col("go_wp_head").is_not_null())
    flips = board.filter(pl.col("fourth_down_recommendation") != pl.col("fourth_down_recommendation_head"))
    d_boost = (board["go_boost"] - board["go_boost_head"]).abs()
    return {
        "games": j["game_id"].n_unique(),
        "regulation": {
            "decisions": reg.height,
            "recommendation_changed": int(
                (reg["fourth_down_recommendation"] != reg["fourth_down_recommendation_head"]).sum()
            ),
            "go_wp_max_abs_diff": float((reg["go_wp"] - reg["go_wp_head"]).abs().max() or 0.0),
        },
        "overtime": {
            "decisions": ot.height,
            "no_board_in_head": int(ot["go_wp_head"].is_null().sum()),
            "recommendation_changed": flips.height,
            "go_boost_abs_change_pp": {
                "median": round(float(d_boost.median()), 3),
                "max": round(float(d_boost.max()), 3),
            },
            "flips": flips.select(
                *keys,
                pl.col("go_wp", "fg_wp", "go_wp_head", "fg_wp_head").round(4),
                "fourth_down_recommendation",
                "fourth_down_recommendation_head",
            ).to_dicts(),
        },
    }


def regulation_identity(before: Optional[Path], after: Optional[Path]) -> Optional[dict]:
    """Regulation rows of the reprocessed games, base code against head code (the processor, not only the runtime).

    Every regulation wp_before must match; so must every wp_after but the last regulation play's, which
    hands its board to the first overtime snap (the seam this refit moves).
    """
    if before is None or after is None:
        return None
    keys = ["game_id", "game_play_number"]
    cols = ["period", "type.text", "home_wp_before", "home_wp_after"]
    j = (
        pl.read_parquet(before, columns=[*keys, *cols])
        .join(pl.read_parquet(after, columns=[*keys, "home_wp_before", "home_wp_after"]), on=keys, suffix="_head")
        .filter(pl.col("period") <= 4)
    )
    real = j.filter(pl.col("type.text") != "Timeout")
    last = real.group_by("game_id").agg(pl.col("game_play_number").max().alias("last_play"))
    j = j.join(last, on="game_id").with_columns(seam_row=pl.col("game_play_number") >= pl.col("last_play"))
    dwb = (j["home_wp_before"] - j["home_wp_before_head"]).abs().fill_null(0)
    dwa = (j["home_wp_after"] - j["home_wp_after_head"]).abs().fill_null(0)
    off_seam = ~j["seam_row"]
    return {
        "rows": j.height,
        "games": j["game_id"].n_unique(),
        "wp_before_max_abs_diff": float(dwb.max()),
        "wp_after_max_abs_diff_off_the_seam_row": float(dwa.filter(off_seam).max()),
        "seam_rows_changed": int((dwa.filter(~off_seam) > 1e-9).sum()),
    }


def gates(
    ot: dict,
    eoh: dict,
    seam_b: Optional[dict],
    seam_a: Optional[dict],
    card: dict,
    base_card: dict,
    base: types.ModuleType,
    reg_seam: Optional[dict],
    fourth: Optional[dict] = None,
) -> dict:
    h = ot["holdout_2022_25"]
    assert h["n"] >= 1300 and h["games"] >= 140, (h["n"], h["games"])
    g: dict[str, dict] = {}

    def add(name: str, ok: bool, **evidence: Any) -> None:
        g[name] = {"passed": bool(ok), **evidence}

    b, a = h["base"], h["head"]
    add(
        "second_level_gap_shrinks",
        abs(a["second_level_gap"]) < abs(b["second_level_gap"]),
        base=b["second_level_gap"],
        head=a["second_level_gap"],
    )
    add("tied_gap_shrinks", abs(a["tied_gap"]) < abs(b["tied_gap"]), base=b["tied_gap"], head=a["tied_gap"])
    add(
        "holdout_logloss_not_worse",
        a["all"]["logloss"] <= b["all"]["logloss"],
        base=b["all"]["logloss"],
        head=a["all"]["logloss"],
    )
    # reported, not gated: 147 holdout games give the clustered Brier change little power (see the record)
    lvl = [r for r in h["possessions_first_snap"] if r["second"] and r["margin"] == 0]
    if lvl:
        r = lvl[0]
        assert r["n"] >= 30, r
        add(
            "second_level_possession_gap_shrinks",
            abs(r["head"] - r["won"]) < abs(r["base"] - r["won"]),
            n=r["n"],
            won=r["won"],
            base=r["base"],
            head=r["head"],
        )
    add("holdout_ece_not_worse", a["all"]["ece"] <= b["all"]["ece"], base=b["all"]["ece"], head=a["all"]["ece"])
    bound = card["overtime"]["live_bound"]
    add(
        "live_bound_interior",
        fit.BOUND_EDGE < bound < fit.BOUND_MAX - fit.BOUND_EDGE,
        value=bound,
        base=base_card["overtime"]["live_bound"],
    )
    # The ceilings tests/cfb/test_cfb_wp_endgame.py holds the card and the runtime to: the head's own
    # 2026-12-15 values rounded to the safe side, tightened from the base's 0.22276 (not base-derived).
    ot_after = card["holdout_metrics"]["overtime"]["after"]
    add(
        "card_overtime_ceilings",
        ot_after["brier"] <= 0.2108 and ot_after["logloss"] <= 0.6054,
        brier=ot_after["brier"],
        logloss=ot_after["logloss"],
        ceilings={"brier": 0.2108, "logloss": 0.6054, "previous_brier": 0.22276},
    )
    add(
        "regulation_unchanged",
        eoh["regulation_max_abs_diff_head_vs_base"] == 0.0,
        max_abs=eoh["regulation_max_abs_diff_head_vs_base"],
    )
    same_q = card["sha256"] == base_card["sha256"] and card["corrects"] == base_card["corrects"]
    add(
        "shipped_boosters_unchanged",
        same_q and card["overtime"]["spread_slope"] == base_card["overtime"]["spread_slope"],
        wp_ot_reach_sha256=card["sha256"],
    )
    ytg, down, dist = np.meshgrid([1, 3, 10, 25, 40, 75], [1, 2, 3, 4], [1, 5, 10, 20])
    grid = (ytg.ravel(), down.ravel(), dist.ravel())
    ep_diff = float(np.max(np.abs(head.ot_drive_ep(*grid) - base.ot_drive_ep(*grid))))
    add("overtime_drive_ep_unchanged", ep_diff == 0.0, max_abs_diff=ep_diff, states=int(ytg.size))
    if reg_seam:
        add(
            "regulation_unchanged_in_the_processor",
            reg_seam["wp_before_max_abs_diff"] < 1e-6 and reg_seam["wp_after_max_abs_diff_off_the_seam_row"] < 1e-6,
            **reg_seam,
        )
    if fourth:
        r4 = fourth["regulation"]
        add(
            "regulation_fourth_down_unchanged",
            r4["recommendation_changed"] == 0 and r4["go_wp_max_abs_diff"] < 1e-6,
            **r4,
        )
    if seam_b and seam_a:
        assert seam_b["games"] >= 300 and seam_a["games"] == seam_b["games"], (seam_b["games"], seam_a["games"])
        sb, sa = seam_b["first_snap_vs_tie_value"], seam_a["first_snap_vs_tie_value"]
        add(
            "seam_shrinks",
            sa["mean_abs"] < sb["mean_abs"] and sa["games_over_0.10"] < sb["games_over_0.10"],
            base=sb,
            head=sa,
        )
        tb, ta = seam_b["overtime_timeout_rows"], seam_a["overtime_timeout_rows"]
        add("overtime_timeout_spikes_gone", ta["over_0.10_off_the_next_snap"] == 0, base=tb, head=ta)
    return g


def markdown(rec: dict) -> str:
    h = rec["overtime"]["holdout_2022_25"]
    f = rec["overtime"]["fit_2014_21"]
    lines = [
        "# CFB overtime WP refit: gate record",
        "",
        f"Run {rec['run_utc']} on `{rec['code']['head']}` against base `{rec['code']['base']}`. "
        f"**Passed: {rec['passed']}.** JSON: `tools/validation/reports/cfb_wp_overtime_gate_2026_12_15.json`.",
        "",
        "**Read the holdout with this in mind.** The impossible-state rule and the spread/10 drive term were chosen "
        "while 2004-21 and 2022-25 overtime snaps were both being looked at (the alternatives, a second_level drive "
        "column and a shrink of level states, were rejected partly on 2022-25). Only the fitted numbers (the spread "
        "coefficients and the bound) are 2004-21-only. The 2014-21 rows below improve the same way and are the "
        "cleaner evidence for the design; the 2022-25 rows are the cleaner evidence for the fit.",
        "",
        "## Gates",
        "",
        "| gate | passed | evidence |",
        "|---|---|---|",
    ]
    for name, v in rec["gates"].items():
        ev = {k: x for k, x in v.items() if k != "passed"}
        lines.append(f"| {name} | {v['passed']} | `{json.dumps(ev)[:160]}` |")
    d = h["brier_delta_head_minus_base"]
    lines += [
        "",
        f"Reported, not gated: holdout Brier change (head - base) {d['delta']}, game-clustered 95% CI "
        f"{d['ci95']} over {d['games']} games. "
        + (
            "It covers 0: that many overtime games cannot resolve a change this size."
            if d["ci95"][0] <= 0 <= d["ci95"][1]
            else "It excludes 0."
        ),
    ]
    lines += [
        "",
        "## Overtime snaps, before (base) and after (head)",
        "",
        "| window | slice | n | Brier base | Brier head | log loss base | log loss head | ECE base | ECE head |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for wname, w in (("2014-21", f), ("2022-25", h)):
        for s in ("all", "OT1", "OT2", "OT3+"):
            if s in w["base"]:
                b, a = w["base"][s], w["head"][s]
                lines.append(
                    f"| {wname} | {s} | {b['n']} | {b['brier']} | {a['brier']} | {b['logloss']} | "
                    f"{a['logloss']} | {b['ece']} | {a['ece']} |"
                )
    lines += ["", "| window | gap (pred - won) | base | head |", "|---|---|---|---|"]
    for wname, w in (("2014-21", f), ("2022-25", h)):
        for k in ("tied_gap", "second_level_gap"):
            lines.append(f"| {wname} | {k} | {w['base'][k]} | {w['head'][k]} |")
    eoh = rec["end_of_half"]["holdout_2022_25"]
    lines += [
        "",
        "## End of each half (regulation, unchanged by this refit), 2022-25",
        "",
        "| slice | n | Brier | ECE | mean pred | won |",
        "|---|---|---|---|---|---|",
    ]
    for k, v in eoh.items():
        lines.append(f"| {k} | {v['n']} | {v['brier']} | {v['ece']} | {v['mean_pred']} | {v['won']} |")
    if rec.get("seam") and rec["seam"]["base"] and rec["seam"]["head"]:
        lines += [
            "",
            f"## Regulation -> overtime seam ({rec['seam']['base']['games']} reprocessed overtime games tied at the "
            "horn, 2014-25)",
            "",
            "| code | mean abs | p90 | games > 0.10 | OT Timeout rows > 0.10 off the snap |",
            "|---|---|---|---|---|",
        ]
        for arm in ("base", "head"):
            s = rec["seam"][arm]
            if s:
                x = s["first_snap_vs_tie_value"]
                lines.append(
                    f"| {arm} | {x['mean_abs']} | {x['p90_abs']} | {x['games_over_0.10']} | "
                    f"{s['overtime_timeout_rows']['over_0.10_off_the_next_snap']} of {s['overtime_timeout_rows']['n']} |"
                )
    f4 = rec.get("fourth_down_spot_check")
    if f4:
        o = f4["overtime"]
        lines += [
            "",
            f"## Fourth-down spot-check ({f4['games']} reprocessed overtime games)",
            "",
            f"Regulation: {f4['regulation']['decisions']} decisions, {f4['regulation']['recommendation_changed']} "
            f"recommendations changed, max |d go_wp| {f4['regulation']['go_wp_max_abs_diff']}. Overtime: "
            f"{o['decisions']} decisions, {o['no_board_in_head']} with no board (impossible states), "
            f"{o['recommendation_changed']} recommendations changed among the rest; |d go_boost| median "
            f"{o['go_boost_abs_change_pp']['median']} pp, max {o['go_boost_abs_change_pp']['max']} pp.",
        ]
        if o["flips"]:
            lines.append("")
        for r in o["flips"]:
            lines.append(
                f"- {int(r['game_id'])} play {int(r['game_play_number'])}: {r['fourth_down_recommendation']} "
                f"(go {r['go_wp']}, FG {r['fg_wp']}) -> {r['fourth_down_recommendation_head']} "
                f"(go {r['go_wp_head']}, FG {r['fg_wp_head']})"
            )
    if rec.get("q_device_study"):
        q = rec["q_device_study"]
        lines += [
            "",
            "## q booster: CUDA vs CPU (record only; the shipped booster is kept)",
            "",
            "| run | device | sha256 | Brier | log loss |",
            "|---|---|---|---|---|",
        ]
        for k, v in q["runs"].items():
            lines.append(f"| {k} | {v['device']} | `{v['sha256'][:12]}` | {v['brier']} | {v['logloss']} |")
        lines.append(
            f"\nCUDA runs identical: {q['cuda_runs_identical']}; CUDA vs CPU max |dp| "
            f"{q['cuda_vs_cpu_max_abs_dp']:.4f}; CPU refit vs shipped max |dp| {q['cpu_refit_vs_shipped_max_abs_dp']:.4f}."
        )
    return "\n".join(lines) + "\n"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    ap.add_argument("--pbp-root", type=Path, default=Path("/mnt/sdv_repos/cfbfastR-cfb-data/cfb"))
    ap.add_argument("--base-ref", default=None, help="default: git merge-base HEAD origin/main")
    ap.add_argument("--seam-before", type=Path, default=None)
    ap.add_argument("--seam-after", type=Path, default=None)
    ap.add_argument("--seam-before-code", default=None, help="the commit (or note) that produced --seam-before")
    ap.add_argument("--seam-after-code", default=None, help="the commit (or note) that produced --seam-after")
    ap.add_argument("--fourth-before", type=Path, default=None, help="reprocessed games with decision columns, base")
    ap.add_argument("--fourth-after", type=Path, default=None, help="the same games, head")
    ap.add_argument("--q-device-study", action="store_true")
    ap.add_argument("--out-json", type=Path, required=True)
    ap.add_argument("--out-md", type=Path, default=None)
    args = ap.parse_args()
    args.base_ref = args.base_ref or _git("merge-base", "HEAD", "origin/main").strip()

    base = base_runtime(args.base_ref)
    states = fit.base_wp(fit.load_states(args.pbp_root, range(SEASONS[0], SEASONS[1] + 1)), _MODEL_DIR)
    ot = score_overtime(base, overtime_rows(states))
    card = json.loads((_MODEL_DIR / "wp_ot_reach.card.json").read_text(encoding="utf-8"))
    base_card = json.loads(_git("show", f"{args.base_ref}:{CARD}"))
    rec: dict[str, Any] = {
        "what": "CFB overtime WP refit (sdv-py #633, ACC-0203 / ACC-0304 / ACC-0311): impossible overtime states "
        "valued at the tie value, a spread/10 drive term, a fitted interior live_bound, overtime Timeout rows "
        "on the next snap's board",
        "run_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "code": {
            "head": _git("rev-parse", "HEAD").strip(),
            "base": _git("rev-parse", args.base_ref).strip(),
            "dirty": bool(_git("status", "--porcelain", "--untracked-files=no").strip()),
        },
        "recipe": {
            "trainer": "tools/fit_cfb_wp_overtime.py --overtime-only",
            "train_seasons": list(fit.TRAIN),
            "holdout_seasons": list(fit.HOLDOUT),
            "measured_seasons": list(SEASONS),
            "fit": "spread/10 drive coefficients by BFGS maximum likelihood, every other coefficient fixed; "
            "live_bound by scipy minimize_scalar (bounded, xatol 1e-5) on 2004-21 log loss",
            "device": "cpu (no XGBoost booster is trained: the q booster is kept as shipped; see q_device_study)",
            "seed": "none needed (deterministic optimizers); q study seed 0",
            "xgboost": xgb.__version__,
            "polars": pl.__version__,
            "source": "cfbfastR-cfb-data cfb/pbp/parquet/play_by_play_{season}.parquet published 2026-12-14",
        },
        "artifacts": {
            "wp_ot_reach.ubj_sha256": hashlib.sha256((_MODEL_DIR / "wp_ot_reach.ubj").read_bytes()).hexdigest(),
            "card_sha256": hashlib.sha256((_MODEL_DIR / "wp_ot_reach.card.json").read_bytes()).hexdigest(),
            "live_bound": card["overtime"]["live_bound"],
            "spread_coef": [row[-1] for row in card["overtime"]["drive_model"]["coef"]],
        },
        "overtime": overtime_block(ot),
        "end_of_half": end_of_half_block(base, states),
        "seam": {"base": seam_block(args.seam_before), "head": seam_block(args.seam_after)},
        "seam_inputs": {
            arm: None
            if path is None
            else {"path": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "produced_by": code}
            for arm, path, code in (
                ("base", args.seam_before, args.seam_before_code),
                ("head", args.seam_after, args.seam_after_code),
            )
        },
        "regulation_rows_in_reprocessed_games": regulation_identity(args.seam_before, args.seam_after),
        "fourth_down_spot_check": fourth_down_block(args.fourth_before, args.fourth_after),
    }
    if args.q_device_study:
        regulation = fit.load_states(args.pbp_root, range(fit.TRAIN[0], fit.HOLDOUT[1] + 1)).filter(
            pl.col("period") <= 4
        )
        rec["q_device_study"] = q_device_study(regulation)
    rec["gates"] = gates(
        rec["overtime"],
        rec["end_of_half"],
        rec["seam"]["base"],
        rec["seam"]["head"],
        card,
        base_card,
        base,
        rec["regulation_rows_in_reprocessed_games"],
        rec["fourth_down_spot_check"],
    )
    rec["passed"] = all(v["passed"] for v in rec["gates"].values())
    args.out_json.write_text(json.dumps(rec, indent=1) + "\n", encoding="utf-8", newline="\n")
    if args.out_md:
        args.out_md.write_text(markdown(rec), encoding="utf-8", newline="\n")
    print(json.dumps({k: v["passed"] for k, v in rec["gates"].items()}, indent=1), "passed:", rec["passed"])


if __name__ == "__main__":
    main()
