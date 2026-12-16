"""The pre-registered level and interval re-gate of the NBA pick curves (``REGATE_PREREGISTRATION.md``).

``tools/models/nba_draft/regate_pick_curves.py`` scored the 2016-2019 holdout once and wrote
``regate_results.json``. Both models FAILED the level gate (every curve sits low; rank, MAE and coverage
pass). The pre-registered ship rule withheld the change; the owner overrode it for the interval columns
("Ship the intervals anyway", 2026-12-15). These tests recompute every point number from the real corpus,
pin the FAIL, and pin the shipped interval columns on real holdout picks.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_draft_model import _load_artifact
from sportsdataverse.nba.nba_draft_model import _score as score_draft
from sportsdataverse.nba.nba_rookie_projection import _load_rookie_artifact
from sportsdataverse.nba.nba_rookie_projection import _score as score_rookie
from tools.models.nba_draft import capture_pick_corpus as cap
from tools.models.nba_draft import regate_pick_curves as rg
from tools.models.nba_draft.fit_pick_curve import OVERRIDE, apply_curve

RESULTS = json.loads(Path("tools/models/nba_draft/regate_results.json").read_text(encoding="utf-8"))
LABELS = ["value_4y", "rookie_value", "soph_value", "rookie_min"]
SHIPPED = {  # label -> (artifact loader, scorer, point column)
    "value_4y": (_load_artifact, "draft", "proj_value_4y"),
    "rookie_value": (_load_rookie_artifact, "rookie", "proj_rookie_value"),
    "soph_value": (_load_rookie_artifact, "rookie", "proj_soph_value"),
}


@pytest.fixture(scope="module")
def corpus() -> pl.DataFrame:
    c = pl.read_parquet(rg.CORPUS)
    assert c.schema["player_id"] == pl.Utf8 and c.schema["value_4y"] == pl.Float64
    return c


@pytest.fixture(scope="module")
def holdout(corpus: pl.DataFrame) -> pl.DataFrame:
    return rg._between(corpus, rg.HOLDOUT)


def test_value_4y_uses_exactly_four_seasons(corpus: pl.DataFrame) -> None:
    """Real release season rows of six 2016-2017 top-3 picks: horizon 4 reproduces the corpus, 3 and 5 do not."""
    rows = pl.read_parquet("tests/fixtures/nba_draft/horizon_player_seasons.parquet")
    picks = corpus.select("player_id", "draft_year", "value_4y")
    assert rows.schema["player_id"] == picks.schema["player_id"] == pl.Utf8
    post = (
        cap.box_vorp(rows).join(picks.drop("value_4y"), on="player_id").filter(pl.col("season") > pl.col("draft_year"))
    )
    assert post["player_id"].n_unique() == 6
    for h in (3, 4, 5):
        got = post.group_by("player_id").agg(cap.horizon_value(h)).join(picks, on="player_id", suffix="_corpus")
        diff = (got["value_4y"] - got["value_4y_corpus"]).abs().max()
        assert (diff < 1e-9) == (h == cap.HORIZON == 4), f"horizon {h}: max diff {diff}"


@pytest.mark.parametrize("label", LABELS)
def test_recorded_design_curve_and_interval_reproduce(corpus: pl.DataFrame, label: str) -> None:
    rec = RESULTS["labels"][label]
    sel = rg.select_design(corpus, label)
    assert sel == {k: rec[k] for k in ("selected", "pseudo_holdout_relative_bias")}
    train = rg._between(corpus, rg.TRAIN)
    curve = rg.fit_design(train, label, rec["selected"], (2011, 2015))
    assert curve["intercept"] == pytest.approx(rec["curve"]["intercept"], abs=1e-9)
    assert curve["coef"] == pytest.approx(rec["curve"]["coef"], abs=1e-9)
    assert np.allclose(rg.residual_quantiles(curve, train, label), rec["interval_q"], rtol=0, atol=1e-5)


@pytest.mark.parametrize("label", LABELS)
def test_recorded_holdout_point_metrics_reproduce(corpus: pl.DataFrame, holdout: pl.DataFrame, label: str) -> None:
    rec = RESULTS["labels"][label]
    train = rg._between(corpus, rg.TRAIN)
    assert holdout.height == rec["holdout"]["n"] == 240
    pick, y = holdout["overall_pick"].to_numpy(), holdout[label].to_numpy()
    pred = apply_curve(rec["curve"], pick)
    base = rg.pick_mean_baseline(train, label, pick)
    lo, hi = rg.interval(rec["curve"], rec["interval_q"], pick)
    m = rec["holdout"]
    assert (pred - y).mean() / y.mean() == pytest.approx(m["relative_bias"], abs=1e-4)
    assert np.abs(pred - y).mean() / np.abs(base - y).mean() == pytest.approx(m["mae_ratio"], abs=1e-4)
    assert ((y >= lo) & (y <= hi)).mean() == pytest.approx(m["coverage80"], abs=1e-4)
    assert rg.holdout_verdict(m) == rec["holdout_gates"]


def test_the_recorded_verdict_is_still_fail() -> None:
    """Pinned outcome: rank, accuracy and coverage pass, level fails for every gated label.

    The owner's override shipped the intervals; it did not turn the FAIL into a pass. Never relax
    LEVEL_BAND to flip this; a new design needs a new pre-registration.
    """
    assert rg.LEVEL_BAND == 0.15 and rg.MAE_MARGIN == 1.02 and rg.COVERAGE_BAND == (0.75, 0.85)
    for label in ("value_4y", "rookie_value", "soph_value"):
        g = RESULTS["labels"][label]["holdout_gates"]
        assert g == {"rank": True, "level": False, "accuracy": True, "coverage": True}, label
        assert RESULTS["labels"][label]["holdout"]["relative_bias"] < -rg.LEVEL_BAND  # the curve sits low
    assert RESULTS["models"]["draft_value"]["holdout_pass"] is False
    assert RESULTS["models"]["rookie_projection"] == {"holdout_pass": False, "reserve": "not reached"}


@pytest.mark.parametrize("label", list(SHIPPED))
def test_artifacts_carry_the_results_file_and_the_override(label: str) -> None:
    load, _, _ = SHIPPED[label]
    art, rec = load(), RESULTS["labels"][label]
    assert art["curves"][label] == rec["curve"]
    iv = art["intervals"][label]
    assert iv["q"] == rec["interval_q"] and iv["bands"] == [[1, 14], [15, 30], [31, 60]] and iv["nominal"] == 0.8
    assert iv["holdout_gates"] == rec["holdout_gates"] and iv["holdout_gates"]["level"] is False
    assert iv["holdout_coverage80"] == rec["holdout"]["coverage80"]
    ov = art["regate"]["override"]
    assert ov["decisions"] == OVERRIDE["decisions"]
    assert [(d["date"], d["owner_words"]) for d in ov["decisions"]] == [
        ("2026-12-15T20:56Z", "Ship the intervals anyway"),
        ("2026-12-15T23:03Z", "Accept both"),
    ]
    assert any(f"{rec['holdout']['relative_bias']:.3f}" in c for c in ov["changes"])
    assert art["regate"]["verdict"].startswith("FAIL")


@pytest.mark.parametrize("label", list(SHIPPED))
def test_shipped_interval_columns_on_real_holdout_picks(holdout: pl.DataFrame, label: str) -> None:
    """Names, dtypes, p10 <= point <= p90, and the scorer's coverage equals the recorded one (no silent no-op)."""
    load, which, col = SHIPPED[label]
    frame = holdout.select("player_id", "draft_year", "overall_pick", "player_name")
    if which == "draft":
        out = score_draft(frame.with_columns(pl.lit("x").alias("organization")), load())
    else:
        out = score_rookie(frame, load())
    cols = [col, f"{col}_p10", f"{col}_p90"]
    assert all(out.schema[c] == pl.Float64 for c in cols)
    assert out.select(pl.any_horizontal(pl.col(cols).is_null())).to_series().sum() == 0
    assert (out[f"{col}_p10"] <= out[col]).all() and (out[col] <= out[f"{col}_p90"]).all()
    assert (out[f"{col}_p90"] - out[f"{col}_p10"]).min() > 0
    joined = out.join(holdout.select("player_id", label), on="player_id")
    assert joined.height == 240
    inside = (joined[label] >= joined[f"{col}_p10"]) & (joined[label] <= joined[f"{col}_p90"])
    # the results file rounds to 4 decimals; one pick of 240 moves coverage by 0.0042
    assert inside.mean() == pytest.approx(RESULTS["labels"][label]["holdout"]["coverage80"], abs=1e-4)


def test_reserve_stays_unscored() -> None:
    """The override shipped intervals, not a pass: neither the gate script nor the capture opens the reserve."""
    with pytest.raises(SystemExit, match="reserve stays unscored"):
        rg.reserve(json.loads(json.dumps(RESULTS)))
    for first, last in ((2024, 2025), (2023, 2024), (2025, 2025)):
        with pytest.raises(SystemExit, match="reserve stays unscored"):
            cap.reserve_guard(first, last)
    cap.reserve_guard(2020, 2022)  # the diagnostic window is not the reserve
    assert not (rg.FIXTURES / "post_2024_2025.parquet").exists(), "the reserve was captured despite the failure"


def test_soph_rescale_is_recorded_against_the_old_curve(corpus: pl.DataFrame, holdout: pl.DataFrame) -> None:
    """proj_soph_value is the pooled 2003-2015 curve times the recorded scale; the old curve's bias is recomputed."""
    iv = _load_rookie_artifact()["intervals"]["soph_value"]
    old, new = iv["replaced_pooled_curve"], _load_rookie_artifact()["curves"]["soph_value"]
    assert iv["design"] == "recent" and old["gated"] is False
    assert new["coef"] == pytest.approx([c * old["scale"] for c in old["curve"]["coef"]], rel=1e-5)
    pick, y = holdout["overall_pick"].to_numpy(), holdout["soph_value"].to_numpy()
    assert (apply_curve(old["curve"], pick) - y).mean() / y.mean() == pytest.approx(
        old["holdout_relative_bias"], abs=1e-4
    )


def test_every_real_pick_gets_an_interval(corpus: pl.DataFrame) -> None:
    """Every pick of every 2003-2019 class (real draft rows): no null bound, p10 <= point <= p90."""
    frame = corpus.select("player_id", "draft_year", "overall_pick", "player_name")
    d = score_draft(frame.with_columns(pl.lit("x").alias("organization")), _load_artifact())
    r = score_rookie(frame, _load_rookie_artifact())
    for out, col in ((d, "proj_value_4y"), (r, "proj_rookie_value"), (r, "proj_soph_value")):
        assert out.height == corpus.height
        assert sum(out.select(pl.col(col, f"{col}_p10", f"{col}_p90").null_count()).row(0)) == 0
        assert ((out[f"{col}_p10"] <= out[col]) & (out[col] <= out[f"{col}_p90"])).all(), col


def _doc_texts() -> dict[str, str]:
    import yaml

    from sportsdataverse.nba.nba_draft_model import nba_draft_model
    from sportsdataverse.nba.nba_rookie_projection import nba_rookie_projection

    desc = yaml.safe_load(Path("tools/codegen/manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    prereg = Path(rg.PREREG).read_text(encoding="utf-8").partition("## Appended")[2]
    ledger = json.loads(Path("tools/models/model_ledger.json").read_text(encoding="utf-8"))
    rows = [r for r in ledger["models"] if r["league"] == "nba" and r["model"] in ("draft_value", "rookie_projection")]
    return {
        "nba_draft_model": nba_draft_model.__doc__ or "",
        "nba_rookie_projection": nba_rookie_projection.__doc__ or "",
        "descriptions": json.dumps([desc["nba_draft_model"], desc["nba_rookie_projection"]]),
        "preregistration": prereg,
        "ledger": json.dumps([r["gaps"] for r in rows]),
        "artifacts": json.dumps([_load_artifact()["regate"], _load_rookie_artifact()["regate"]]),
    }


def test_doc_numbers_match_the_results_file() -> None:
    """No hand-typed number can drift: every signed bias and every 'NN% low' in the docs is a recorded value."""
    import re

    labels, rk = RESULTS["labels"], _load_rookie_artifact()["intervals"]["soph_value"]["replaced_pooled_curve"]
    diag = labels["value_4y"]["diagnostic_2020_2022"]["relative_bias"]
    biases = [labels[t]["holdout"]["relative_bias"] for t in ("value_4y", "rookie_value", "soph_value")]
    signed = {f"{b:.3f}" for b in [*biases, diag, rk["holdout_relative_bias"]]} | {f"{diag:.4f}"}
    unsigned = {f"{labels[t]['holdout'][k]:.3f}" for t in SHIPPED for k in ("mae_ratio", "coverage80")}
    pct = {str(round(-b * 100)) for b in [*biases, diag]}
    for name, text in _doc_texts().items():
        for tok in re.findall(r"-0\.\d{3,4}", text):
            assert tok in signed, f"{name}: {tok} is not a recorded bias"
        for tok in re.findall(r"(?<![-\d.])0\.(?:9|7|8)\d{2}(?!\d)", text):
            assert f"0.{tok[2:]}" in unsigned | {"0.800"}, f"{name}: {tok} is not a recorded MAE ratio / coverage"
        for tok in re.findall(r"(\d+)% low", text):
            assert tok in pct, f"{name}: {tok}% low is not a recorded bias"
        for tok in re.findall(r"1\.04\d+", text):
            assert tok == f"{rk['scale']:.4f}", f"{name}: scale {tok}"
    docs = _doc_texts()
    assert f"{diag:.3f}" in docs["nba_draft_model"] and "42% low" in docs["nba_draft_model"]
    assert (
        f"{rk['scale']:.4f}" in docs["nba_rookie_projection"]
        and f"{rk['holdout_relative_bias']:.3f}" in docs["descriptions"]
    )
    for d in ("preregistration", "artifacts"):
        assert "Accept both" in docs[d] and "Ship the intervals anyway" in docs[d], d
