"""The WNBA box prior and current-impact gates (NM-0407), re-derived from what the fit tools wrote.

``tests/fixtures/wnba_box_prior_v2`` holds ``tools/fit_box_prior_v2.py --league wnba``'s gate (held-out
squared error per method, split and WNBA regular season 1998-2026) and report; ``tests/fixtures/
wnba_current_impact`` holds ``tools/fit_current_impact.py --league wnba``'s fit, gate and report, with the
partition and meta sidecars (README there). The floors sit under the observed values and are never lowered
to pass: if a refit falls below one, debug the model.

The WNBA box prior has no adjusted-RAPM prior to beat, so its gate baseline is plain RAPM (``rapm``) at the
WNBA fixed penalty, where the NBA's is today's adjusted RAPM.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_AGE_CENTER, BOX_PRIOR_HALF_LIFE, BOX_PRIOR_RIDGE_ALPHA
from sportsdataverse.nba.nba_current_impact import CURRENT_IMPACT_LEVEL_SD, CURRENT_IMPACT_PRIOR_WINDOW_DAYS
from sportsdataverse.nba.nba_rapm import RAPM_PENALTY

wci = importlib.import_module(
    "sportsdataverse.wnba.wnba_current_impact"
)  # the package re-exports a function of that name

_ROOT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _ROOT / "tools" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


d38 = _load("fit_box_prior_v2")
fit = _load("fit_current_impact")
_BP = _ROOT / "tests" / "fixtures" / "wnba_box_prior_v2"
_FX = _ROOT / "tests" / "fixtures" / "wnba_current_impact"


def test_the_fit_repairs_team_minutes_and_turnovers_as_the_publishing_build_does() -> None:
    """Six captured games: 2000 and 2003 team logs carry zero minutes and turnovers in some games."""
    teams = pl.read_parquet(_BP / "team_log_repair_teams.parquet")
    players = pl.read_parquet(_BP / "team_log_repair_players.parquet")
    fixed = d38._repair_team_logs(teams, players)
    assert fixed.columns == teams.columns and fixed.height == teams.height == 12
    bad = teams["min"] == 0
    assert teams.filter(bad)["season"].to_list() == [2000, 2000, 2003, 2003]
    assert (fixed.filter(bad)["min"] == 200).all()
    assert fixed.filter(bad)["tov"].to_list() == [15, 17, 12, 12]
    # a sane row keeps its turnovers (they include the team's own) and moves only by minute rounding
    assert (fixed.filter(~bad)["tov"] == teams.filter(~bad)["tov"]).all()
    assert (fixed.filter(~bad)["min"] - teams.filter(~bad)["min"]).abs().max() <= 2


@pytest.fixture(scope="module")
def bp_gate() -> pl.DataFrame:
    return pl.read_parquet(_BP / "gate.parquet")


@pytest.fixture(scope="module")
def bp_report() -> dict:
    return json.loads((_BP / "report.json").read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def gate() -> pl.DataFrame:
    return pl.read_parquet(_FX / "gate.parquet")


@pytest.fixture(scope="module")
def report() -> dict:
    return json.loads((_FX / "report.json").read_text(encoding="utf-8"))


def _paired(gate: pl.DataFrame, split: pl.Expr, method: str) -> np.ndarray:
    """Per season, plain RAPM's held-out MSE minus ``method``'s, in basis points."""
    per = (
        gate.filter(split)
        .group_by("season", "method")
        .agg((pl.col("sse").sum() / pl.col("n").sum()).alias("mse"))
        .pivot("method", index="season", values="mse")
        .sort("season")
    )
    return (per["rapm"] - per[method]).to_numpy() * 1e4


_FOLDS = pl.col("split").str.starts_with("fold")
_CHRONO = pl.col("split") == "chrono"


def test_the_box_prior_gate_covers_every_season_split_and_method(bp_gate) -> None:
    assert sorted(bp_gate["season"].unique()) == list(d38.GATE_SEASONS)
    assert set(bp_gate["method"].unique()) == {"rapm", "v2", "v2_fixed", "prior"}
    per = bp_gate.group_by("season").agg(pl.col("split").n_unique().alias("splits"), pl.len())
    assert (per["splits"] == d38.FOLDS + 1).all() and (per["len"] == (d38.FOLDS + 1) * 4).all()
    assert bp_gate.group_by("season", "split").agg(pl.col("n").n_unique())["n"].max() == 1


@pytest.mark.parametrize(
    ("method", "split", "seasons_from", "size", "mean", "t", "better"),
    [
        # observed: +7.315 bp (SE 0.277, t 26.4), 29 of 29; chrono 2006+ +8.854 (SE 0.996, t 8.9), 21 of 21
        ("v2_fixed", _FOLDS, 1998, 29, 6.0, 15.0, 28),
        ("v2_fixed", _CHRONO, 2006, 21, 6.0, 5.0, 19),
        # observed: +5.547 bp (SE 0.598, t 9.3), 29 of 29; chrono 2006+ +4.517 (SE 1.159, t 3.9), 18 of 21
        ("v2", _FOLDS, 1998, 29, 4.0, 6.0, 27),
        ("v2", _CHRONO, 2006, 21, 2.5, 2.5, 15),
    ],
)
def test_the_box_prior_beats_plain_rapm(bp_gate, method, split, seasons_from, size, mean, t, better) -> None:
    """Chronological (fit before the 60%-of-games date, score after) is gated on 2006+, where the prior is
    strictly walk-forward; 1997-2005 priors learn from every other season."""
    d = _paired(bp_gate.filter(pl.col("season") >= seasons_from), split, method)
    assert d.size == size
    assert d.mean() > mean and d.mean() / (d.std(ddof=1) / np.sqrt(d.size)) > t and (d > 0).sum() >= better


def test_the_box_prior_report_is_its_gate(bp_gate, bp_report) -> None:
    for kind, split in (("heldout", _FOLDS), ("chrono", _CHRONO)):
        for m in ("v2", "v2_fixed", "prior"):
            d = _paired(bp_gate, split, m)
            assert bp_report[kind][f"rapm_minus_{m}_bp"][0] == pytest.approx(d.mean(), rel=1e-9)


def test_reml_weights_the_prior_heavily(bp_report) -> None:
    """Observed: offense 0.944, defense 0.898; offense sits at the 1e7 penalty bound in 6 of 29 seasons."""
    w = bp_report["prior_weight_all_seasons"]
    assert w["offense"] > 0.9 and w["defense"] > 0.85 and w["seasons_offense_at_bound"] <= 8


def test_constants_cite_the_fit(report) -> None:
    """The package constants are fit.json's SDs to 3 significant figures; fit.json is this tool's WNBA fit."""
    f = json.loads((_FX / "fit.json").read_text(encoding="utf-8"))
    p = f["params"]
    assert p == report["fit"]["params"]
    assert f["fit_seasons"] == [min(fit.FIT_SEASONS), max(fit.FIT_SEASONS)] and f["start"] == fit.START
    for name, key in (("ENTRY", "entry_sd"), ("SEASON", "season_sd"), ("TEAM", "team_sd"), ("DRIFT", "drift_sd")):
        assert getattr(wci, f"WNBA_CURRENT_IMPACT_{name}_SD") == pytest.approx(p[key], rel=0.01), name
        assert getattr(wci.WNBA_CURRENT_IMPACT_PARAMS, key) == getattr(wci, f"WNBA_CURRENT_IMPACT_{name}_SD")
    assert p["level_sd"] == CURRENT_IMPACT_LEVEL_SD == wci.WNBA_CURRENT_IMPACT_PARAMS.level_sd
    assert p["noise_var_fallback"] == wci.WNBA_CURRENT_IMPACT_NOISE_VAR_FALLBACK == fit.NOISE_VAR_FALLBACK["wnba"]


def test_the_partition_sidecar_is_the_tools_split(gate) -> None:
    """partition.json names the fit, tuning and gate seasons and every scored evaluation date."""
    part = json.loads((_FX / "partition.json").read_text(encoding="utf-8"))
    assert part["fit_seasons"] == list(fit.FIT_SEASONS) and part["gate_seasons"] == list(fit.GATE_SEASONS)
    assert part["baseline_tuning_seasons"] == list(fit.FIT_SEASONS) and part["filter_start"] == fit.START
    assert not set(part["fit_seasons"]) & set(part["gate_seasons"])
    dates = {s: sorted(str(d) for d in g["as_of"].unique()) for (s,), g in gate.group_by("season")}
    assert {int(k): v for k, v in part["evaluation_dates"].items()} == dates


_METHODS = {
    "current", "current_no_drift", "current_no_team", "current_no_season",
    "window_prior", "season_to_date", "season_to_date_window_prior",
    "season_to_date_tuned", "season_to_date_window_prior_tuned",
}  # fmt: skip


def test_both_fixtures_name_the_wnba_run(bp_report, report) -> None:
    """Each report records the league ``--league`` set: its id, padding and RAPM penalty (not the NBA's)."""
    want = {
        "name": "wnba",
        "league_id": "10",
        "pad_poss": wci.WNBA_BOX_PRIOR_PAD_POSS,
        "rapm_penalty": RAPM_PENALTY["10"],
    }
    assert bp_report["league"] == want and report["league"] == want
    assert d38.LEAGUES["wnba"].pad_poss == wci.WNBA_BOX_PRIOR_PAD_POSS and d38.LEAGUES["wnba"].rs_prefix == "102"


def test_the_wnba_reuses_the_nbas_a_priori_constants() -> None:
    """Shared with the NBA as a priori choices (none was fitted there either; module docstring): pinned, so a
    change on the NBA side has to decide for the WNBA too. The WNBA box-prior gate above is what checks them."""
    assert (BOX_PRIOR_HALF_LIFE, BOX_PRIOR_RIDGE_ALPHA, BOX_PRIOR_AGE_CENTER) == (4.0, 1.0, 27.0)
    assert CURRENT_IMPACT_PRIOR_WINDOW_DAYS == 365 and CURRENT_IMPACT_LEVEL_SD == 0.05


def test_the_league_flag_sets_the_tools(tmp_path, report) -> None:
    """``report --league wnba`` through ``main`` rebinds the league and the baseline grid, and re-derives the
    committed report from the committed gate."""
    for name in ("gate.parquet", "fit.json", "baseline_fit.json"):
        (tmp_path / name).write_bytes((_FX / name).read_bytes())
    try:
        assert fit.main(["report", str(tmp_path), "--league", "wnba"]) in (0, None)
        assert fit._d38.LG.name == "wnba" and fit.BASELINE_PENALTY_GRID == fit.BASELINE_PENALTY_GRIDS["wnba"]
        assert json.loads((tmp_path / "report.json").read_text(encoding="utf-8")) == report
    finally:
        fit._d38.LG, fit.BASELINE_PENALTY_GRID = fit._d38.LEAGUES["nba"], fit.BASELINE_PENALTY_GRIDS["nba"]


def test_a_directory_keeps_its_league(tmp_path) -> None:
    """A WNBA run refuses a directory an NBA run wrote (its cached inputs, gate rows, tuned penalties):
    marked, or written before the mark (its fit.json names the league, or it holds unmarked inputs)."""
    nba_fit = (_ROOT / "tests" / "fixtures" / "bb_current_impact" / "fit.json").read_bytes()
    cases = {
        "marked": ("league.txt", b"nba", "nba"),
        "fit": ("fit.json", nba_fit, "nba"),
        "poss": ("poss_2014.parquet", b"", "unknown"),
    }
    for d, (name, body, held) in cases.items():
        (tmp_path / d).mkdir()
        (tmp_path / d / name).write_bytes(body)
        with pytest.raises(SystemExit, match=f"holds league {held}"):
            fit.main(["inputs", str(tmp_path / d), "--league", "wnba"])
    assert fit._d38.LG.name == "nba"  # refused before the league was switched
    assert not (tmp_path / "fit" / "league.txt").exists()


def test_gate_covers_every_method_date_and_possession(gate) -> None:
    """Observed: 20 seasons, 9 methods, the same possessions per method, at least 8 dates a season (2020)."""
    assert set(gate["method"].unique()) == _METHODS
    assert set(gate["season"].unique()) == set(range(2007, 2027))
    per = gate.group_by("method").agg(pl.len(), pl.col("n").sum())
    assert per["len"].n_unique() == 1 and per["n"].n_unique() == 1  # every method scored the same possessions
    assert gate.group_by("season").agg(pl.col("as_of").n_unique())["as_of"].min() >= 8


def test_report_rederives_from_gate(gate, report) -> None:
    for m, v in report["gate_vs_season_to_date"].items():
        r = fit.margin(gate, "season_to_date", m, fit.GATE_SEASONS)
        assert r["margin_bp"] == pytest.approx(v["margin_bp"], abs=1e-9)
        assert r["boot_se_bp"] == pytest.approx(v["boot_se_bp"], abs=1e-9)


def test_gate_passes_and_floors(gate, report) -> None:
    """The BB-D39 gate on WNBA 2014-2026: margin > 0, season-cluster bootstrap 2.5% > 0.

    Observed 2026-12-12: +7.77 bp (bootstrap SE 0.84, 95% +6.22..+9.48), better in 13 of 13 seasons, per-season
    t 95% lower bound +6.21; 84+ days in +4.76 (SE 2.12, 95% +0.85..+9.12); the window prior alone 7.12 bp
    behind the filter.
    """
    r = fit.gate_result(gate)
    assert r["pass"] is True and report["gate_pass"] is True
    m = r["margin"]
    assert m["margin_bp"] > 6.0 and m["boot_ci95_bp"][0] > 5.0 and m["seasons_better"] >= 12
    assert m["per_season_t95_bp"][0] > 4.5
    assert r["by_days_in"]["84+"]["margin_bp"] > 2.0 and r["by_days_in"]["84+"]["boot_ci95_bp"][0] > 0
    assert r["ablations_vs_current"]["window_prior"]["margin_bp"] > 4.0  # the filter, not the prior alone
    for k in ("by_days_in", "current_vs_baselines", "ablations_vs_current"):
        for name, v in r[k].items():
            got = report["gate_by_days_in" if k == "by_days_in" else k][name]
            assert v["margin_bp"] == pytest.approx(got["margin_bp"], abs=1e-9), (k, name)


@pytest.mark.parametrize(
    "base", ["season_to_date_window_prior", "season_to_date_tuned", "season_to_date_window_prior_tuned"]
)
def test_current_beats_the_stronger_baselines(gate, base) -> None:
    m = fit.margin(gate, base, "current", fit.GATE_SEASONS)
    assert m["margin_bp"] > 0 and m["boot_ci95_bp"][0] > 0


def test_the_tuned_baselines_are_not_at_the_grid_edge() -> None:
    """A penalty picked at the grid's end is not a tuned baseline: the grid must bracket the pick."""
    b = json.loads((_FX / "baseline_fit.json").read_text(encoding="utf-8"))
    grid = fit.BASELINE_PENALTY_GRIDS["wnba"]
    for kind in ("season", "window"):
        assert [float(k) for k in b[kind]["mse_by_penalty"]] == list(grid)
        assert grid[0] < b[kind]["penalty"] < grid[-1], kind


def test_gate_rows_carry_the_fit_they_were_scored_with(gate) -> None:
    fp = fit.fingerprints(_FX)
    assert gate.filter(pl.col("fingerprint") != pl.col("method").replace_strict(fp)).height == 0


def test_the_meta_sidecar_hashes_the_committed_files() -> None:
    import hashlib

    for fx, need in ((_FX, {"gate.parquet", "fit.json", "baseline_fit.json", "report.json"}),
                     (_BP, {"gate.parquet", "report.json"})):  # fmt: skip
        meta = json.loads((fx / "meta.json").read_text(encoding="utf-8"))
        for name, sha in meta["fixture_sha256"].items():
            assert hashlib.sha256((fx / name).read_bytes()).hexdigest() == sha, name
        assert need <= set(meta["fixture_sha256"]) and meta["inputs"] and meta["stage_input_sha256"]
