"""Tests for the ④ batter aging curve + Marcel projection (T6.2, Phase 4)."""

from __future__ import annotations

import importlib

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.mlb.mlb_batter_projection import aging_curve, marcel_projection, mlb_batter_projection


def _panel() -> pl.DataFrame:
    rows = []
    for pid in range(30):
        for age in range(22, 33):
            base = 0.300 + (min(age, 27) - 22) * 0.010 - max(age - 27, 0) * 0.005
            rows.append({"batter": pid, "season": 2000 + age, "age": age, "xwoba": base, "pa": 500})
    return pl.DataFrame(rows)


def test_aging_curve_peaks_at_27() -> None:
    c = aging_curve(_panel())
    peak_age = c.sort("curve", descending=True)["age"][0]
    assert peak_age == 27


def test_aging_curve_delta_signs() -> None:
    c = aging_curve(_panel())
    by_age = {r["age"]: r["delta"] for r in c.iter_rows(named=True)}
    assert by_age[23] > 0  # still improving pre-peak
    assert by_age[29] < 0  # declining post-peak


def test_marcel_projection_regresses_toward_league_and_excludes_target_season() -> None:
    # batter 1: 3 seasons, all at the SAME raw value (0.330) so the only
    # difference from batter 2 is the amount of supporting evidence (more
    # seasons/PA -> less shrinkage needed for the same raw distance from league).
    history = pl.DataFrame(
        {
            "batter": [1, 1, 1, 2],
            "season": [2021, 2022, 2023, 2023],
            "age": [25, 26, 27, 26],
            "xwoba": [0.330, 0.330, 0.330, 0.330],
            "pa": [500, 550, 600, 600],
        }
    )
    aging = aging_curve(
        pl.DataFrame(
            {
                "batter": list(range(30)) * 2,
                "season": [2020] * 30 + [2021] * 30,
                "age": [25] * 30 + [26] * 30,
                "xwoba": [0.31] * 30 + [0.315] * 30,
                "pa": [500] * 60,
            }
        )
    )
    proj = marcel_projection(history, 2024, aging, league_xwoba=0.315)
    p1 = proj.filter(pl.col("batter") == 1).row(0, named=True)
    p2 = proj.filter(pl.col("batter") == 2).row(0, named=True)
    # regression should pull the projection toward the league mean, between
    # the raw last-season value (0.34) and league mean (0.315)
    assert 0.315 < p1["proj_xwoba"] < 0.340
    dist1 = abs(p1["proj_xwoba"] - 0.315)
    dist2 = abs(p2["proj_xwoba"] - 0.315)
    # batter 2 has only 1 prior season (less info) -> regressed harder (closer to league mean)
    assert dist2 < dist1

    # leakage assert: injecting a season==target_season row must not change the projection
    leaked_history = pl.concat(
        [
            history,
            pl.DataFrame({"batter": [1], "season": [2024], "age": [28], "xwoba": [0.99], "pa": [999]}),
        ]
    )
    proj_leaked = marcel_projection(leaked_history, 2024, aging, league_xwoba=0.315)
    p1_leaked = proj_leaked.filter(pl.col("batter") == 1).row(0, named=True)
    assert abs(p1_leaked["proj_xwoba"] - p1["proj_xwoba"]) < 1e-9


def test_mlb_batter_projection_schema_and_pandas() -> None:
    history = pl.DataFrame(
        {
            "batter": [1, 1, 1],
            "season": [2021, 2022, 2023],
            "age": [25, 26, 27],
            "xwoba": [0.300, 0.310, 0.320],
            "pa": [500, 500, 500],
        }
    )
    out = mlb_batter_projection(2024, history=history)
    assert out.columns == ["batter", "age", "proj_xwoba", "proj_pa"]
    assert out.schema["batter"] == pl.Int64
    assert out.height == 1

    pdf = mlb_batter_projection(2024, history=history, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)


def test_mlb_batter_projection_wrapper_aging_path_excludes_target_season() -> None:
    # Panel of players aged 25->26->27 across 2021-2023; the wrapper builds the
    # aging curve internally, so a target-season (2024) row must NOT leak its
    # year-over-year delta into the age adjustment.
    rows = []
    for pid in range(20):
        for season, age, x in [(2021, 25, 0.310), (2022, 26, 0.315), (2023, 27, 0.320)]:
            rows.append({"batter": pid, "season": season, "age": age, "xwoba": x, "pa": 500})
    history = pl.DataFrame(rows)
    base = mlb_batter_projection(2024, history=history)

    # inject an extreme 2024 (age 28) row per player; if the wrapper leaked, the
    # age-28 aging delta (hence every age-28 projection) would move.
    leak = pl.concat(
        [
            history,
            pl.DataFrame([{"batter": pid, "season": 2024, "age": 28, "xwoba": 0.900, "pa": 999} for pid in range(20)]),
        ]
    )
    leaked = mlb_batter_projection(2024, history=leak)

    j = base.join(leaked, on="batter", suffix="_leak")
    assert j.height == base.height
    assert (j["proj_xwoba"] - j["proj_xwoba_leak"]).abs().max() < 1e-9


def test_mlb_batter_projection_empty_history_returns_documented_schema() -> None:
    empty_history = pl.DataFrame(
        schema={"batter": pl.Int64, "season": pl.Int64, "age": pl.Int64, "xwoba": pl.Float64, "pa": pl.Int64}
    )
    out = mlb_batter_projection(2024, history=empty_history)
    assert out.height == 0
    assert out.columns == ["batter", "age", "proj_xwoba", "proj_pa"]


def _observed_history() -> pl.DataFrame:
    return pl.read_csv("tests/fixtures/mlb_hitting/batter_projection_2022_2024.csv")


def test_projection_retains_calendar_weights_and_ages_after_gaps():
    history = _observed_history()
    out = mlb_batter_projection(2025, history=history)
    assert out.height == 7
    assert out["proj_pa"].sum() == history["pa"].sum()
    mean = (history["xwoba"] * history["pa"]).sum() / history["pa"].sum()
    # Four observed year-to-year pairs. The returner missing 2023 contributes no delta.
    deltas = {
        32: 0.3390815592480889 - 0.31338837908077605,
        33: 0.3152224918552675 - 0.3390815592480889,
        34: 0.28766424473825775 - 0.30283020914929565,
        23: 0.28339405811673224 - 0.31638504055244476,
    }
    assert dict(aging_curve(history).select("age", "delta").iter_rows()) == pytest.approx(deltas)
    for player, age, estimate, appearances in out.iter_rows():
        rows = history.filter(pl.col("batter") == player).to_dicts()
        weighted = [(r["pa"] * {2022: 3, 2023: 4, 2024: 5}[r["season"]], r["xwoba"]) for r in rows]
        baseline = (1200 * mean + sum(w * x for w, x in weighted)) / (1200 + sum(w for w, _ in weighted))
        assert appearances == sum(r["pa"] for r in rows)
        assert age == rows[0]["age"] + 2025 - rows[0]["season"]
        assert estimate == pytest.approx(baseline + deltas.get(age, 0.0))


def test_projection_auto_history_reports_missing_year_and_age(monkeypatch):
    mod = importlib.import_module("sportsdataverse.mlb.mlb_batter_projection")
    stats = _observed_history().drop("age").filter(pl.col("season") != 2023)
    calls = []

    def pull(start, end, *, season_type):
        year = int(start[:4])
        calls.append((start, end, season_type))
        return stats.filter(pl.col("season") == year)

    monkeypatch.setattr(mod, "mlb_expected_stats", pull)
    with pytest.warns(UserWarning) as notes:
        out = mlb_batter_projection(2025)
    assert "2023" in str(notes[0].message)
    assert "null ages" in str(notes[1].message)
    assert calls == [(f"{y}-01-01", f"{y}-12-01", "regular") for y in (2022, 2023, 2024)]
    assert out["age"].null_count() == out.height == stats["batter"].n_unique()
    assert out["proj_pa"].sum() == stats["pa"].sum()
    assert out["proj_xwoba"].is_finite().all()
    assert mlb_batter_projection(2022, history=stats.with_columns(pl.lit(None, dtype=pl.Int64).alias("age"))).is_empty()
    monkeypatch.setattr(mod, "mlb_expected_stats", lambda *a, **kw: stats)
    with pytest.raises(ValueError, match="unexpected season"):
        mlb_batter_projection(2025)


def test_projection_auto_history_all_empty_and_repeated_batter(monkeypatch):
    mod = importlib.import_module("sportsdataverse.mlb.mlb_batter_projection")
    stats = _observed_history().drop("age").filter(pl.col("season") == 2022)
    monkeypatch.setattr(mod, "mlb_expected_stats", lambda *a, **kw: stats.clear())
    with pytest.warns(UserWarning, match="2022, 2023, 2024"):
        empty = mlb_batter_projection(2025)
    assert empty.is_empty() and empty.columns == ["batter", "age", "proj_xwoba", "proj_pa"]
    monkeypatch.setattr(mod, "mlb_expected_stats", lambda *a, **kw: pl.concat([stats, stats.head(1)]))
    with pytest.raises(ValueError, match="repeated batter.*2022"):
        mlb_batter_projection(2025)


def test_repeated_player_season_keeps_annual_samples_distinct():
    history = _observed_history()
    repeated = pl.concat([history, history.head(1)])
    assert mlb_batter_projection(2025, history=repeated).equals(mlb_batter_projection(2025, history=history))
    conflicting = history.head(1).with_columns(history["pa"][1:2])
    with pytest.raises(ValueError, match="same batter and season"):
        mlb_batter_projection(2025, history=pl.concat([history, conflicting]))
