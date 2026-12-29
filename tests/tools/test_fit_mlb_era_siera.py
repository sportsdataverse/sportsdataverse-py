"""``tools/models/mlb_pitching/fit_era_siera.py`` on its committed 2015-2026 tables (real captures, offline)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mlb.mlb_pitch_era import siera_like
from sportsdataverse.mlb.mlb_pitching_constants import LEAGUE_BASELINES, SIERA_COEF_FITTED, rmse
from tools.models.mlb_pitching import fit_era_siera as fit

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_pitching"


@pytest.fixture(scope="module")
def pitchers() -> pl.DataFrame:
    return pl.read_parquet(fit.TABLES / "pitcher_seasons.parquet")


@pytest.fixture(scope="module")
def league() -> pl.DataFrame:
    return pl.read_parquet(fit.TABLES / "league_seasons.parquet")


def test_era_equals_savants(pitchers):
    savant = pl.read_parquet(FIXTURES / "savant_expected_stats_2024.parquet").select("pitcher", savant_era="era")
    both = fit.with_rates(pitchers.filter(pl.col("season") == 2024)).join(savant, on="pitcher", how="inner")
    assert both.height == savant.height == 366
    assert (both["era"] - both["savant_era"]).abs().max() < 0.0056  # Savant rounds to two decimals


def test_the_baselines_beside_the_shipped_ones(pitchers, league):
    fitted = {row["season"]: row for row in fit.baselines(pitchers, league).iter_rows(named=True)}
    assert sorted(fitted) == list(fit.SEASONS)
    got = {s: [round(fitted[s][c], 3) for c in ("league_era", "league_woba", "woba_scale", "pa_per_9")] for s in fitted}
    assert got[2024] == [4.079, 0.313, 1.208, 38.084]
    for season, shipped in LEAGUE_BASELINES.items():
        assert fitted[season]["league_era"] == pytest.approx(shipped.league_era, abs=0.08)
        assert fitted[season]["league_woba"] == pytest.approx(shipped.league_woba, abs=0.008)


def test_pairs_join_a_season_to_the_next_one(pitchers):
    pairs = fit.season_pairs(pitchers)
    assert pairs.select("pitcher", "season").is_unique().all()
    row = pairs.row(0, named=True)
    after = fit.with_rates(pitchers).filter(pitcher=row["pitcher"], season=row["season"] + 1)
    assert after["era"].item() == row["next_era"] and after["batters_faced"].item() >= fit.MIN_BF
    assert pairs["season"].max() == 2025


def test_the_fit_and_what_it_scores(pitchers):
    pairs = fit.season_pairs(pitchers)
    train, held_out = fit.split(pairs)
    assert (train["season"].max(), held_out["season"].min()) == (2022, 2023)  # targets end in 2023, start in 2024
    assert (train.height, held_out.height) == (1584, 679)
    coef = fit.fit_siera(train)
    assert coef.round(4).tolist() == SIERA_COEF_FITTED
    assert all(b.siera_coef == SIERA_COEF_FITTED for b in LEAGUE_BASELINES.values())
    actual = held_out["next_era"].to_numpy()
    shipped, seeds = (fit.design(held_out) @ np.array(c) for c in (SIERA_COEF_FITTED, fit.SEEDS))
    average = train["next_era"].mean()
    assert round(rmse(shipped, actual), 3) == 1.071  # the numbers siera_like's docstring gives
    assert round(rmse(np.full(held_out.height, average), actual), 3) == 1.156
    assert (round(rmse(seeds, actual), 3), round(float((seeds - actual).mean()), 2)) == (1.391, -0.86)


def test_a_missing_ground_ball_rate_reads_low(pitchers):
    regulars = fit.with_rates(pitchers.filter(pl.col("batters_faced") >= fit.MIN_BF))
    without = regulars.with_columns(gb_pct=pl.lit(0.0))
    gap = (fit.design(without) - fit.design(regulars)) @ np.array(SIERA_COEF_FITTED)
    assert round(float(gap.mean()), 1) == -1.2  # siera_like scores a missing rate as 0 and says so


def test_the_design_is_the_form_siera_like_scores():
    pitches = pl.read_parquet(FIXTURES / "pitcher_season_pitches_2023_sample.parquet")
    scored = siera_like(pitches, 2023).sort("pitcher")
    assert scored.height == 5
    ours = fit.design(scored) @ np.array(LEAGUE_BASELINES[2023].siera_coef)
    assert ours == pytest.approx(scored["siera_like"].to_numpy())


def test_a_season_table_from_pitches_matches_the_committed_one(pitchers):
    # Outcomes and rosters are final, so five pitchers' 2023 seasons captured in July equal the release's counts.
    pitches = pl.read_parquet(FIXTURES / "pitcher_season_pitches_2023_sample.parquet")
    counts = fit.pitcher_season(pitches, 2023).sort("pitcher")
    kept = pitchers.filter(pl.col("season") == 2023, pl.col("pitcher").is_in(counts["pitcher"].to_list()))
    assert counts.height == 5 and counts.equals(kept.sort("pitcher").select(counts.columns))


def test_the_league_row_from_one_day_of_pitches():
    pitches = pl.read_parquet(FIXTURES / "pitches_2024-06-15.parquet")
    worth: dict[tuple[int, int], float] = {}
    outcome: dict[tuple[int, int], float] = {}
    expected, errors = [], 0
    for row in pitches.iter_rows(named=True):
        key = (row["game_pk"], row["at_bat_number"])
        worth[key] = worth.get(key, 0.0) + (row["delta_run_exp"] or 0.0)
        if row["estimated_woba_using_speedangle"] is not None:
            expected.append(row["estimated_woba_using_speedangle"])
        if row["events"] and row["woba_denom"] == 1:
            on_error = row["events"] in ("field_error", "fielders_choice")
            errors += on_error
            outcome[key] = 0.0 if on_error else row["woba_value"]
    x, y = np.array(list(outcome.values())), np.array([worth[key] for key in outcome])
    got = fit.league_season(pitches, 2024).row(0, named=True)
    assert errors > 0 and got["woba_pa"] == len(x) > 1000
    assert got["league_woba"] == pytest.approx(x.mean())
    assert got["runs_per_woba"] == pytest.approx(np.polyfit(x, y, 1)[0])
    assert got["league_x_woba"] == pytest.approx(np.mean(expected))


def test_earned_runs_counts_regular_season_lines_once():
    # Jacob deGrom's 2024 totals, with lines that must not be added to them.
    lines = pl.DataFrame(
        {
            "id": ["degrj001"] * 3,
            "gametype": ["regular", "worldseries", "regular"],
            "stattype": ["value", "value", "official"],
            "p_ipouts": [32, 9, 32],
            "p_er": [2, 1, 2],
            "p_bfp": [44, 12, 44],
        }
    )
    register = pl.DataFrame({"key_retro": ["degrj001"], "key_mlbam": [594798]})
    assert fit.earned_runs(lines, register, 2024).rows() == [(594798, 32, 2, 44)]
    with pytest.raises(ValueError, match="degrj001"):
        fit.earned_runs(lines, register.clear(), 2024)


def test_the_bootstrap_draws_whole_pitchers(pitchers):
    pairs = fit.season_pairs(pitchers)
    ids = pairs["pitcher"].to_numpy()
    size = pairs.group_by("pitcher").len()
    seasons = dict(zip(size["pitcher"].to_list(), size["len"].to_list()))
    draws: list[np.ndarray] = []
    fit.resampled(pairs, lambda rows: draws.append(rows) or 0.0, n=3)
    assert len(draws) == 3 and not np.array_equal(draws[0], draws[1])
    for rows in draws:
        drawn, times = np.unique(ids[rows], return_counts=True)
        assert len(drawn) < size.height  # some pitchers are left out
        assert all(count % seasons[p] == 0 for p, count in zip(drawn.tolist(), times.tolist()))


def test_the_report_gives_the_numbers_the_docs_quote(capsys):
    assert fit.main(["report"]) == 0
    out = capsys.readouterr().out
    for line in (
        "2021: league_era 4.27 (4.26), league_woba 0.319 (0.312), woba_scale 1.19 (1.25), pa_per_9 38.4 (38.0)",
        "2024: league_era 4.08 (4.15), league_woba 0.313 (0.310), woba_scale 1.21 (1.25), pa_per_9 38.1 (38.0)",
        "expected wOBA 0.320; x_era at the league average +0.07",
        "expected wOBA 0.316; x_era at the league average +0.24",
        "siera_coef, 1584 pairs into 2016-2023",
        "k_pct         -10.5617 (SE 2.7",
        "bb_pct          0.9660 (SE 1.13)",
        "next-season ERA, 679 pairs into 2024-2026",
        "refit     RMSE 1.071, mean error +0.14",
        "shipped   RMSE 1.071, mean error +0.14",
        "seeds     RMSE 1.391, mean error -0.86",
        "last ERA  RMSE 1.428, mean error -0.02",
        "average   RMSE 1.156, mean error +0.14",
        "refit minus seeds: -0.320 RMSE (95% -0.3",
        "refit minus average: -0.085 RMSE (95% -0.118 to -0.051)",
    ):
        assert line in out, line


def test_scalar_and_vector_statistics_draw_the_same_pitcher_seasons(pitchers):
    train, _ = fit.split(fit.season_pairs(pitchers))
    terms = fit.design(train)
    assert terms.shape == (train.height, len(fit.TERMS)) and terms.dtype == np.float64
    vectors = fit.resampled(train, lambda rows: terms[rows].mean(axis=0), n=5)
    rates = fit.resampled(train, lambda rows: float(terms[rows, 1].mean()), n=5)
    assert vectors.shape == (5, len(fit.TERMS)) and rates.shape == (5,)
    assert vectors.dtype == rates.dtype == np.float64
    np.testing.assert_allclose(vectors[:, 1], rates, rtol=1e-12)
