"""Pitcher-side references independent of the legacy sign regression checks."""

import polars as pl
import pytest

from tools.models.mlb_pitching.pitcher_reference import FIX, audit, report


def test_real_pitches_show_batting_orientation():
    raw = pl.read_parquet(FIX / "pitcher_holdout_season_2024.parquet")
    for game, pa, pitch, event, delta in (
        (744810, 19, 5, "home_run", 1.679),
        (744798, 11, 3, "strikeout", -0.163),
        (744798, 1, 7, "walk", 0.371),
    ):
        row = raw.filter(game_pk=game, at_bat_number=pa, pitch_number=pitch)
        assert row.select("pitcher", "events", "delta_run_exp").row(0) == (663623, event, delta)


def test_incumbent_signed_rank_decisions():
    result = audit()
    assert result["passed"] is False
    for year, n, stuff, command in [
        (2024, 42, -0.22113207, -0.06024977),
        (2025, 495, 0.02665573, 0.07224361),
        (2026, 514, 0.03439426, 0.17072996),
    ]:
        year_result = result["years"][year]
        assert year_result["batting_rho"] < -0.98
        for name, value, floor in (("mlb_stuff_plus", stuff, 0.20), ("mlb_command_plus", command, 0.04)):
            row = year_result["models"][name]
            assert row["arsenals"] == n
            groups = row["pitch_groups"]
            assert sum(group["pitchers"] for group in groups) == n
            assert len({group["pitch_type"] for group in groups}) == len(groups)
            assert all(group["event_pitches"] >= group["pitchers"] * 10 for group in groups)
            assert all(group["scored_pitches"] >= group["pitchers"] * 10 for group in groups)
            assert row["rho"] == pytest.approx(value, abs=1e-7)
            gaps = row["largest_gaps"]
            assert len({(g["pitcher"], g["pitch_type"]) for g in gaps}) == 5
            assert [g["gap"] for g in gaps] == sorted(
                (abs(g["plus_rank"] - g["pitcher_rank"]) for g in gaps), reverse=True
            )
            counts = row["denominators"]
            assert counts["all"]["arsenals"] == n
            assert counts["all"]["savant_rho"] == row["rho"]
            assert counts["savant_vs_statcast"] == {2024: 0, 2025: 9, 2026: 36}[year]
            if year == 2024:
                leader = gaps[0]
                pitches = 503 if name == "mlb_stuff_plus" else 462
                assert leader["pitch_type"] == "CU"
                assert leader["pitches"] == leader["count"] == leader[name + "_n"] == pitches
                assert leader["pitcher_rank"] == leader["event_rank"]
                assert counts["equal_counts"]["savant_rho"] < 0
                assert counts["equal_counts"]["event_prevention_rho"] < 0
            assert row["floor"] == floor
            assert row["passes"] is (value >= floor)


def test_reference_rejects_a_reversed_or_repeated_arsenal():
    rows = pl.read_parquet(FIX / "incumbent_arsenals_2026.parquet")
    with pytest.raises(ValueError, match="does not oppose"):
        report(rows.with_columns(-pl.col("run_value_per_100")))
    with pytest.raises(ValueError, match="duplicate"):
        report(pl.concat([rows, rows.head(1)]))
    with pytest.raises(ValueError, match="Too few"):
        report(rows.head(19))


def test_pitcher_and_event_ranks_have_opposite_directions():
    from scipy.stats import rankdata
    from tools.models.mlb_pitching.pitcher_reference import largest_rank_gaps

    name = "mlb_stuff_plus"
    rows = pl.read_parquet(FIX / "incumbent_arsenals_2026.parquet").drop_nulls(name)
    gaps = largest_rank_gaps(rows.reverse(), name)
    pitcher = rankdata(-rows["run_value_per_100"].to_numpy())
    event = rankdata(rows["batting"].to_numpy())
    model = rankdata(-rows[name].to_numpy())
    position = abs(pitcher - model).argmax()
    top = gaps[0]
    assert top["gap"] == abs(pitcher[position] - model[position])
    index = rows.select("pitcher", "pitch_type").rows().index((top["pitcher"], top["pitch_type"]))
    assert (top["pitcher_rank"], top["event_rank"], top["plus_rank"]) == (pitcher[index], event[index], model[index])


@pytest.mark.parametrize("year, matched", [(2025, 384), (2026, 348)])
def test_stuff_rank_still_misses_with_equal_denominators(year, matched):
    from scipy.stats import spearmanr
    from tools.models.mlb_pitching.pitcher_reference import denominator_review

    keys = ["pitcher", "pitch_type"]
    board = pl.read_parquet(FIX / f"savant_pitch_arsenal_stats_{year}.parquet")
    rows = pl.read_parquet(FIX / f"incumbent_arsenals_{year}.parquet").join(board.select(*keys, "pitches"), on=keys)
    review = denominator_review(rows.reverse(), "mlb_stuff_plus")
    balanced = rows.filter(pl.col("pitches") == pl.col("count"), pl.col("pitches") == pl.col("mlb_stuff_plus_n"))
    assert review["equal_counts"]["arsenals"] == balanced.height == matched
    for label, target in (
        ("savant_rho", balanced["run_value_per_100"]),
        ("event_prevention_rho", -balanced["batting"]),
    ):
        rho = spearmanr(balanced["mlb_stuff_plus"], target).statistic
        assert review["equal_counts"][label] == pytest.approx(rho)
        assert rho < 0.20
