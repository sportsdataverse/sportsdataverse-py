"""Real #626, current and 2026 captures, with independent team checks."""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_overtime_cohorts import _check_independence, compare, opening_snaps, release_delta

FIXTURE = Path(__file__).parents[1] / "cfb/fixtures/wp_overtime"


def test_original_and_current_openings_reconcile_by_game_and_period():
    report = compare(FIXTURE)
    old, new = report["original"], report["current"]
    assert (old["starts"], old["wins"], old["games"]) == (38, 29, 36)
    assert old["predicted"] == pytest.approx(0.882922872)
    assert (new["all"]["starts"], new["all"]["wins"], new["all"]["games"]) == (41, 31, 39)
    assert new["all"]["gap_ci95"] == pytest.approx([-0.017235756, 0.235625059])
    assert report["shared_starts"] == 37
    assert len(report["renumbered_or_changed"]) == 4
    assert [r["game_id"] for r in report["original_only"]] == [401404065]
    assert [r["game_id"] for r in report["current_only"]] == [401525831, 401525905, 401634106, 401643724]
    assert [new[k]["starts"] for k in ("ordinary", "forced_try", "shootout_period")] == [36, 3, 2]
    assert [new[k]["starts"] for k in ("inside_25", "at_25", "beyond_25")] == [17, 23, 1]
    assert new["beyond_25"]["gap_ci95"] is None


def test_2026_evaluation_uses_only_separate_games_and_no_unobserved_periods():
    original = pl.read_parquet(FIXTURE / "overtime_2022_2025.parquet")
    holdout = pl.read_parquet(FIXTURE / "overtime_2026.parquet")
    assert holdout["season"].unique().to_list() == [2026]
    assert set(holdout["game_id"]).isdisjoint(original["game_id"])
    assert holdout["start.pos_team.id"].null_count() == 0
    assert holdout.height == 471 and holdout["game_id"].n_unique() == 38
    stats = compare(FIXTURE)["season_holdout_2026"]
    assert stats["all"]["starts"] == 6 and stats["all"]["wins"] == 5
    assert stats["first_team_scored_but_tied"]["starts"] == 1
    assert stats["forced_try"] == stats["shootout_period"] == {"starts": 0, "games": 0}
    with pytest.raises(ValueError, match="duplicate snap"):
        opening_snaps(pl.concat([holdout, holdout.head(1)]))


def test_excluded_2022_start_was_already_trailing():
    (row,) = compare(FIXTURE)["original_only_review"]
    assert (row["game_id"], row["period"]) == (401404065, 5)
    assert (row["first_second_snap"], row["opening_margin"]) == (168, -7)
    assert (row["game_play_number"], row["margin_at_old_number"]) == (173, -13)


def test_only_previously_unseen_games_expand_the_holdout():
    plays = pl.read_parquet(FIXTURE / "overtime_2026.parquet")
    fixed = release_delta(plays, plays.reverse())
    assert fixed["new_games"] == fixed["new_starts"] == []
    assert fixed["new_calibration"]["all"] == {"starts": 0, "games": 0}
    observed = opening_snaps(plays)
    game = observed["game_id"][0]
    earlier = plays.filter(pl.col("game_id") != game)
    update = release_delta(earlier, plays)
    assert update["new_games"] == [game]
    assert update["new_games_without_tied_starts"] == []
    (opening,) = update["new_starts"]
    assert opening["game_id"] == game and opening["period"] == 5
    assert opening["ot_second"] and opening["pos_score_diff_start"] == 0
    assert opening["start.yardsToEndzone"] == 25
    assert update["new_calibration"]["all"]["gap_ci95"] is None
    assert update["complete_calibration"] == fixed["complete_calibration"]
    for truncated in (earlier, plays.slice(1)):
        with pytest.raises(ValueError, match="missing or revised"):
            release_delta(plays, truncated)


def test_new_game_without_a_tied_second_possession_does_not_expand_calibration():
    plays = pl.read_parquet(FIXTURE / "overtime_2026.parquet")
    game = min(set(plays["game_id"]).difference(opening_snaps(plays)["game_id"]))
    update = release_delta(plays.filter(pl.col("game_id") != game), plays)
    assert update["new_games"] == update["new_games_without_tied_starts"] == [game]
    assert update["new_starts"] == []
    assert update["new_calibration"]["all"] == {"starts": 0, "games": 0}


def test_either_calibration_vintage_disqualifies_even_one_overlapping_game():
    original = pl.read_csv(FIXTURE / "opening_626.csv")
    current = pl.read_parquet(FIXTURE / "overtime_2022_2025.parquet")
    for earlier in (original, current):
        with pytest.raises(ValueError, match=str(earlier["game_id"][0])):
            _check_independence(earlier.head(1), current, original)


def test_reliability_bins_preserve_period_counts_and_holdout_exclusions():
    report = compare(FIXTURE)
    for sample in ("current", "season_holdout_2026"):
        stats = report[sample]
        for rule, bins in stats["reliability_by_decile"].items():
            assert sum(group["starts"] for group in bins.values()) == stats[rule]["starts"]
            for decile, group in bins.items():
                assert int(decile) / 10 <= group["predicted"] <= (int(decile) + 1) / 10
    assert report["season_holdout_2026"]["reliability_by_decile"]["shootout_period"] == {}
    old = pl.read_csv(FIXTURE / "opening_626.csv")
    with pytest.raises(ValueError, match="overlaps"):
        _check_independence(old.head(1).with_columns(pl.col("game_id").cast(pl.String)), old)
