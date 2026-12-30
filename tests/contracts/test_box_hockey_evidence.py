"""Evidence on released hockey games and deliberately damaged copies."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.box_hockey_evidence import hockey
from tools.validation.checks.boxscore_parity_sources import nhl_box, pwhl_box

FIX = Path(__file__).parents[1] / "fixtures"
CONVENTION = "Check the one-goal shootout convention"


def _pwhl(game: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / "pwhl_player_impact/play_by_play_2025_slice.parquet").filter(game_id=game)


def _nhl() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nhl_live_pbp/released.parquet").filter(game_id=2012020100)


def test_nhl_shootout_excludes_markers_and_preserves_skater_credit():
    plays = _nhl()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    report = hockey(plays, team, nhl=True)
    assert report["side_goals"] == 2
    assert report["side_shootout_attempts"] == 3
    assert report["side_shootout_conversions"] == 2
    assert report["flags"] == [CONVENTION]
    assert CONVENTION not in hockey(plays, dict(team, team_id="EDM"), nhl=True)["flags"]
    assert CONVENTION not in hockey(plays, dict(team, official=4), nhl=True)["flags"]
    skater = hockey(plays, dict(team, player_id=8474053), nhl=True)
    assert skater["player_goals"] == 1
    assert CONVENTION not in skater["flags"]
    json.dumps(report, allow_nan=False)


def test_nhl_missing_period_and_invalid_scorer():
    plays = _nhl()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    damaged = plays.with_columns(
        period_type=pl.when(pl.col("event_player_1_id") == 8474053).then(None).otherwise("period_type")
    )
    report = hockey(damaged, team, nhl=True)
    assert report["game_goals_unknown_period"] >= 1
    assert CONVENTION not in report["flags"]
    missing = plays.with_columns(
        event_player_1_id=pl.when(pl.col("event_player_1_id") == 8474053).then(8474053.5).otherwise("event_player_1_id")
    )
    assert hockey(missing, team, nhl=True)["side_goals_without_scorer"] == 1


def test_pwhl_shootout_requires_both_sides_and_known_outcomes():
    plays = _pwhl(106)
    team = dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3)
    report = hockey(plays, team, nhl=False)
    assert report["side_goals"] == 3
    assert report["side_shootout_attempts"] == 5
    assert report["side_shootout_conversions"] == 1
    assert report["flags"] == [CONVENTION]
    partial = hockey(plays.drop("goal"), team, nhl=False)
    assert partial["game_unknown_shootout_outcomes"] == 10
    assert CONVENTION not in partial["flags"]
    one_side = plays.filter(~((pl.col("event") == "shootout") & (pl.col("team_id") == 5)))
    assert CONVENTION not in hockey(one_side, team, nhl=False)["flags"]


def test_pwhl_blocker_fallback_independent_and_conflicting_sides():
    game = _pwhl(105)
    blocks = game.filter((pl.col("event") == "blocked_shot") & (pl.col("player_two_id") == 2))
    example = dict(game_id=105, team_id=1, player_id=2, stat="blocked_shots")
    fallback = hockey(blocks, example, nhl=False)
    assert fallback["game_block_rows"] == fallback["side_credited_blocks"] == 3
    assert fallback["independent_shooting_sides"] == 0
    assert "No independent shooting side for this blocker" in fallback["flags"]

    shot = game.filter(event="shot").head(1).with_columns(player_id=pl.lit(2), team_id=pl.lit(6))
    independent = hockey(pl.concat([blocks, shot], how="vertical_relaxed"), example, nhl=False)
    assert independent["independent_shooting_sides"] == 1
    assert independent["side_credited_blocks"] == independent["unassigned_blocks"] == 0

    both = pl.concat([blocks, shot, shot.with_columns(team_id=pl.lit(1))], how="vertical_relaxed")
    conflict = hockey(both, example, nhl=False)
    assert conflict["independent_shooting_sides"] == 2
    assert conflict["unassigned_blocks"] == 3
    assert "Conflicting shooting sides for this blocker" in conflict["flags"]
    json.dumps(conflict, allow_nan=False)

    incomplete = both.with_columns(home_team_id=pl.lit(None))
    unresolved = hockey(incomplete, example, nhl=False)
    assert unresolved["independent_shooting_sides"] == 0
    assert unresolved["game_block_rows_invalid_matchup"] == unresolved["unassigned_blocks"] == 3


@pytest.mark.parametrize("missing", [True, False])
def test_pwhl_matchup_needed_for_shootout_signal_but_not_direct_credit(missing):
    game = _pwhl(106).with_columns(home_team_id=pl.lit(None) if missing else pl.col("away_team_id"))
    example = dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3)
    report = hockey(game, example, nhl=False)
    teams, _ = pwhl_box(game)
    assert report["side_goals"] == teams.filter(team_id=3)["goals"].item() == 3
    assert report["game_scoring_rows_invalid_matchup"] == 16
    assert CONVENTION not in report["flags"]


def test_nhl_block_counts_exclude_shootout_missing_period_and_non_block_reasons():
    event = (
        pl.read_parquet(FIX / "nhl_live_pbp/released.parquet")
        .filter((pl.col("event_type") == "BLOCKED_SHOT") & (pl.col("event_player_2_id") > 0))
        .drop_nulls(["event_team_abbr"])
        .head(1)
    )
    example = dict(
        game_id=event["game_id"].item(),
        team_id=event["event_team_abbr"].item(),
        player_id=int(event["event_player_2_id"].item()),
        stat="blocked_shots",
    )
    damaged = pl.concat([event] * 5).with_columns(
        period_type=pl.Series(["REGULAR", "REGULAR", "REGULAR", "SHOOTOUT", None]),
        reason=pl.Series(["blocked", None, "wide", "wide", "blocked"]),
    )
    report = hockey(damaged, example, nhl=True)
    _, players = nhl_box(damaged)
    assert report["side_raw_block_rows"] == 5
    assert report["side_excluded_period_rows"] == 2
    assert report["side_excluded_reason_rows"] == 1
    assert report["side_credited_blocks"] == players["blocked_shots"].sum() == 2


def test_hockey_requires_exact_game():
    with pytest.raises(ValueError, match="one matching hockey game"):
        hockey(pl.concat([_pwhl(105), _pwhl(106)]), {"game_id": 105}, nhl=False)


def test_missing_scorer_stays_in_team_total_but_not_skater_total():
    plays = _nhl()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    missing = plays.with_columns(event_player_1_id=pl.when(pl.col("event_idx") != 274).then("event_player_1_id"))
    report = hockey(missing, team, nhl=True)
    assert report["side_total"] == 2 and report["identified_skaters_total"] == 1
    assert "Team total differs from identified skaters" in report["flags"]
    assert CONVENTION not in report["flags"]
    result = hockey(plays, dict(team, player_id=8474053), nhl=True)
    assert result["player_total"] == result["player_goals"] == 1


def test_repeated_self_and_unknown_assist_slots_remain_visible():
    team = dict(game_id=2012020100, stat="assists", team_id="EDM", player_id=8471241)
    goal = _nhl().filter(event_idx=307)
    assert hockey(goal, team, nhl=True)["side_total"] == 2
    for column, field in (("event_player_1_id", "self_helpers"), ("event_player_2_id", "repeated_helpers")):
        damaged = goal.with_columns(event_player_3_id=pl.col(column))
        report = hockey(damaged, team, nhl=True)
        assert report[field] == report["side_total"] == report["player_total"] == 1
    unknown = goal.with_columns(event_player_2_id=pl.lit(8471241.5))
    report = hockey(unknown, team, nhl=True)
    assert report["invalid_helpers"] == report["second_helper_without_first"] == report["side_total"] == 1
    assert not report["player_present"] and report["player_total"] is None


def test_shot_rows_and_goal_treatment_differ_between_feeds():
    team = dict(game_id=2012020100, stat="shots_on_goal", team_id="SJS")
    plays = _nhl()
    report = hockey(plays, team, nhl=True)
    assert (report["shot_rows"], report["goals_counted_as_shots"], report["side_total"]) == (36, 2, 38)
    damaged = plays.with_columns(secondary_type=pl.when(pl.col("event_idx") != 274).then("secondary_type"))
    changed = hockey(damaged, team, nhl=True)
    assert changed["goals_without_shot_type"] == 1 and changed["side_total"] == 37
    pwhl = dict(game_id=106, stat="shots", team_id=3)
    other = hockey(_pwhl(106), pwhl, nhl=False)
    assert other["shot_rows"] == other["side_total"] == 45
    assert other["converted_shot_rows"] == other["separate_goal_rows"] == 3
    partial = hockey(_pwhl(106).drop("goal"), pwhl, nhl=False)
    assert partial["converted_shot_rows"] is None and partial["unknown_shot_outcomes"] == 45


def test_penalty_evidence_distinguishes_unknown_amount_bench_and_goalie():
    team = dict(game_id=2012020100, stat="pim", team_id="SJS")
    game = _nhl()
    report = hockey(game, team, nhl=True)
    assert report["penalty_rows"] == 3 and report["penalties_without_actor"] == 1
    assert report["side_total"] == report["known_minutes_subtotal"] == 4
    goalie = game.with_columns(
        event_player_1_id=pl.when(pl.col("event_idx") == 356).then("home_goalie_id").otherwise("event_player_1_id")
    )
    changed = hockey(goalie, team, nhl=True)
    assert changed["goalie_penalties_excluded"] == 1 and changed["side_total"] == 2
    damaged = game.with_columns(penalty_minutes=pl.when(pl.col("event_idx") != 356).then("penalty_minutes"))
    partial = hockey(damaged, dict(team, player_id=8467351), nhl=True)
    assert partial["side_total"] is partial["identified_skaters_total"] is partial["player_total"] is None
    assert partial["player_present"] and partial["known_minutes_subtotal"] == 2
    game106 = _pwhl(106)
    for team_id, count in ((3, 3), (5, 7)):
        pwhl = hockey(game106, dict(game_id=106, stat="penalty_minutes", team_id=team_id), nhl=False)
        assert pwhl["penalty_rows"] == count
        assert pwhl["side_total"] == pwhl["known_minutes_subtotal"] == 2 * count
    json.dumps(partial, allow_nan=False)


def test_shootout_hint_requires_consistent_matchup_and_distinct_scoring_indices():
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    game = _nhl()
    duplicate = game.vstack(game.filter(event_idx=656))
    report = hockey(duplicate, team, nhl=True)
    assert "Repeated or missing scoring event index" in report["flags"]
    assert CONVENTION not in report["flags"]
    changed = game.with_columns(away_abbr=pl.when(pl.col("event_idx") == 656).then("home_abbr").otherwise("away_abbr"))
    assert CONVENTION not in hockey(changed, team, nhl=True)["flags"]
    pwhl = _pwhl(106)
    missing = pwhl.filter(~((pl.col("event") == "shootout") & (pl.col("player_id") == 61)))
    result = hockey(missing, dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3), nhl=False)
    assert "Incomplete shootout attempt coverage" in result["flags"]
    assert CONVENTION not in result["flags"]


def test_missing_last_attempt_keeps_shootout_unresolved():
    game = _pwhl(106)
    last = game.with_row_index().filter((pl.col("event") == "shootout") & (pl.col("team_id") == 5))["index"][-1]
    partial = game.with_row_index().filter(pl.col("index") != last).drop("index")
    result = hockey(partial, dict(game_id=106, stat="goals", team_id=3, official=4, rebuilt=3), nhl=False)
    assert "Incomplete shootout attempt coverage" in result["flags"]
    assert CONVENTION not in result["flags"]


def test_unavailable_credit_details_do_not_erase_goal_evidence():
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    result = hockey(_nhl().drop("secondary_type"), team, nhl=True)
    assert result["side_goals"] == 2
    assert "Skater reconciliation unavailable" in result["flags"]
    assert CONVENTION not in result["flags"]


def test_game_wide_indices_and_shootout_identity_precede_the_convention_hint():
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    game = _nhl()
    collision = game.with_columns(event_idx=pl.col("event_idx").replace(658, 656))
    assert "Repeated or missing scoring event index" in hockey(collision, team, nhl=True)["flags"]
    unnamed = game.with_columns(event_player_1_id=pl.when(pl.col("event_idx") != 653).then("event_player_1_id"))
    report = hockey(unnamed, team, nhl=True)
    assert report["shootout_missing_shooters"] == 1 and CONVENTION not in report["flags"]
    wrong = game.with_columns(event_player_1_id=pl.col("event_player_1_id").replace(8474040, 8470794))
    report = hockey(wrong, team, nhl=True)
    assert report["shootout_conflicting_shooters"] == 1 and CONVENTION not in report["flags"]


def test_shootout_requires_tied_game_and_deciding_attempts():
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    game = _nhl()
    extra_time = game.with_columns(
        period_type=pl.when(pl.col("event_idx") == 274).then(pl.lit("OVERTIME")).otherwise("period_type")
    )
    report = hockey(extra_time, team, nhl=True)
    assert "Shootout alongside an overtime goal" in report["flags"] and CONVENTION not in report["flags"]
    untied = game.filter(pl.col("event_idx") != 307)
    assert "Unequal goal counts entering shootout" in hockey(untied, team, nhl=True)["flags"]
    tied = _pwhl(106).with_columns(goal=pl.when(pl.col("event") == "shootout").then(False).otherwise("goal"))
    report = hockey(tied, dict(game_id=106, team_id=3, stat="goals"), nhl=False)
    assert "No deciding shootout margin" in report["flags"]
    assert report["shootout_conflicting_shooters"] == 0


def test_converted_shots_need_the_same_clock_and_scorer():
    game = _pwhl(106)
    example = dict(game_id=106, stat="shots", team_id=3)

    def pairs(frame):
        return hockey(frame, example, nhl=False)

    assert pairs(game)["paired_conversions"] == 3
    select = (pl.col("event") == "goal") & (pl.col("player_id") == 114)
    for field, new in [("time_of_period", "5:36"), ("player_id", 32), ("period_of_game", "3")]:
        result = pairs(game.with_columns(pl.when(select).then(pl.lit(new)).otherwise(pl.col(field)).alias(field)))
        assert result["paired_conversions"] == 2
        assert result["unmatched_conversions"] == result["unmatched_goals"] == 1
    duplicate = pairs(pl.concat([game, game.filter(select)]))
    assert duplicate["repeated_conversion_keys"] == 1 and duplicate["paired_conversions"] == 2
    partial = pairs(game.with_columns(time_of_period=pl.when(select).then(None).otherwise("time_of_period")))
    assert partial["unidentified_scoring_rows"] == 1


@pytest.mark.parametrize(
    ("slot", "replacement", "issue"),
    [
        ("plus_player_one_id", 0, "invalid_skater"),
        ("plus_player_one_id", 15, "repeated_plus"),
        ("minus_player_one_id", 67, "repeated_minus"),
        ("minus_player_one_id", 12, "both_sides"),
        ("plus_player_five_id", None, "scorer_not_listed"),
        ("minus_player_five_id", None, "missing_columns"),
    ],
)
def test_goal_lineups_preserve_credit_and_allow_short_handed_units(slot, replacement, issue):
    game = _pwhl(105)
    example = dict(game_id=105, team_id=1, stat="goals")
    baseline = hockey(game, example, nhl=False)
    assert not baseline["on_ice_issues"]
    assert baseline["goals_with_identified_lineups"] == baseline["side_goals"] > 0
    if issue == "missing_columns":
        changed = game.drop(slot)
    else:
        selected = (pl.col("event") == "goal") & (pl.col("player_id") == 13)
        changed = game.with_columns(pl.when(selected).then(pl.lit(replacement)).otherwise(pl.col(slot)).alias(slot))
    report = hockey(changed, example, nhl=False)
    assert report["on_ice_issues"][issue] > 0
    assert report["side_total"] == baseline["side_total"]
    assert "Review PWHL on-ice goal lineups" in report["flags"]


@pytest.mark.parametrize(
    ("key", "value", "issue"),
    [
        ("event_team_type", "away", "scoring_side"),
        ("home_score", 1, "home_mismatch"),
        ("away_score", 1, "away_mismatch"),
        ("home_score", None, "home_unverified"),
        ("away_score", -1, "away_unverified"),
    ],
)
def test_nhl_goal_scoreboard_is_independent_of_shootout_result(key, value, issue):
    plays = _nhl().reverse()
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    clean = hockey(plays, team, nhl=True)["nhl_score_path"]
    assert clean["goals"] == {"home": 2, "away": 2} and not clean["issues"]
    damaged = plays.with_columns(
        pl.when(pl.col("event_idx") == 281).then(pl.lit(value)).otherwise(pl.col(key)).alias(key)
    )
    result = hockey(damaged, team, nhl=True)
    assert result["nhl_score_path"]["issues"] == {issue: 1}
    assert result["nhl_score_path"]["event_idx_sample"] == [281]
    assert CONVENTION not in result["flags"]


@pytest.mark.parametrize(
    ("field", "damage", "issue"),
    [
        ("time_of_period", "20:01", "elapsed"),
        ("time_of_period", "18:60", "elapsed"),
        ("clock", None, "remaining"),
        ("clock", "1:39", "complement"),
        ("minute_start", 17, "minute_start"),
        ("second_start", 21, "second_start"),
        ("sec_from_start", 1102, "sec_from_start"),
    ],
)
def test_pwhl_regulation_clock_preserves_other_goals(field, damage, issue):
    plays = _pwhl(105)
    example = dict(game_id=105, team_id=6, stat="goals")
    clean = hockey(plays, example, nhl=False)["pwhl_goal_clocks"]
    assert clean["regulation_goals_checked"] == 3 and not clean["issues"]
    target = (pl.col("event") == "goal") & (pl.col("time_of_period") == "18:22")
    damaged = plays.with_columns(pl.when(target).then(pl.lit(damage)).otherwise(field).alias(field))
    report = hockey(damaged, example, nhl=False)
    clock = report["pwhl_goal_clocks"]
    assert report["side_goals"] == 3
    assert clock["issues"] == {issue: 1} and clock["side_goal_ordinal_sample"] == [2]


@pytest.mark.parametrize(
    ("key", "value", "issue"),
    [
        ("period_time", "12:71", "incomplete_clock"),
        ("period_time_remaining", "11:48", "complement"),
        ("period_seconds", 490, "period_seconds"),
        ("game_seconds_remaining", None, "game_seconds_remaining"),
        ("period", 4, "period"),
        ("period_time", "07:30", "clock_reversal"),
    ],
)
def test_nhl_regulation_clocks_exclude_shootouts(key, value, issue):
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    plays = _nhl()
    assert hockey(plays, team, nhl=True)["nhl_goal_clocks"] == {"checked": 4, "issues": {}, "event_index_sample": []}
    damaged = plays.with_columns(
        pl.when(pl.col("event_idx") == 281).then(pl.lit(value)).otherwise(pl.col(key)).alias(key)
    )
    result = hockey(damaged.reverse(), team, nhl=True)["nhl_goal_clocks"]
    assert result["issues"][issue] == 1 and result["event_index_sample"] == [281]


@pytest.mark.parametrize(
    ("field", "value", "issue"),
    [
        ("sec_from_start", 181, "sec_from_start"),
        ("x_coord_original", 0, "x_coord_original"),
        ("strength_state", "5v5", "strength_state"),
        ("on_ice_away", "6,12,15", "on_ice_away"),
        ("on_ice_home", None, "unverified_on_ice_home"),
    ],
)
def test_pwhl_conversions_compare_context_only_after_unique_key_match(field, value, issue):
    game = _pwhl(105)

    def context(frame):
        return hockey(frame, dict(game_id=105, stat="shots", team_id=1), nhl=False)

    assert not context(game)["pair_context_issues"]
    select = (pl.col("event") == "goal") & (pl.col("player_id") == 13)
    damaged = game.with_columns(pl.when(select).then(pl.lit(value)).otherwise(pl.col(field)).alias(field))
    result = context(damaged)
    assert result["pair_context_issues"] == {issue: 1}
    assert result["pair_context_sample"][0]["clock"] == "3:00"
    assert not context(pl.concat([damaged, game.filter(select)]))["pair_context_issues"]


@pytest.mark.parametrize(
    ("key", "bad", "issue"),
    [
        ("home_on_2_id", 8467351, "home_invalid_or_repeated"),
        ("home_on_1_id", 8460496, "both_sides"),
        ("home_skaters", 4, "home_skater_count"),
        ("home_goalie_in", 0, "home_goalie_status"),
        ("home_goalie_id", 8467351, "home_goalie_conflict"),
        ("event_team_type", "away", "scoring_side"),
        ("home_on_5_id", None, "scorer_not_listed"),
    ],
)
def test_nhl_lineups_check_only_credited_goals(key, bad, issue):
    team = dict(game_id=2012020100, stat="goals", team_id="SJS", official=3, rebuilt=2)
    plays = _nhl()
    assert hockey(plays, team, nhl=True)["nhl_lineups"] == dict(goals=4, issues={}, sample=[])
    damaged = plays.with_columns(
        pl.when(pl.col("event_idx") == 274).then(pl.lit(bad)).otherwise(pl.col(key)).alias(key)
    )
    report = hockey(damaged, team, nhl=True)
    assert report["nhl_lineups"]["issues"][issue] == 1
    assert report["nhl_lineups"]["sample"][0]["event_idx"] == 274
    assert report["side_goals"] == 2 and CONVENTION not in report["flags"]
