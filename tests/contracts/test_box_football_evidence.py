"""NFL credit trace on three stamped release plays, with targeted damage to the same rows."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.box_football_evidence import football
from tools.validation.checks.boxscore_parity_sources import espn_nfl_box

CAPTURE = Path(__file__).parents[1] / "fixtures/tag_release_loaders/espn_nfl_pbp/play_by_play_2026.parquet"
RECEIVER = {"game_id": 401872656, "team_id": 26, "player_id": 4430878, "stat": "rec_yards"}


@pytest.fixture
def plays():
    return pl.read_parquet(CAPTURE)


@pytest.mark.parametrize(
    ("stat", "player", "amount", "play_id"),
    [
        ("rec_yards", 4430878, 13, 40187265686),
        ("receptions", 4430878, 1, 40187265686),
        ("pass_yards", 3912547, 13, 40187265686),
        ("rush_yards", 4685512, 13, 40187265664),
    ],
)
def test_credited_amount_matches_the_same_player_in_the_weekly_box(plays, stat, player, amount, play_id):
    evidence = football(plays, dict(RECEIVER, stat=stat, player_id=player))
    _, box = espn_nfl_box(plays)
    assert evidence["counted"]["total"] == box.filter(player_id=player)[stat].item() == amount
    assert evidence["counted"]["sample"] == [{"play_id": play_id, "amount": amount}]
    assert evidence["flags"] == []
    assert evidence["credit_context"]["supported_subtotal"] == amount
    assert evidence["credit_context"]["unverified_rows"] == 0


def test_nullified_and_unknown_penalty_status_remain_distinct(plays):
    excluded = football(plays.with_columns(penalty_no_play=pl.lit(True)), RECEIVER)
    assert excluded["counted"]["total"] is None
    assert excluded["nullified"]["total"] == 13
    unknown = football(plays.drop("penalty_no_play"), RECEIVER)
    assert unknown["counted"]["total"] == 13
    assert unknown["unknown_penalty_rows"] == 1
    assert unknown["credit_context"]["supported_subtotal"] is None
    assert unknown["nullified"]["rows"] == 0


@pytest.mark.parametrize("bad", [None, 0, 4430878.5, True])
def test_no_player_can_claim_unassigned_or_other_side_credits(plays, bad):
    absent = plays.with_columns(receiver_player_id=pl.lit(bad))
    opponent = plays.with_columns(pl.lit(2).alias("start.pos_team.id"))
    earlier = plays.with_columns(game_id=pl.col("game_id") - 1)
    missing = football(absent, RECEIVER)
    assert missing["unassigned_team"]["total"] == 13 and missing["counted"]["rows"] == 0
    evidence = football(pl.concat([plays, opponent, earlier], how="vertical_relaxed"), RECEIVER)
    assert evidence["other_side_rows"] == 1
    assert evidence["counted"]["rows"] == 1


def test_missing_yards_never_become_a_verified_zero_or_partial_sum(plays):
    completion = plays.filter(pl.col("completion"))
    gain = completion.with_columns(yds_receiving=pl.lit(-3.0))
    missing = completion.with_columns(yds_receiving=pl.lit(float("nan")))
    damaged = pl.concat([gain, missing])
    evidence = football(damaged, RECEIVER)
    assert evidence["counted"]["known_subtotal"] == -3
    assert evidence["counted"]["unknown_amounts"] == 1 and evidence["counted"]["total"] is None
    assert football(damaged, dict(RECEIVER, stat="receptions"))["counted"]["total"] == 2
    json.dumps(evidence, allow_nan=False)


def test_play_identity_warnings_and_sample_bound(plays):
    evidence = football(pl.concat([plays] * 7), RECEIVER)
    assert evidence["repeated_play_id_rows"] == 7
    assert evidence["credit_context"]["unverified_rows"] == 7
    assert evidence["credit_context"]["supported_subtotal"] is None
    assert len(evidence["counted"]["sample"]) == 5
    unknown = football(plays.drop("id"), RECEIVER)
    assert unknown["missing_play_id_rows"] == 1 and unknown["counted"]["total"] == 13
    missing = football(plays.with_columns(completion=pl.lit(None, dtype=pl.Boolean)), RECEIVER)
    assert missing["unknown_flag_rows"] == 1 and missing["counted"]["rows"] == 0
    assert football(plays.drop("completion"), RECEIVER)["flags"]
    assert football(plays.clear(), RECEIVER)["flags"]
    with pytest.raises(ValueError):
        football(plays, dict(RECEIVER, player_id=True))


@pytest.mark.parametrize(
    ("field", "key"),
    [("game_id", "game_id"), ("start.pos_team.id", "team_id"), ("receiver_player_id", "player_id")],
)
def test_padded_string_keys_do_not_merge_distinct_credits(plays, field, key):
    raw = str(RECEIVER[key])
    completion = plays.filter(pl.col("completion"))
    ordinary = completion.with_columns(pl.lit(raw).alias(field))
    padded = completion.with_columns(pl.lit("0" + raw).alias(field), pl.lit(-2).alias("yds_receiving"))
    mixed = pl.concat([ordinary, padded], how="vertical_relaxed")
    for value, amount in [(raw, 13), ("0" + raw, -2)]:
        evidence = football(mixed, {**RECEIVER, key: value})
        assert evidence["counted"]["total"] == amount
        assert evidence["counted"]["rows"] == 1


def test_shared_play_id_is_checked_across_the_game(plays):
    credit = plays.filter(pl.col("completion")).with_columns(id=pl.lit("40187265686"))
    unrelated = credit.with_columns(completion=pl.lit(False))
    evidence = football(pl.concat([credit, unrelated]), RECEIVER)
    assert evidence["repeated_play_id_rows"] == 1
    assert evidence["flags"] == ["Player credit shares a play ID with another row"]
    distinct = unrelated.with_columns(id=pl.lit("040187265686"))
    assert football(pl.concat([credit, distinct]), RECEIVER)["repeated_play_id_rows"] == 0


@pytest.mark.parametrize(
    ("column", "value", "issue"),
    [
        ("start.def_pos_team.id", 26, "conflicting_matchup"),
        ("awayTeamId", 11, "conflicting_matchup"),
        ("homeTeamId", None, "unknown_matchup"),
        ("pass_attempt", False, "conflicting_pass_attempt"),
        ("target", 1, "unknown_target"),
        ("int", True, "conflicting_int"),
        ("passer_player_id", 0, "missing_passer_or_receiver"),
        ("air_yards", 10, "conflicting_air_plus_yac"),
        ("yards_after_catch", 2.5, "unknown_air_or_yac"),
        ("statYardage", -4, "conflicting_play_gain"),
        ("isPenalty", True, "gain_not_comparable"),
        ("isTurnover", True, "gain_not_comparable"),
        ("yds_lateral", 3, "gain_not_comparable"),
    ],
)
def test_context_issues_explain_selected_credit_without_rewriting_it(plays, column, value, issue):
    damaged = plays.with_columns(pl.lit(value).alias(column))
    report = football(damaged, RECEIVER)
    assert report["counted"]["total"] == 13
    assert report["credit_context"] == {
        "issues": {issue: 1},
        "sample": [{"play_id": 40187265686, "issues": [issue]}],
        "supported_rows": 0,
        "supported_subtotal": None,
        "unverified_rows": 1,
    }


@pytest.mark.parametrize(
    ("stat", "flag", "player"), [("pass_tds", "pass_td", 3912547), ("rush_tds", "rush_td", 4685512)]
)
def test_td_credit_on_non_scoring_play(plays, stat, flag, player):
    damaged = plays.with_columns(pl.lit(True).alias(flag))
    report = football(damaged, dict(RECEIVER, stat=stat, player_id=player))
    assert report["counted"]["total"] == 1
    assert report["credit_context"]["issues"] == {
        "conflicting_touchdown": 1,
        "conflicting_scoringPlay": 1,
        "conflicting_offense_score_play": 1,
    }


def test_context_support_is_partial_and_issue_details_are_bounded(plays):
    completion = plays.filter(pl.col("completion"))
    damaged = completion.with_columns(id=pl.col("id") + 1, statYardage=pl.col("statYardage") - 1)
    report = football(pl.concat([completion] + [damaged] * 7), RECEIVER)
    assert report["counted"]["total"] == 104
    context = report["credit_context"]
    assert context["supported_rows"] == 1 and context["supported_subtotal"] == 13
    assert context["unverified_rows"] == 7
    assert context["issues"] == {"conflicting_play_gain": 7}
    assert len(context["sample"]) == 5


def test_missing_context_columns_preserve_the_recorded_gain(plays):
    partial = plays.select("game_id", "id", "start.pos_team.id", "completion", "receiver_player_id", "yds_receiving")
    report = football(partial, RECEIVER)
    assert report["counted"]["total"] == 13
    assert report["credit_context"]["supported_subtotal"] is None
    issues = report["credit_context"]["issues"]
    assert issues["gain_not_comparable"] == issues["unknown_matchup"] == issues["missing_passer_or_receiver"] == 1


@pytest.mark.parametrize(
    ("stat", "player", "column", "value", "issue"),
    [
        ("pass_attempts", 3912547, "sack", True, "conflicting_sack"),
        ("receptions", 4430878, "rush", True, "conflicting_rush"),
        ("carries", 4685512, "pass_attempt", True, "conflicting_pass_attempt"),
        ("rush_yards", 4685512, "completion", True, "conflicting_completion"),
        ("targets", 4430878, "passer_player_id", None, "missing_target_passer"),
        ("targets", 4430878, "sack", 0, "unknown_sack"),
    ],
)
def test_credit_classification_requires_compatible_flags(plays, stat, player, column, value, issue):
    key = dict(RECEIVER, stat=stat, player_id=player)
    baseline = football(plays, key)
    assert baseline["credit_context"]["supported_rows"] == 1
    report = football(plays.with_columns(pl.lit(value).alias(column)), key)
    assert report["counted"] == baseline["counted"]
    assert report["credit_context"]["issues"] == {issue: 1}
    assert report["credit_context"]["supported_rows"] == 0


@pytest.mark.parametrize(
    ("field", "value", "issue"),
    [
        ("end.pos_team.id", 17, "changed_gain_side"),
        ("end.pos_team.id", None, "unknown_gain_side"),
        ("start.yardsToEndzone", None, "incomplete_field_position"),
        ("end.yardsToEndzone", 101, "invalid_field_position"),
        ("end.yardsToEndzone", 49, "conflicting_field_gain"),
        ("drive_offense_yards", 0, "conflicting_drive_gain"),
    ],
)
def test_credit_position_corroboration(plays, field, value, issue):
    changed = plays.with_columns(pl.lit(value).alias(field))
    report = football(changed, RECEIVER)
    assert report["counted"]["total"] == 13
    assert report["credit_context"]["issues"] == {issue: 1}
    assert report["credit_context"]["supported_rows"] == 0
    penalty = football(changed.with_columns(isPenalty=pl.lit(True)), RECEIVER)
    assert penalty["credit_context"]["issues"] == {"gain_not_comparable": 1}


def test_rank_receiving_credits_without_cancelling_opposing_gains(plays, tmp_path):
    from tools.validation.box_audit import review
    from tools.validation.box_football_evidence import receiving_review

    _, box = espn_nfl_box(plays)
    actor = pl.col("player_id")
    damaged = box.with_columns(
        rec_yards=pl.col("rec_yards") + pl.when(actor == 4430878).then(-13).when(actor == 3912547).then(13).otherwise(0)
    )
    review(tmp_path, "ESPN NFL players", "player", damaged, box, ["rec_yards"])
    table = tmp_path / "ESPN NFL players-player.parquet"
    summary = json.loads(table.with_suffix(".json").read_bytes())
    result = receiving_review(summary, table.read_bytes())
    assert result["absolute"] == 26 and result["net"] == 0
    assert result["measured_differences"] == 2
    (case,) = result["cases"]
    assert case["game_id"] == 401872656 and case["team_id"] == 26
    assert case["offset_yards"] == 13
    assert case["players"] == [dict(player_id=3912547, delta=13), dict(player_id=4430878, delta=-13)]
    with pytest.raises(ValueError, match="digest"):
        receiving_review(dict(summary, sha256=""), table.read_bytes())


def test_related_pass_evidence_retains_credit_scope_and_missing_rows(plays, tmp_path, capsys):
    from tools.validation.box_audit import review
    from tools.validation.box_football_evidence import main

    _, box = espn_nfl_box(plays)
    damaged = box.filter(pl.col("player_id") != 4685512).with_columns(
        rec_yards=pl.col("rec_yards") * 2,
        pass_yards=pl.col("pass_yards") * 2,
        receptions=pl.col("receptions") * 2,
        completions=pl.col("completions") * 2,
    )
    review(
        tmp_path,
        "ESPN NFL players",
        "player",
        damaged,
        box,
        ["pass_yards", "rec_yards", "completions", "receptions", "targets"],
    )
    assert main([str(tmp_path)]) == 0
    (case,) = json.loads(capsys.readouterr().out)["cases"]
    assert case["related"] == {
        "pass_yards": [{"player_id": 3912547, "delta": 13}],
        "completions": [{"player_id": 3912547, "delta": 1}],
        "receptions": [{"player_id": 4430878, "delta": 1}],
    }
    assert case["unmeasured"] == {"missing_rebuilt_row": 1}
    (tmp_path / "ESPN NFL players-player.json").write_text('{"x":1,"x":2}')
    with pytest.raises(SystemExit) as exit_error:
        main([str(tmp_path)])
    assert exit_error.value.code == 2


def test_receiving_trace_reproduces_only_known_credit_total(plays, tmp_path, capsys):
    from tools.validation.box_audit import review
    from tools.validation.box_football_evidence import main

    _, box = espn_nfl_box(plays)
    official = box.with_columns(rec_yards=pl.col("rec_yards") * 2)
    review(tmp_path, "ESPN NFL players", "player", box, official, ["rec_yards"])
    path = tmp_path / "plays.parquet"
    for frame, state in [
        (plays, "reproduced"),
        (plays.reverse(), "reproduced"),
        (plays.with_columns(yds_receiving=pl.lit(2)), "changed_input"),
        (plays.with_columns(yds_receiving=pl.lit(None)), "incomplete"),
        (plays.drop("game_id"), "unavailable"),
        (plays.with_columns(completion=pl.lit(False)), "unavailable"),
        (plays.drop("penalty_no_play"), "reproduced_with_warnings"),
    ]:
        frame.write_parquet(path)
        assert main([str(tmp_path), "--plays", str(path)]) == 0
        (case,) = json.loads(capsys.readouterr().out)["cases"]
        (trace,) = case["play_traces"]
        assert trace["state"] == state
        assert trace["expected_rebuild"] == 13 and trace["player_id"] == 4430878
        assert case["net"] == -13
        if state == "reproduced":
            assert trace["evidence"]["counted"]["sample"][0]["play_id"] == 40187265686


def test_receiver_gap_requires_a_replayed_signed_credit(plays, tmp_path):
    from tools.validation.box_audit import review
    from tools.validation.box_football_evidence import receiving_review

    _, box = espn_nfl_box(plays)
    official = box.with_columns(
        rec_yards=pl.col("rec_yards")
        + pl.when(pl.col("player_id") == 4430878).then(-13).when(pl.col("player_id") == 3912547).then(13).otherwise(0)
    )
    review(tmp_path, "ESPN NFL players", "player", box, official, ["rec_yards"])
    table = tmp_path / "ESPN NFL players-player.parquet"

    def witnesses(frame):
        case = receiving_review(json.loads(table.with_suffix(".json").read_bytes()), table.read_bytes(), plays=frame)[
            "cases"
        ][0]
        return {t["player_id"]: t["exact_gap"] for t in case["play_traces"]}

    case = witnesses(plays.reverse())
    assert case[4430878] == dict(
        play_count=1,
        play_sample=[40187265686],
        opposite_player_count=1,
        opposite_player_sample=[3912547],
        single_play_pair=True,
    )
    assert not case[3912547]["single_play_pair"]
    for frame in (
        plays.drop("penalty_no_play"),
        plays.with_columns(yds_receiving=pl.lit(-13)),
        pl.concat([plays, plays]),
    ):
        assert not witnesses(frame)[4430878]["play_count"]


def test_receiver_change_requires_retained_live_completion(plays):
    from tools.validation.box_football_evidence import _receiver_moves

    changed = plays.with_columns(receiver_player_id=pl.lit(3912547))
    (move,) = _receiver_moves(plays, changed.reverse(), 26)["moves"]
    assert move == dict(
        play_id=40187265686, previous=4430878, current=3912547, before_yards=13, after_yards=13, same_gain=True
    )
    damaged = changed.with_columns(yds_receiving=pl.lit(11))
    assert not _receiver_moves(plays, damaged, 26)["moves"][0]["same_gain"]
    for rows in (
        changed.with_columns(penalty_no_play=pl.lit(True)),
        pl.concat([changed, changed]),
        changed.with_columns(completion=pl.lit(None)),
    ):
        assert _receiver_moves(plays, rows, 26)["only_before"] == 1
    assert _receiver_moves(plays, changed.drop("completion"), 26)["status"] == "unavailable"
    assert not _receiver_moves(plays, changed, 1)["moves"]


def test_prior_receiver_cli_preserves_measured_and_unmeasured_residuals(plays, tmp_path, capsys):
    from tools.validation.box_audit import review
    from tools.validation.box_football_evidence import main

    _, box = espn_nfl_box(plays)
    official = box.with_columns(
        rec_yards=pl.when(pl.col("player_id") == 4430878).then(2).otherwise(pl.col("rec_yards"))
    )
    review(tmp_path, "ESPN NFL players", "player", box, official, ["rec_yards"])
    path = tmp_path / "plays.parquet"
    prior = tmp_path / "prior.parquet"
    plays.write_parquet(path)
    plays.with_columns(receiver_player_id=pl.lit(3912547)).write_parquet(prior)
    assert main([str(tmp_path), "--prior-plays", str(prior), "--plays", str(path)]) == 0
    (case,) = json.loads(capsys.readouterr().out)["cases"]
    old, current = case["receiver_changes"]["player_impacts"]
    assert old["moved_yards"] == -13 and old["weekly_gap"] is None and old["residual"] is None
    assert current == dict(
        player_id=4430878, moved_yards=13, weekly_gap=11, residual=-2, play_count=1, play_sample=[40187265686]
    )
    with pytest.raises(SystemExit) as err:
        main([str(tmp_path), "--prior-plays", str(prior)])
    assert err.value.code == 2


@pytest.mark.parametrize(
    ("column", "value", "reason"),
    [
        ("penalty_no_play", True, "nullified"),
        ("completion", None, "unknown_completion"),
        ("receiver_player_id", None, "unknown_receiver"),
        ("yds_receiving", None, "unknown_gain"),
        ("start.pos_team.id", None, "unknown_side"),
    ],
)
def test_receiver_eligibility_transitions_distinguish_absence_and_edits(plays, column, value, reason):
    from tools.validation.box_football_evidence import _receiver_moves

    damaged = plays.with_columns(pl.lit(value).alias(column))
    result = _receiver_moves(plays, damaged, 26)
    assert result["lost_evidence"] == dict(counts={reason: 1}, examples=[dict(play_id=40187265686, reason=reason)])
    assert _receiver_moves(damaged, plays, 26)["gained_evidence"] == result["lost_evidence"]
    assert _receiver_moves(plays, plays.filter(~pl.col("completion")), 26)["lost_evidence"]["counts"] == {"absent": 1}
    assert _receiver_moves(plays, pl.concat([plays, plays]), 26)["lost_evidence"]["counts"] == {"duplicate_play": 1}
