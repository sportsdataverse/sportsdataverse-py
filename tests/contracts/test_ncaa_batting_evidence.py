"""Check captured NCAA batting and runner evidence, including damaged copies of the same plays."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.box_baseball_evidence import baseball
from tools.validation.checks import boxscore_parity_sources as src

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture
def batting():
    # Official 2026 lines for 6483582 from ncaa_baseball_player_stats (8ef5257a2a41).
    return pl.read_parquet(FIX / "ncaa_baseball_names/player_stats.parquet")


@pytest.mark.parametrize("invalid", ["45.5", "45?", "45/46", "45e1", "-45", "9" * 50])
def test_ambiguous_at_bats_leave_other_official_counts_intact(batting, invalid):
    troy = pl.col("name") == "Troy"
    changed = batting.with_columns(ab=pl.when(troy).then(pl.lit(invalid)).otherwise("ab"))
    team, _ = src.ncaa_baseball_official_box(changed)
    assert team.filter(team_id="Troy").select("ab", "h").row(0) == (None, 16)
    assert team.filter(team_id="New Orleans")["ab"].item() == 41


def test_duplicate_totals_do_not_remove_the_players_and_conflicting_schools_cannot_borrow_them(batting):
    original, players = src.ncaa_baseball_official_box(batting)
    repeat = batting.filter(category="batting", name="New Orleans")
    team, again = src.ncaa_baseball_official_box(pl.concat([batting, repeat]))
    assert team.height == original.height + 1  # Remains visible to the repeated-row audit.
    assert players.sort("team_id", "player_id").equals(again.sort("team_id", "player_id"))
    conflict = repeat.with_columns(name=pl.lit("LSU New Orleans"))
    _, unambiguous = src.ncaa_baseball_official_box(pl.concat([batting, conflict]))
    assert unambiguous.height == players.filter(team_id="Troy").height > 0
    assert set(unambiguous["team_id"]) == {"Troy"}


def test_whitespace_is_not_a_sacrifice():
    plays = pl.read_parquet(FIX / "ncaa_baseball_names/pbp.parquet")
    team, _ = src.ncaa_baseball_box(plays.with_columns(sac_type=pl.lit(" ")))
    assert team.sort("team_id").select("ab", "sf", "sh").rows() == [(41, 0, 0), (45, 0, 0)]


@pytest.mark.parametrize("extra", ["", "; Newman, Kruise stole third base", "3a Newman,Kruise stole third base"])
def test_secondary_runner_credit_survives_spacing_and_identical_clause_retries(extra):
    # The 2026 official batting box for 6486554 credits one steal apiece.
    rows = json.loads((FIX / "ncaa_secondary_runners.json").read_bytes())
    plays = pl.DataFrame(rows, schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)})
    plays = plays.filter(contest_id="6486554")
    label = pl.col("description").str.replace("Newman,Kruise stole", "Newman, Kruise stole")
    replay = pl.concat_str(label, pl.lit(extra))
    description = pl.when(pl.col("play_type") == "stolen_base").then(replay).otherwise(label)
    team, player = src.ncaa_baseball_box(plays.with_columns(description=description))
    assert team["sb"].item() == 2
    assert player.filter(player_id="newman")["sb"].item() == player.filter(player_id="rogers")["sb"].item() == 1


@pytest.fixture
def troy():
    # The December 28 case has a one-AB disagreement and a recorded bunt and fly.
    root = FIX / "weekly_box_examples"
    plays = pl.read_parquet(root / "ncaa_baseball_pbp.parquet")
    stats = pl.read_parquet(root / "ncaa_baseball_player_stats.parquet")
    _, rebuilt = src.ncaa_baseball_box(plays)
    _, official = src.ncaa_baseball_official_box(stats)
    return plays, rebuilt.filter(team_id="Troy"), official.filter(team_id="Troy")


def _evidence(plays, rebuilt, official):
    result = baseball(plays, {"game_id": "6483552", "team_id": "Troy"}, (rebuilt, official))
    encoded = json.dumps(result, allow_nan=False).lower()
    assert "nelson" not in encoded and "markham" not in encoded
    return result


def test_player_stat_coverage_preserves_the_original_troy_gap(troy):
    result = _evidence(*troy)
    assert result["uncitable_plays"] == result["unverified_sacrifices"] == 0
    assert result["bunt_play_number_sample"] == [28, 95]
    stats = result["batting_credit"]["stats"]
    assert set(stats) == set(src.NCAA_BATTING)
    assert (stats["ab"]["rebuilt_player_sum"], stats["ab"]["official_player_sum"]) == (30, 29)
    assert stats["ab"]["surplus"] == 1 and stats["ab"]["deficit"] == 0
    assert stats["sf"]["official_player_sum"] == stats["sh"]["official_player_sum"] == 1


def test_offsetting_credit_errors_are_visible_with_an_unchanged_total(troy):
    plays, rebuilt, official = troy
    # Transfer the only recorded sacrifice fly to a different starter.
    changed = official.with_columns(sf=pl.when(pl.col("player_id") == "markham").then(1).otherwise(0))
    result = _evidence(plays, rebuilt, changed)
    stat = result["batting_credit"]["stats"]["sf"]
    assert stat["rebuilt_player_sum"] == stat["official_player_sum"] == 1
    assert stat["different"] == 2
    assert stat["surplus"] == stat["deficit"] == 1
    assert "Opposing player credit differences can cancel" in result["flags"]


@pytest.mark.parametrize("value", [None, -1, 1.25, True])
def test_invalid_counts_do_not_hide_independent_statistics(troy, value):
    plays, rebuilt, official = troy
    damaged = official.with_columns(k=pl.lit(value))
    result = _evidence(plays, rebuilt, damaged)
    credit = result["batting_credit"]
    assert credit["stats"]["k"]["official_player_sum"] is None
    assert "Incomplete shared batting counts" in result["flags"]
    assert credit["stats"]["k"]["compared"] == 0
    assert credit["stats"]["k"]["unknown_shared"] > 0
    assert credit["stats"]["h"]["official_player_sum"] == 9
    if value is not None:
        assert credit["invalid_counts"][1]["k"] == official.height


def test_identical_impossible_lines_still_require_review(troy):
    plays, _, official = troy
    damaged = official.with_columns(
        k=pl.col("ab") + 1,
        hr=pl.col("h") + 1,
    )
    result = _evidence(plays, damaged, damaged)
    assert result["different_batters"] == 0
    assert result["batting_credit"]["impossible_lines"][0] == {
        "hits_and_strikeouts_above_ab": official.height,
        "extra_base_hits_above_hits": official.height,
    }
    assert "Player at bats do not sum to the play count" in result["flags"]


@pytest.mark.parametrize("issue", ["duplicate", "blank"])
def test_bad_keys_preserve_comparisons_without_certifying_the_sum(troy, issue):
    plays, rebuilt, official = troy
    if issue == "duplicate":
        damaged = pl.concat([official, official.filter(player_id="nelson")])
    else:
        damaged = official.with_columns(
            player_id=pl.when(pl.col("player_id") == "nelson").then(pl.lit(" ")).otherwise("player_id")
        )
    result = _evidence(plays, rebuilt, damaged)
    assert result["batting_credit"]["bad_keys"] == [0, 2 if issue == "duplicate" else 1]
    assert result["official_player_ab"] is None
    assert result["shared_batters_compared"] > 0
    assert not result["bunt_play_number_sample"]


@pytest.mark.parametrize("number", [None, 0, 95])
def test_only_unambiguous_play_numbers_can_be_cited(troy, number):
    plays, rebuilt, official = troy
    damaged = plays.with_columns(
        play_number=pl.when(pl.col("play_number") == 28).then(pl.lit(number)).otherwise("play_number")
    )
    result = _evidence(damaged, rebuilt, official)
    assert result["uncitable_plays"] == (2 if number == 95 else 1)
    assert result["bunt_choices_on_differing_lines"] == 2
    assert result["bunt_play_number_sample"] == ([] if number == 95 else [95])


@pytest.mark.parametrize("marker", [False, None])
def test_missing_sacrifice_flag_does_not_reverse_a_recorded_sacrifice(troy, marker):
    plays, rebuilt, official = troy
    damaged = plays.with_columns(
        is_sacrifice=pl.when(pl.col("play_number") == 73).then(pl.lit(marker)).otherwise("is_sacrifice")
    )
    result = _evidence(damaged, rebuilt, official)
    assert result["unverified_sacrifices"] == 1
    assert (result["at_bats"], result["sacrifices"]) == (30, 2)


def test_conflicting_bunt_credit_is_not_citable(troy):
    plays, rebuilt, official = troy
    damaged = plays.with_columns(is_sacrifice=pl.when(pl.col("play_number") == 28).then(True).otherwise("is_sacrifice"))
    result = _evidence(damaged, rebuilt, official)
    assert result["unverified_sacrifices"] == 1
    assert result["bunt_play_number_sample"] == [95]


def test_run_evidence_preserves_non_rbi_runs_and_identifies_discrepancies(troy):
    plays, rebuilt, official = troy
    evidence = _evidence(*troy)["run_evidence"]
    assert evidence["play_totals"]["r"] > evidence["play_totals"]["rbi"]
    assert not evidence["issues"]
    at = pl.col("play_number") == 28
    bad = plays.with_columns(
        rbi=pl.when(at).then(2).otherwise("rbi"),
        scoring_runners=pl.when(at).then(pl.lit([" "])).otherwise("scoring_runners"),
        is_scoring_play=pl.when(at).then(False).otherwise("is_scoring_play"),
    )
    result = _evidence(bad, rebuilt, official)["run_evidence"]
    assert result["play_number_sample"] == [28]
    assert set(result["issues"]) == {
        "rbi_exceed_runs",
        "scoring_flag",
        "unnamed_runner",
        "rebuilt_rbi_sum",
        "official_rbi_sum",
    }


def test_partial_rbi_cannot_hide_a_missing_runner(troy):
    plays, rebuilt, official = troy
    bad = plays.with_columns(
        rbi=pl.when(pl.col("play_number") != 28).then("rbi"),
        scoring_runners=pl.when(pl.col("play_number") != 29).then("scoring_runners"),
    )
    result = _evidence(bad, rebuilt, official)["run_evidence"]
    assert result["play_totals"]["rbi"] is None and result["play_totals"]["r"] > 0
    assert result["issues"] == {"invalid_rbi": 1, "runner_count": 1}


@pytest.mark.parametrize(
    ("field", "value", "issue"),
    [
        ("outs_on_play", 4, "invalid_outs"),
        ("outs_on_play", 0, "missing_batter_out"),
        ("is_double_play", True, "double_play_outs"),
        ("is_hit", True, "hit_marker"),
        ("count_balls", 4, "invalid_pitch_count"),
        ("count_strikes", None, "invalid_pitch_count"),
    ],
)
def test_outcomes_identify_damaged_strikeout(troy, field, value, issue):
    plays, rebuilt, official = troy
    assert not _evidence(*troy)["outcome_evidence"]["issues"]
    changed = plays.with_columns(
        pl.when(pl.col("play_number") == 4).then(pl.lit(value)).otherwise(pl.col(field)).alias(field)
    )
    report = _evidence(changed, rebuilt, official)["outcome_evidence"]
    assert report["issues"] == {issue: 1}
    assert report["play_number_sample"] == [4]


def test_steal_wording_never_assigns_a_player(troy):
    plays, rebuilt, official = troy
    row = _evidence(*troy)["runner_evidence"]["sb"]
    assert row["mentions"] == 1 and row["play_number_sample"] == [82]
    damaged = plays.with_columns(description=pl.when(pl.col("play_number") != 82).then("description"))
    lost = _evidence(damaged, rebuilt, official)["runner_evidence"]
    assert lost["missing_descriptions"] == 1 and lost["sb"]["marked_without_wording"] == 1
    assert lost["sb"]["mentions_minus_players"] == {"official": None, "rebuilt": None}
    wrong = official.with_columns(sb=pl.lit(0))
    assert _evidence(plays, rebuilt, wrong)["runner_evidence"]["sb"]["mentions_minus_players"]["official"] == 1


def test_double_steal_and_secondary_caught_stealing():
    rows = json.loads((FIX / "ncaa_secondary_runners.json").read_bytes())
    plays = pl.DataFrame(rows, schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)})
    _, players = src.ncaa_baseball_box(plays)

    def evidence(row):
        return baseball(plays, dict(game_id=row["contest_id"], team_id=row["batting"]), (players, players))[
            "runner_evidence"
        ]

    pair = evidence(rows[0])["sb"]
    assert pair["secondary"] == 1 and pair["mentions"] == 2 and pair["multi_credit_plays"] == 1
    for row in rows:
        if "caught stealing" in row["description"]:
            assert evidence(row)["cs"]["secondary"] >= 1


def test_secondary_runner_evidence_uses_conservative_identity_bounds():
    rows = json.loads((FIX / "ncaa_secondary_runners.json").read_bytes())
    plays = pl.DataFrame(rows, schema_overrides={"sac_type": pl.String, "scoring_runners": pl.List(pl.String)})
    _, players = src.ncaa_baseball_box(plays)

    def links(frame, game, official=players):
        sample = frame.filter(contest_id=game)
        report = baseball(sample, dict(game_id=game, team_id=sample["batting"][0]), (players, official))["runner_links"]
        assert "newman" not in json.dumps(report).lower()
        return report

    assert links(plays, "6491932")["unresolved"] == {"ambiguous": 1}
    assert links(plays, "6515617")["resolved_play_links"] == 2
    assert links(plays, "6515624")["resolved_play_links"] == 1
    changed = players.with_columns(sb=pl.lit(0))
    gap = links(plays, "6486554", changed)["coverage"]
    assert gap["official"]["minimum_missing"] == {"sb": 1} and not gap["rebuilt"]["minimum_missing"]
    assert links(plays, "6486554", players.head(0))["coverage"]["official"]["unknown_lines"] == 1
    for replacement, reason in [
        ("Newman,Kr", "unseen"),
        ("", "unparsed"),
        ("Newman,Kruise advanced as Biddick,Dylan", "unparsed"),
    ]:
        damaged = plays.with_columns(
            description=pl.col("description").str.replace("Newman,Kruise stole", replacement + " stole")
        )
        unresolved = links(damaged, "6486554")
        assert unresolved["unresolved"] == {reason: 1}
        assert len(unresolved["play_number_sample"]) == 1
    assert links(plays.drop("play_number"), "6486554")["unresolved"] == {"uncitable": 1}


def test_exclusive_batting_lines_explain_part_of_a_team_gap(troy):
    plays, rebuilt, official = troy
    assert _evidence(*troy)["batting_credit"]["stats"]["ab"]["official_only_sum"] == 0
    common = rebuilt.join(official, on="player_id", suffix="_box").filter(
        (pl.col("ab") > 0) & (pl.col("ab") == pl.col("ab_box"))
    )
    player = common["player_id"][0]
    partial = rebuilt.filter(pl.col("player_id") != player)

    def ab(box):
        return _evidence(plays, partial, box)["batting_credit"]["stats"]["ab"]

    stats = ab(official)
    assert stats["rebuilt_only_sum"] == 0 and stats["official_only_sum"] == common["ab"][0]
    assert stats["shared_net"] == 1 and stats["unpaired_opposes_shared"]
    assert stats["shared_net"] + stats["unpaired_net"] == stats["rebuilt_player_sum"] - stats["official_player_sum"]
    unknown = official.with_columns(ab=pl.when(pl.col("player_id") != player).then("ab"))
    assert ab(unknown)["unpaired_net"] is None
    assert ab(pl.concat([official, official.head(1)]))["unpaired_net"] is None


def test_bunt_replay_separates_advancing_error_without_changing_at_bats(troy):
    plays, rebuilt, official = troy
    result = _evidence(*troy)
    assert result["bunt_review"]["examples"] == [
        dict(play_number=28, context="error_with_advance", rebuilt_minus_official_ab=1),
        dict(play_number=95, context="recorded_out", rebuilt_minus_official_ab=1),
    ]
    assert result["at_bats"] == 30 and result["official_player_ab"] == 29
    missing = plays.drop("outs_on_play")
    assert _evidence(missing, rebuilt, official)["bunt_review"]["contexts"] == {"unknown_outs": 2}
    conflict = plays.with_columns(play_number=pl.when(pl.col("play_number") == 95).then(28).otherwise("play_number"))
    assert _evidence(conflict, rebuilt, official)["bunt_review"]["contexts"] == {"ambiguous": 2}


def test_school_score_changes_do_not_bridge_missing_rows(troy):
    plays, rebuilt, official = troy

    def check(frame):
        return _evidence(frame, rebuilt, official)["score_changes"]

    baseline = check(plays.reverse())
    assert not baseline["issues"] and baseline["checked"] > 80
    assert not check(plays.filter(pl.col("play_number") != 28))["issues"]
    damaged = plays.with_columns(score_away=pl.when(pl.col("play_number") == 28).then(2).otherwise("score_away"))
    result = check(damaged)
    assert result["sample"][0]["play_number"] == 28
    assert result["issues"]["score_decrease"] == 1
    assert result["issues"]["fielding_score_changed"] == 2
    assert result["issues"]["run_difference"] == 2
    repeated = pl.concat([damaged, damaged.filter(play_number=28)])
    assert not check(repeated)["issues"] and check(repeated)["unverified"] == 3
    assert check(plays.drop("score_away"))["missing"] == ["score_away"]
