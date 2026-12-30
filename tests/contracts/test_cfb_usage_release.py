"""Small stamped slices from the rebuilt CFB releases. Coverage is deliberately incomplete."""

import json
import sys
from pathlib import Path

import polars as pl
import pytest

from tools.validation import cfb_usage_release as usage

ROOT = Path(__file__).parents[1] / "fixtures/tag_release_loaders"


@pytest.fixture
def frames():
    result = {}
    for level in ("team", "player", "position_group"):
        tag = f"adv_{level}_usage"
        result[level] = pl.read_parquet(ROOT / f"espn_cfb_{tag}" / f"{tag}_2026.parquet")
    return result


def test_rebuilt_usage_rows_reconcile_locally_but_cannot_clear_an_incomplete_release(frames):
    report = usage.audit(2026, **frames)
    assert (report["games"], report["players"]) == (2, 3)
    issues = report["findings"]
    assert [r for r in issues if r["level"] == "team"] == [
        {"level": "team", "key": [401934096], "issues": ["game_sides"], "sides": 1}
    ]
    assert not any(r["level"] in ("position_group", "player") for r in issues)
    qb = next(r for r in issues if r["level"] == "position_totals" and r["key"][-1] == "QB")
    assert "rushes" in qb["issues"]
    totals = next(r for r in issues if r["level"] == "team_totals" and r["key"][1] == 108)
    assert totals["team_minus_players"]["touches"] == 60 - 18
    assert totals["issues"] == ["unassigned"]


@pytest.mark.parametrize("level", ["team", "position_group", "player"])
def test_duplicate_or_wrong_season_is_not_an_extra_opportunity(frames, level):
    original = frames[level]
    frames[level] = pl.concat([original, original.head(1)])
    with pytest.raises(ValueError, match="duplicate key"):
        usage.audit(2026, **frames)
    frames[level] = original.with_columns(season=pl.col("season") - 1)
    with pytest.raises(ValueError, match="wrong season"):
        usage.audit(2026, **frames)


@pytest.mark.parametrize(
    ("field", "value", "issue"),
    [
        ("targets", 0.5, "targets"),
        ("opportunities", 0, "opportunities"),
        ("team_targets", 21, "team_targets"),
        ("so_touches", 99, "so_volume"),
        ("air_yards_targets", 2, "air_yards_targets"),
        ("air_yards", float("inf"), "air_yards"),
        ("adot", 1.0, "adot"),
        ("touch_share", float("nan"), "touch_share"),
        ("rz_touchdown_rate", 0.0, "rz_touchdown_rate"),
        ("third_down_over_expected", 0.0, "third_down_over_expected"),
    ],
)
def test_malformed_usage_localizes_the_player(frames, field, value, issue):
    frames["player"] = frames["player"].with_columns(pl.lit(value).alias(field))
    findings = usage.audit(2026, **frames)["findings"]
    first = next(r for r in findings if r["key"] == (401934095, 108, 5174080))
    assert issue in first["issues"]


def test_team_rate_uses_trips_and_missing_third_down_inputs_remain_unknown(frames):
    frames["team"] = frames["team"].with_columns(
        rz_touchdown_rate=pl.col("rz_touchdowns") / pl.col("rz_touches"), third_down_expected=pl.lit(None)
    )
    issues = usage.audit(2026, **frames)["findings"]
    first = next(r for r in issues if r["level"] == "team" and r["key"] == (401934095, 108))
    assert set(first["issues"]) == {"rz_touchdown_rate", "third_down_over_expected"}


def test_cli_keeps_partial_inputs_distinct_from_unreadable_ones(frames, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["cfb_usage_release", str(tmp_path), "2026"])
    with pytest.raises(SystemExit) as stopped:
        usage.main()
    assert stopped.value.code == 2 and not capsys.readouterr().out
    for level, frame in frames.items():
        frame.write_parquet(tmp_path / f"adv_{level}_usage_2026.parquet")
    assert usage.main() == 1
    assert json.loads(capsys.readouterr().out)["findings"]


def test_name_only_credit_stays_visible_without_certifying_an_id(frames):
    known = pl.col("player_id") != 5174080
    frames["player"] = frames["player"].with_columns(player_id=pl.when(known).then("player_id"))
    issues = usage.audit(2026, **frames)["findings"]
    name = next(r for r in issues if "unresolved_player_id" in r["issues"])
    assert name["key"] == (401934095, 108, "name:Seamus Gilmartin")
    assert any(r["key"] == (401934096, 155) for r in issues)


@pytest.mark.parametrize("name", ["TEAM", "- Team"])  # both are in the released files, 2014 to 2026
def test_a_play_nobody_owns_is_listed_and_a_nameless_negative_id_is_refused(frames, name):
    known = pl.col("player_id") != 5174080
    owned = frames["player"].with_columns(player_id=pl.when(known).then("player_id").otherwise(-5869))
    label = pl.when(pl.col("player_id") == -5869).then(pl.lit(name)).otherwise("player_name")
    frames["player"] = owned.with_columns(player_name=label)
    credit = [r for r in usage.audit(2026, **frames)["findings"] if "team_credit" in r["issues"]]
    assert [r["key"][2] for r in credit] == [-5869]
    frames["player"] = owned  # a person's name on the same ID
    with pytest.raises(ValueError, match="missing or invalid player ID"):
        usage.audit(2026, **frames)


def test_air_yards_use_only_targets_with_a_charted_spot(frames):
    groups = frames["position_group"]
    rb = pl.col("position_group") == "RB"
    frames["position_group"] = groups.with_columns(
        air_yards_targets=pl.when(rb).then(1).otherwise("air_yards_targets"),
        adot=pl.when(rb).then("air_yards").otherwise("adot"),
    )
    issues = usage.audit(2026, **frames)["findings"]
    assert not any(r["level"] == "position_group" and "adot" in r["issues"] for r in issues)


def test_no_zone_requires_consistent_absence_in_both_team_and_share_checks(frames):
    team = frames["team"].row(0, named=True)
    for field in list(team):
        if field.startswith("rz_"):
            team[field] = None
    team["rz_touches"] = 0
    player = frames["player"].row(0, named=True)
    player.update(team_rz_targets=0, rz_targets=0, rz_target_share=None)
    assert "rz_counts" not in usage._rates(team, True)
    assert "rz_targets" not in usage._volume(team, None)
    assert "team_rz_targets" not in usage._volume(player, team)
    team["rz_touches"] = 1
    assert "rz_targets" in usage._volume(team, None)
    assert "team_rz_targets" in usage._volume(player, team)
    team.update(rz_touches=0, rz_plays=3)
    assert "rz_counts" in usage._rates(team, True)


@pytest.mark.parametrize("bad", [None, -1, 0.5, float("nan"), 999])
def test_team_scoring_opportunity_touches_have_bounds(frames, bad):
    team = frames["team"].row(0, named=True)
    team["so_touches"] = bad
    assert any(error in usage._volume(team, None) for error in ("so_touches", "so_volume"))


def test_affected_game_ids_include_orphan_partitions_and_week_conflicts(frames) -> None:
    team = frames["team"]
    frames["team"] = team.filter(game_id=401934095).with_columns(
        week=pl.when(pl.col("pos_team_id") == 108).then(13).otherwise(12)
    )
    frames["player"] = frames["player"].with_columns(game_id=pl.lit(401934096))
    report = usage.audit(2026, **frames)
    assert report["games"] == 1
    assert report["affected_game_ids"] == [401934095, 401934096]
    assert any(f["key"] == [401934095] and "week_conflict" in f["issues"] for f in report["findings"])
    missing = [f for f in report["findings"] if "missing_team" in f["issues"]]
    assert len(missing) == 3 and all(f["key"][0] == 401934096 for f in missing)


def test_cross_team_player_identity_and_missing_group_are_localized(frames) -> None:
    players = frames["player"]
    crossed = players.head(1).with_columns(pos_team_id=pl.lit(2405), position_group=pl.lit(" "))
    frames["player"] = pl.concat([players, crossed], how="vertical_relaxed")
    findings = usage.audit(2026, **frames)["findings"]
    conflicts = [f for f in findings if "player_on_both_sides" in f["issues"]]
    assert {r["key"] for r in conflicts} == {(401934095, 108, 5174080), (401934095, 2405, 5174080)}
    other = next(f for f in conflicts if f["key"][1] == 2405)
    assert {"missing_position_group", "pos_team"}.issubset(other["issues"])


@pytest.mark.parametrize(
    ("field", "delta"),
    [
        ("third_down_conversions", 1),
        ("touchdowns", 1),
        ("explosive_plays", 1),
        ("successful_plays", 1),
        ("rush_yards", -1.0),
        ("rush_epa", 0.5),
        ("air_yards", -2.0),
    ],
)
def test_position_totals_compare_more_than_the_opportunity_count(frames, field, delta) -> None:
    qb = frames["player"].filter(position_group="QB").drop("player_name", "player_id")
    frames["position_group"] = qb
    before = usage.audit(2026, **frames)["findings"]
    key = (401934095, 108, "QB")
    assert not any(f["level"] == "position_totals" and f["key"] == key for f in before)
    frames["position_group"] = qb.with_columns((pl.col(field) + delta).alias(field))
    after = usage.audit(2026, **frames)["findings"]
    finding = next(f for f in after if f["level"] == "position_totals" and f["key"] == key)
    assert finding["issues"] == [field]


@pytest.mark.parametrize(
    ("level", "field", "value", "issue"),
    [
        ("team", "so_rushes", None, "so_rushes"),
        ("team", "rz_rushes", 16, "rz_rushes"),
        ("player", "so_targets", 0, "rz_targets"),
        ("player", "rz_rushes", 1, "rz_touch_balance"),
        ("position_group", "rz_touches", 0, "rz_touch_balance"),
        ("team", "plays", 0, "plays"),
        ("team", "success_rate", float("nan"), "success_rate"),
        ("team", "explosive_rate", 2.0, "explosive_rate"),
        ("player", "fd_or_td", 1, "fd_or_td"),
        ("player", "epa_per_opportunity", None, "epa_per_opportunity"),
        ("position_group", "epa", float("inf"), "epa"),
        ("position_group", "target_epa", 1.0, "epa_split"),
    ],
)
def test_zone_and_efficiency_issues_in_a_partial_release(frames, level, field, value, issue) -> None:
    frames[level] = frames[level].with_columns(pl.lit(value).alias(field))
    report = usage.audit(2026, **frames)
    rows = [f for f in report["findings"] if f["level"] == level and f["key"][:2] == (401934095, 108)]
    assert any(issue in f["issues"] for f in rows)
    json.dumps(report, allow_nan=False)


def test_absent_team_zone_cannot_hide_an_assigned_target(frames) -> None:
    team = frames["team"]
    frames["team"] = team.with_columns(
        pl.lit(0 if col.endswith("_touches") else None, dtype=team.schema[col]).alias(col)
        for col in team.columns
        if col.startswith(("so_", "rz_"))
    )
    report = usage.audit(2026, **frames)
    totals = next(f for f in report["findings"] if f["level"] == "team_totals" and f["key"] == (401934095, 108))
    assert totals["issues"] == ["overcount"]
    assert totals["team_minus_players"]["so_targets"] == -1
    assert totals["team_minus_players"]["rz_rushes"] == -4


def test_present_zone_rates_and_nested_catches(frames):
    team = frames["team"].filter(pos_team_id=108).row(0, named=True)
    for key in ("rz_success_rate", "rz_epa_per_play", "rz_points_per_trip"):
        assert key in usage._rates({**team, key: float("nan")}, True)
    team.update(so_rushes=4, so_touches=4, so_targets=3, rz_rushes=1, rz_touches=2, rz_targets=1)
    assert "rz_reception_balance" in usage._zone_volume(team, True)
    player = frames["player"].row(0, named=True)
    for key in ("epa_per_rush", "epa_per_target"):
        assert key in usage._efficiency({**player, key: float("nan")}, False)


def test_scoring_opportunity_misses_cannot_exceed_game_misses(frames) -> None:
    team = frames["team"].filter(pos_team_id=108).row(0, named=True)
    team.update(targets=10, completions=9, touches=team["rushes"] + 9, so_targets=2, so_touches=team["so_rushes"])
    assert "so_reception_balance" in usage._zone_volume(team, True)
    team["so_touches"] += 1
    assert "so_reception_balance" not in usage._zone_volume(team, True)


def test_team_gaps_include_receptions_scores_and_third_downs(frames):
    players = frames["player"]
    marker = pl.col("player_id") == 5174080
    for field in ("receptions", "touchdowns", "third_down_opportunities", "third_down_conversions"):
        players = players.with_columns(pl.when(marker).then(100).otherwise(field).alias(field))
    frames["player"] = players
    report = usage.audit(2026, **frames)
    row = next(f for f in report["findings"] if f["level"] == "team_totals" and f["key"] == (401934095, 108))
    assert row["issues"] == ["overcount"]
    for field in ("completions", "touchdowns", "third_down_opportunities", "third_down_conversions"):
        assert row["team_minus_players"][field] < 0


def test_position_expectation_does_not_treat_unreported_inputs_as_zero(frames):
    # Reproduce a bad join carrying the entire offense's third-down line onto one player.
    offense = frames["team"].filter(pos_team_id=108).row(0, named=True)
    players = (
        frames["player"]
        .filter(player_id=5174080)
        .with_columns(pl.lit(offense[field]).alias(field) for field in offense if field.startswith("third_down_"))
    )
    frames["player"] = players
    group = players.drop("player_name", "player_id")
    frames["position_group"] = group.with_columns(third_down_expected=pl.col("third_down_expected") + 0.1)

    def issues():
        findings = usage.audit(2026, **frames)["findings"]
        return [issue for finding in findings if finding["level"] == "position_totals" for issue in finding["issues"]]

    assert "third_down_expected" in issues()
    frames["player"] = players.with_columns(third_down_expected=pl.lit(None))
    assert "incomplete_third_down_expected" in issues()


def test_zone_successes_failures_and_trips_are_bounded_by_plays(frames):
    team = frames["team"].filter(pos_team_id=108).row(0, named=True)
    assert "so_plays" in usage._zone_plays({**team, "so_plays": team["plays"] + 1})
    assert "rz_trips" in usage._zone_plays({**team, "rz_trips": team["rz_plays"] + 1})
    for wins, inner in ((0, team["rz_plays"]), (team["so_plays"], 0)):
        assert "rz_success_balance" in usage._zone_plays({**team, "so_successes": wins, "rz_successes": inner})


@pytest.mark.parametrize(
    "count,metric",
    [
        ("rushes", "rush_yards"),
        ("rushes", "rush_epa"),
        ("targets", "target_epa"),
        ("receptions", "receiving_yards"),
    ],
)
def test_unused_roles_cannot_earn_yards_or_epa(frames, count, metric):
    player = frames["player"].row(0, named=True)
    player.update({count: 0, metric: -1.0})
    assert metric + "_without_" + count in usage._efficiency(player, False)


@pytest.mark.parametrize("level", ["player", "position_group"])
def test_orphan_credit_keeps_local_rate_and_volume_findings(frames, level):
    frames["team"] = frames["team"].filter(pl.col("pos_team_id") != 108)
    frames[level] = frames[level].with_columns(opportunities=pl.lit(999), success_rate=pl.lit(float("nan")))
    report = usage.audit(2026, **frames)
    row = next(f for f in report["findings"] if f["level"] == level and f["key"][:2] == (401934095, 108))
    assert {"missing_team", "opportunities", "success_rate"} <= set(row["issues"])
    json.dumps(report, allow_nan=False)
