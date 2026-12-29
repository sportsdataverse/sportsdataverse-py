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
