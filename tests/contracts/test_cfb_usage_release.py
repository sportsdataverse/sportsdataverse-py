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
