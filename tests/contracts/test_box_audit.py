"""Regression evidence from published 2026 basketball and NCAA baseball games."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.validation import box_audit as qa
from tools.validation import box_audit_summary, box_report
from tools.validation.box_audit_summary import summarize
from tools.validation.checks import boxscore_parity_bball as bb

FIX = Path(__file__).parent / "fixtures/bball_box_parity"


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_detail_keeps_existing_rates(league, tmp_path, monkeypatch):
    monkeypatch.setenv("SDV_VALIDATION_BBALL_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("SDV_BOX_AUDIT_DIR", raising=False)
    for t in ("team_box", "player_box"):
        path = tmp_path / league / t
        path.mkdir(parents=True)
        shutil.copy(FIX / f"{league}_{t}.parquet", path / f"{t}_2026.parquet")
    plays = pl.read_parquet(FIX / f"{league}_pbp.parquet").select(bb.pbp_columns(league))
    baseline = bb.measure_frame(plays, league)
    monkeypatch.setenv("SDV_BOX_AUDIT_DIR", str(tmp_path))
    assert_frame_equal(bb.measure_frame(plays, league), baseline)
    team = pl.read_parquet(tmp_path / f"ESPN {league}-team.parquet")
    player = pl.read_parquet(tmp_path / f"ESPN {league}-player.parquet")
    assert team.height and "player_id" in player
    inactive = pl.read_parquet(FIX / f"{league}_player_box.parquet").filter(pl.col("did_not_play"))
    keys = ["game_id", "team_id", "player_id"]
    assert player.join(inactive.rename({"athlete_id": "player_id"}), on=keys).is_empty()
    monkeypatch.setattr(bb, "read_box", lambda *_: None)
    bb.measure_frame(plays, league)
    assert not list(tmp_path.glob(f"ESPN {league}-*"))
    if league == "wbb":
        assert set(
            team.filter((pl.col("game_id") == 401806600) & (pl.col("stat") == "fgm"))
            .select("official", "rebuilt")
            .rows()
        ) == {("25", "33"), ("20", "25")}
    if league == "mbb":
        assert player.filter((pl.col("game_id") == 401823340) & (pl.col("team_id") == 3155)).height


def test_partial_and_duplicate_rows_never_pass_as_zero(tmp_path, capsys):
    data = pl.read_parquet(FIX / "mbb_team_box.parquet").select("game_id", "team_id", "team_score")
    one = data.head(1)
    stats = ["team_score"]
    assert qa.audit(data, data, stats).is_empty()
    assert qa.audit(data.clear(), data, stats)["kind"].to_list() == ["missing_rebuilt_row"] * data.height
    problems = qa.audit(pl.concat([data, one]), data, stats)
    assert problems["kind"].to_list() == ["duplicate_rebuilt_key"]
    assert qa.audit(data, pl.concat([data, one]), stats)["kind"].to_list() == ["duplicate_official_key"]
    assert (
        "invalid_rebuilt_key"
        in qa.audit(data.with_columns(team_id=pl.lit(None, dtype=data.schema["team_id"])), data, stats)["kind"]
    )
    with pytest.raises(ValueError):
        qa.audit(data.clear(), data.clear(), stats)
    for key in ("team_score", "team_id"):
        with pytest.raises(pl.exceptions.PolarsError):
            qa.audit(data.drop(key), data, stats)
    qa.review(tmp_path, "ESPN mbb", "team", data, data.drop("team_score"), stats)
    assert "Not validated" in "\n".join(summarize(tmp_path))
    assert "ESPN mbb-team was not validated" in capsys.readouterr().out


def test_missing_from_both_and_unusable_counts(tmp_path):
    df = pl.read_parquet(FIX / "wbb_team_box.parquet").select("game_id", "team_id", "team_score")
    game = df.filter(pl.col("game_id") == 401806600)
    schedule = df.select("game_id").unique()
    for name, frame in [("box", game), ("schedule", schedule)]:
        frame.write_parquet(tmp_path / f"{name}.parquet")
    out = tmp_path / "issues.parquet"
    args = [
        "--official",
        str(tmp_path / "box.parquet"),
        "--rebuilt",
        str(tmp_path / "box.parquet"),
        "--expected",
        str(tmp_path / "schedule.parquet"),
        "--stats",
        "team_score",
        "--out",
        str(out),
    ]
    assert qa.main(args) == 1
    rows = pl.read_parquet(out)
    assert set(rows["game_id"]) == {401805000}
    assert set(rows["kind"]) == {"missing_rebuilt_game", "missing_official_game"}
    with pytest.raises(SystemExit):
        qa.main(args)
    with pytest.raises(ValueError):
        qa.audit(df, df, ["team_score"], expected=df)
    for value, kind in [
        (None, "unreported_rebuilt"),
        (float("nan"), "invalid_count"),
        (float("inf"), "invalid_count"),
        ("", "invalid_count"),
    ]:
        bad = game.with_columns(team_score=pl.lit(value))
        assert (
            qa.audit(bad, df, ["team_score"]).filter(pl.col("game_id") == 401806600)["kind"].to_list()
            == [kind] * game.height
        )


def test_real_zero_with_no_player_row_is_not_graded_as_an_observation(tmp_path):
    df = (
        pl.read_parquet(FIX / "nba_player_box.parquet")
        .filter((pl.col("points").cast(pl.Int64) == 0) & ~pl.col("did_not_play"))
        .rename({"athlete_id": "player_id"})
    )
    assert df.height
    qa.review(tmp_path, "ESPN nba", "player", df.clear(), df, ["points"])
    report = json.loads((tmp_path / "ESPN nba-player.json").read_text())
    assert report["counts"] == {"missing_rebuilt_row": df.height}


def test_broken_detail_does_not_suppress_the_remaining_sources(tmp_path, capsys):
    data = pl.read_parquet(FIX / "nba_team_box.parquet")
    bad = tmp_path / "bad"
    bad.touch()
    with qa.optional_detail("ESPN nba", "team"):
        qa.review(bad, "ESPN nba", "team", data, data, ["team_score"])
    qa.review(tmp_path, "NBA.com", "team", data, data.clear(), ["team_score"])
    assert pl.read_parquet(tmp_path / "NBA.com-team.parquet")["kind"].unique().to_list() == ["missing_official_row"]
    (tmp_path / "NBA.com-team.json").write_text(json.dumps({"counts": None}))
    wbb = pl.read_parquet(FIX / "wbb_team_box.parquet")
    qa.review(tmp_path, "ESPN wbb", "team", wbb, wbb, ["team_score"])
    assert any("ESPN wbb | team | 4 | 4 | 0" in line for line in summarize(tmp_path))
    assert "NBA.com-team was not validated" in capsys.readouterr().out


def test_weekly_nfl_partial_passing_line(tmp_path, monkeypatch):
    # 2026 public ESPN player_box b6a23850f7e0 and play_by_play bf7eff5b499d.
    # Preserve category absence separately from a present line with generic stat_1..7.
    capture = json.loads((FIX.parent / "nfl_box_audit.json").read_text())
    lines = pl.DataFrame(capture["raw"], schema_overrides={"completions/passingAttempts": pl.String})
    rebuilt = pl.DataFrame(capture["rebuilt"])
    monkeypatch.setattr(box_report.src, "espn_nfl_box", lambda _: (None, rebuilt))
    name = "ESPN NFL players"
    monkeypatch.setattr(box_report, "SOURCES", {name: box_report.SOURCES[name]})
    monkeypatch.setattr(
        box_report,
        "_load",
        lambda *_: box_report.SourceBatch(season=2026, frames=[pl.DataFrame(), lines], newest=2026, inputs=[]),
    )
    assert box_report.main(["--out", str(tmp_path / "summary.json"), "--audit-dir", str(tmp_path)]) == 0
    assert "levels" in json.loads((tmp_path / "summary.json").read_text())["sources"][name]
    rows = pl.read_parquet(tmp_path / f"{name}-player.parquet")
    missing = rows.filter(pl.col("kind") == "unreported_official")
    assert set(missing["player_id"]) == {3044720}
    assert set(missing["stat"]) == {"completions", "pass_attempts", "pass_yards", "pass_tds", "interceptions"}
    rush = rows.filter((pl.col("stat") == "rush_yards") & (pl.col("player_id") == 4696044))
    assert rush.select("official", "rebuilt").rows() == [("65", "66")]
    lines = lines.with_columns(rushingYards=pl.lit("??"))
    box_report.main(["--out", str(tmp_path / "summary.json"), "--audit-dir", str(tmp_path)])
    rows = pl.read_parquet(tmp_path / f"{name}-player.parquet")
    assert rows.filter(kind="invalid_count", official="??").height
    assert "error" in json.loads((tmp_path / "summary.json").read_text())["sources"][name]

    def failed(*args):
        raise OSError

    monkeypatch.setattr(box_report, "_load", failed)
    box_report.main(["--out", str(tmp_path / "summary.json"), "--audit-dir", str(tmp_path)])
    assert not list(tmp_path.glob(f"{name}-*"))


def test_whole_key_missing_and_no_games_on_either_side():
    box = pl.read_parquet(FIX / "mbb_team_box.parquet")
    finals = box.select("game_id").unique()
    for key in ["game_id", "team_id"]:
        broken = box.with_columns(pl.lit(None).alias(key))
        report = qa.audit(broken, box, ["team_score"], expected=finals)
        assert report.filter(pl.col("kind") == "invalid_rebuilt_key").height == box.height
        assert "invalid_official_key" in qa.audit(box, broken, ["team_score"])["kind"]
    rows = qa.audit(box.clear(), box.clear(), ["team_score"], expected=finals)
    assert rows.height == 2 * finals.height
    assert set(rows["kind"]) == {"missing_rebuilt_game", "missing_official_game"}


def test_present_game_with_unusable_keys_and_one_sided_counts():
    df = pl.read_parquet(FIX / "wbb_team_box.parquet")
    finals = df.select("game_id").unique()
    for bad in (pl.concat([df, df]), df.with_columns(team_id=pl.lit(None))):
        findings = qa.audit(bad, df, ["team_score"], expected=finals)
        assert findings.height and "missing_rebuilt_game" not in findings["kind"]
    bad = df.with_columns(team_score=pl.lit("??"))
    for left, right in [(bad, df.clear()), (df.clear(), bad)]:
        issues = qa.audit(left, right, ["team_score"])
        assert issues.filter(kind="invalid_count").height == df.height


def test_ids_preserve_type_and_summary_identifies_attempt(tmp_path, monkeypatch):
    df = pl.read_parquet(FIX / "wbb_team_box.parquet")
    text = df.with_columns(game_id=pl.col("game_id").cast(pl.String))
    with pytest.raises(TypeError, match="game_id types differ"):
        qa.audit(df, text, ["team_score"])
    with pytest.raises(TypeError, match="schedule game_id"):
        qa.audit(df, df, ["team_score"], expected=text.select("game_id").unique())
    monkeypatch.setenv("GITHUB_RUN_ID", "52108383619")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.setenv("SDV_BOX_DELIVERED", "true")
    assert "box-audit-52108383619-2" in "\n".join(summarize(tmp_path))
    monkeypatch.setenv("SDV_BOX_DELIVERED", "false")
    undelivered = "\n".join(summarize(tmp_path))
    assert "No detail upload confirmed" in undelivered
    assert "box-audit-52108383619-2" not in undelivered


def test_verified_details_cannot_turn_partial_data_into_a_clean_week(tmp_path, monkeypatch, capsys):
    from tools.validation import box_audit_summary

    data = pl.read_parquet(FIX / "nba_team_box.parquet")
    qa.review(tmp_path, "ESPN nba", "team", data.slice(1), data, ["team_score"])
    path = tmp_path / "ESPN nba-team.json"
    raw = json.loads(path.read_bytes())
    rows = (tmp_path / "ESPN nba-team.parquet").read_bytes()
    assert qa.verified_detail(raw, rows, "team", "ESPN nba-team")[1] == {"missing_rebuilt_row": 1}
    for invalid in (
        dict(raw, counts={}),
        dict(raw, official=True),
        dict(raw, rebuilt=-1),
        {k: v for k, v in raw.items() if k != "sha256"},
        dict(raw, sha256=""),
        dict(raw, error="OSError"),
    ):
        path.write_text(json.dumps(invalid))
        assert any("ESPN nba | team | | | Not validated" in line for line in box_audit_summary.summarize(tmp_path))
    path.write_text(json.dumps(raw))
    qa.review(tmp_path, "ESPN nba", "team", data.slice(0, data.height - 1), data, ["team_score"])
    other = (tmp_path / "ESPN nba-team.parquet").read_bytes()
    with pytest.raises(ValueError, match="digest"):
        qa.verified_detail(raw, other, "team", "ESPN nba-team")
    (tmp_path / "ESPN nba-team.parquet").write_bytes(rows[:25])
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    assert box_audit_summary.main([str(tmp_path), "--require-complete"]) == 2
    captured = capsys.readouterr().out
    assert "ESPN nba-team was not validated" in captured
    assert "\n| ESPN nba | team | | | Not validated |\n" in captured


def test_suffix_alignment_preserves_collisions_and_mismatches():
    # Six complete games projected from ncaa_baseball_{pbp,player_stats}_2026
    # (batting category only). Keep all peers, even those with no steals.
    plays = pl.read_parquet(FIX.parent / "ncaa_suffix_plays.parquet")
    stats = pl.read_parquet(FIX.parent / "ncaa_suffix_stats.parquet")
    ours, ref, _ = box_report._college_baseball(plays, stats)["player"]
    _, previous = box_report.src.ncaa_baseball_box(plays)
    assert_frame_equal(ours.drop("player_id"), previous.drop("player_id"), check_row_order=False)
    keys = ["game_id", "team_id", "player_id"]
    assert not ours.select(keys).is_duplicated().any()
    matched = ours.join(ref, on=keys, suffix="_official")
    for team, player, total in [("Milwaukee", "hadleyvi", 1), ("UCF", "smith", 1), ("UNLV", "burns", 3)]:
        linked = matched.filter((pl.col("team_id") == team) & (pl.col("player_id") == player))
        assert linked["sb"].sum() == linked["sb_official"].sum() == total
    assert set(
        ours.filter((pl.col("team_id") == "Memphis") & pl.col("player_id").str.starts_with("smith"))["player_id"]
    ) == {"smith", "smithiv"}
    assert matched.filter(pl.col("player_id") == "jamie").select("sb", "sb_official").rows() == [(1, 2)]
    assert matched.filter(pl.col("player_id") == "soukup").select("sf", "sf_official").rows() == [(0, 1)]


def test_runner_only_collision_blocks_suffix_link():
    # Corrupt one captured scoring list with a different given name. The
    # aggregate already owns the run, so moving the whole line would be unsafe.
    plays = pl.read_parquet(FIX.parent / "ncaa_suffix_plays.parquet")
    stats = pl.read_parquet(FIX.parent / "ncaa_suffix_stats.parquet")
    collision = plays.with_columns(
        scoring_runners=pl.when((pl.col("batting") == "UCF") & (pl.col("scoring_runners").list.first() == "Rogers,JD"))
        .then(pl.lit(["SmithIII,JD"]))
        .otherwise(pl.col("scoring_runners"))
    )
    ours, _, _ = box_report._college_baseball(collision, stats)["player"]
    names = ours.filter((pl.col("team_id") == "UCF") & pl.col("player_id").str.starts_with("smith"))
    assert names.select("player_id", "r").rows() == [("smithiii", 1)]


def test_weekly_coverage_separates_discrepancies(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    data = pl.read_parquet(FIX / "wbb_team_box.parquet")
    qa.review(tmp_path, "ESPN wbb", "team", data.slice(1), data, ["team_score"])
    args = [str(tmp_path), "--fail-on-findings"]
    assert box_audit_summary.main(args) == 1
    out = capsys.readouterr().out
    assert "Validated 1/" in out and "Levels with discrepancies: 1. Findings: 1." in out
    assert box_audit_summary.main([*args, "--require-complete"]) == 2
    assert box_audit_summary.main(args[:1]) == 0
    path = tmp_path / "ESPN wbb-team.json"
    raw = path.read_text()
    path.write_text('{"counts": {},' + raw.lstrip()[1:])
    assert "Validated 0/" in "\n".join(summarize(tmp_path))


def test_finding_labels_cannot_add_summary_rows(tmp_path):
    data = pl.read_parquet(FIX / "wbb_team_box.parquet")
    qa.review(tmp_path, "ESPN wbb", "team", data.slice(1), data, ["team_score"])
    path = tmp_path / "ESPN wbb-team.parquet"
    bad = pl.read_parquet(path).with_columns(kind=pl.lit("bad|label"))
    info = json.loads(path.with_suffix(".json").read_bytes())
    info["counts"] = qa.save(path, bad)
    info["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_suffix(".json").write_text(json.dumps(info))
    table = "\n".join(summarize(tmp_path))
    assert "bad|label" not in table and "Validated 0/" in table


@pytest.mark.parametrize("fault", ["grain", "id_type", "missing_id", "unexpected_kind", "false_invalid", "field_type"])
def test_rehashed_weekly_detail_needs_the_correct_grain(tmp_path, fault):
    import hashlib

    data = pl.read_parquet(FIX / "nba_team_box.parquet")
    qa.review(tmp_path, "ESPN nba", "team", data.slice(1), data, ["team_score"])
    detail = tmp_path / "ESPN nba-team.parquet"
    summary = json.loads(detail.with_suffix(".json").read_bytes())
    rows = pl.read_parquet(detail)
    if fault == "grain":
        rows = rows.with_columns(player_id=pl.lit(None, dtype=pl.Int64))
    elif fault == "id_type":
        rows = rows.with_columns(pl.col("game_id").cast(pl.Float64))
    elif fault == "missing_id":
        rows = rows.with_columns(team_id=pl.lit(None, dtype=rows.schema["team_id"]))
    elif fault == "field_type":
        rows = rows.with_columns(pl.col("official").cast(pl.Int32))
    else:
        kind = "invalid_rebuilt_key" if fault == "false_invalid" else "unrecognized"
        rows = rows.with_columns(kind=pl.lit(kind))
        summary["counts"] = {kind: 1}
    rows.write_parquet(detail)
    raw = detail.read_bytes()
    summary["sha256"] = hashlib.sha256(raw).hexdigest()
    with pytest.raises((ValueError, TypeError)):
        qa.verified_detail(summary, raw, "team", "ESPN nba-team")


@pytest.fixture
def weekly_difference(tmp_path):
    data = pl.read_parquet(FIX / "nba_team_box.parquet")
    shifted = data.with_columns(team_score=pl.col("team_score") + 1)
    qa.review(tmp_path, "ESPN nba", "team", shifted, data, ["team_score"])
    rows = pl.read_parquet(tmp_path / "ESPN nba-team.parquet")
    assert rows.height == data.height
    return rows


@pytest.mark.parametrize(
    ("kind", "value", "stat"),
    [
        ("difference", None, "team_score"),
        ("difference", "NaN", "team_score"),
        ("difference", "1.5", "team_score"),
        ("difference", "1", " "),
        ("missing_official_row", "2", None),
        ("unreported_official", "1", "team_score"),
        ("unreported_rebuilt", "1", "team_score"),
    ],
)
def test_value_shape_cannot_contradict_finding(weekly_difference, kind, value, stat):
    rows = weekly_difference.with_columns(
        kind=pl.lit(kind), rebuilt=pl.lit(value, dtype=pl.String), stat=pl.lit(stat, dtype=pl.String)
    )
    with pytest.raises(ValueError):
        qa._weekly_values(rows, "nba")


def test_equal_count_with_different_format_is_not_a_difference(weekly_difference):
    qa._weekly_values(weekly_difference, "nba")
    with pytest.raises(ValueError, match="invalid difference"):
        qa._weekly_values(weekly_difference.with_columns(rebuilt=pl.col("official") + ".0"), "nba")


def test_game_impact_separates_duplicate_and_unidentified_findings(weekly_difference):
    first = weekly_difference.head(1)
    lost = first.with_columns(kind=pl.lit("missing_rebuilt_row"))
    rows = pl.concat([first, first, lost, first.with_columns(game_id=pl.lit(None, dtype=first.schema["game_id"]))])
    assert box_audit_summary._impact(rows) == dict(
        games=1, unidentified=1, missing_rows=1, different_values=1, max_findings=3
    )
    assert not any(box_audit_summary._impact(rows.clear()).values())
    assert box_audit_summary._impact(rows.with_columns(game_id=pl.lit(" ")))["unidentified"] == 4


def test_step_summary_retains_verified_game_impact(tmp_path):
    data = pl.read_parquet(FIX / "mbb_team_box.parquet")
    qa.review(tmp_path, "ESPN mbb", "team", data.slice(1), data, ["team_score"])
    lines = summarize(tmp_path)
    assert "| ESPN mbb | team | 1 | 0 | 1 | 0 | 1 |" in lines


def test_measured_differences_preserve_opposing_errors_with_zero_net(weekly_difference):
    one = weekly_difference.head(1)
    reverse = one.with_columns(rebuilt=pl.col("official"), official=pl.col("rebuilt"))
    unknown = one.with_columns(kind=pl.lit("unreported_rebuilt"), rebuilt=pl.lit(None, dtype=pl.String))
    movement = box_audit_summary._movement(pl.concat([one, reverse, unknown]))
    assert movement == {"team_score": dict(above=1, below=1, net=0, absolute=2, largest=1)}
    assert not box_audit_summary._movement(unknown)
    lines = box_audit_summary._differences("NBA", "team", {"bad|label": movement["team_score"]})
    assert "(see details)" in lines[0] and "bad" not in lines[0]


def test_single_game_summary_keeps_signed_direction(tmp_path):
    data = pl.read_parquet(FIX / "wbb_team_box.parquet")
    shifted = pl.concat([data.head(1).with_columns(team_score=pl.col("team_score") - 3), data.slice(1)])
    qa.review(tmp_path, "ESPN wbb", "team", shifted, data, ["team_score"])
    assert "| ESPN wbb | team | team_score | 0 | 1 | -3 | 3 | 3 |" in summarize(tmp_path)


def test_opposing_player_gaps_are_grouped_by_game_side_and_stat(tmp_path):
    data = (
        pl.read_parquet(FIX / "nba_player_box.parquet")
        .filter(~pl.col("did_not_play"))
        .select("game_id", "team_id", player_id=pl.col("athlete_id"), points=pl.col("points").cast(pl.Int64))
    )
    side = data.filter(pl.col("points") > 2)
    side = side.filter((pl.col("game_id") == side["game_id"][0]) & (pl.col("team_id") == side["team_id"][0])).head(3)
    assert side.height == 3
    rebuilt = side.with_columns(points=pl.col("points") + pl.Series([1, -1, 0]))
    qa.review(tmp_path, "ESPN nba", "player", rebuilt, side, ["points"])
    rows = pl.read_parquet(tmp_path / "ESPN nba-player.parquet")
    assert box_audit_summary._offsets(rows) == dict(
        games=1, sides=1, fully_offset=1, partially_offset=0, player_differences=2
    )
    with pytest.raises(ValueError, match="repeated player measurement"):
        box_audit_summary._offsets(pl.concat([rows, rows]))
    assert "| ESPN nba | 1 | 1 | 1 | 0 | 2 |" in summarize(tmp_path)
    for key in ("game_id", "team_id", "stat"):
        changed = rows.tail(1).with_columns(pl.lit("other").alias(key))
        assert not box_audit_summary._offsets(pl.concat([rows.head(1), changed], how="vertical_relaxed"))["games"]
    partial = side.with_columns(points=pl.col("points") + pl.Series([1, -2, 0]))
    diff = qa.audit(partial, side, ["points"], player=True)
    assert box_audit_summary._offsets(diff)["partially_offset"] == 1


def test_json_summary_retains_partial_evidence_without_overwriting_it(tmp_path, monkeypatch):
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    data = pl.read_parquet(FIX / "nba_team_box.parquet")
    qa.review(tmp_path, "ESPN nba", "team", data.slice(1), data, ["team_score"])
    report = tmp_path / "receipt.json"
    args = [str(tmp_path), "--json-out", str(report)]
    assert box_audit_summary.main([*args, "--require-complete"]) == 2
    saved = report.read_bytes()
    result = json.loads(saved)
    assert result["version"] == 1 and result["complete"] is False
    assert (result["checked"], result["unverified"], result["affected"], result["findings"]) == (1, 18, 1, 1)
    assert result["levels"]["ESPN wbb-player"] == {"verified": False}
    table = result["levels"]["ESPN nba-team"]
    assert table["verified"] and table["impact"]["missing_rows"] == 1
    assert not table["opposing"] and not table["differences"]
    assert table["official"] == data.height and table["rebuilt"] == data.height - 1
    qa.review(tmp_path, "ESPN nba", "team", data, data, ["team_score"])
    assert box_audit_summary.main(args) == 2 and report.read_bytes() == saved


def test_offline_digest_and_inventory_before_summary(tmp_path, monkeypatch):
    import zipfile

    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(box_audit_summary, "SOURCES", {})
    monkeypatch.setattr(box_audit_summary, "ESPN_BASKETBALL", ("ESPN nba",))
    folder = tmp_path / "tables"
    folder.mkdir()
    for level in ("team", "player"):
        data = pl.read_parquet(FIX / f"nba_{level}_box.parquet")
        if level == "player":
            data = data.with_columns(player_id=pl.col("athlete_id"))
        qa.review(folder, "ESPN nba", level, data.slice(1), data, ["team_score"])
    path = tmp_path / "weekly.zip"
    with zipfile.ZipFile(path, "w") as bundle:
        for table in folder.iterdir():
            bundle.write(table, table.name)
    report = tmp_path / "report.json"
    base = [str(path), "--require-complete", "--fail-on-findings", "--json-out", str(report)]
    assert box_audit_summary.main(base) == 2
    base.append("--archive-sha256")
    for wrong in ("", "a" * 64, "zz"):
        assert box_audit_summary.main([*base, wrong]) == 2
        assert not report.exists()
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert box_audit_summary.main([*base, digest.upper()]) == 1
    result = json.loads(report.read_bytes())
    assert result["archive_sha256"] == digest and result["complete"] and result["checked"] == 2
    with zipfile.ZipFile(path, "a") as bundle:
        bundle.writestr("nested/foo", b"")
    assert box_audit_summary.main([str(path), "--archive-sha256", hashlib.sha256(path.read_bytes()).hexdigest()]) == 2
    assert not (tmp_path / "nested").exists()


def test_case_receipts_separate_directions_and_preserve_keys(weekly_difference):
    rows = weekly_difference.with_columns(game_id=pl.col("game_id").cast(pl.String).str.pad_start(15, "0"))
    rows = pl.concat([rows.head(1).with_columns(rebuilt=pl.lit("-1")), rows.slice(1)])
    cases = box_audit_summary._cases(rows)
    assert cases == box_audit_summary._cases(rows.reverse())
    pair = cases["team_score"]
    assert pair["above"]["gap"] == 1 and pair["below"]["gap"] < 0
    assert pair["below"]["game_id"] == rows["game_id"][0]
    assert pair["below"]["official"] == int(rows["official"][0])
    assert pair["below"]["rebuilt"] == -1 and "player_id" not in pair["above"]
    assert not box_audit_summary._cases(rows.clear())
    with pytest.raises(ValueError, match="duplicate measurement"):
        box_audit_summary._cases(pl.concat([rows, rows]))


def test_missing_lines_preserve_direction_and_grain():
    box = pl.read_parquet(FIX / "nba_player_box.parquet").with_columns(player_id=pl.col("athlete_id"))
    side = box.filter(
        (pl.col("game_id") == box["game_id"][0]) & (pl.col("team_id") == box["team_id"][0]) & (pl.col("points") > 0)
    ).head(4)
    assert side.height == 4
    change = side.slice(1).with_columns(points=pl.col("points") + 1)
    rows = qa.audit(change, side.head(3), ["points"], player=True)
    result = box_audit_summary._coverage(rows)
    assert result["both_directions"] == result["balanced"] == result["also_measured"] == 1
    assert result["examples"][0]["official_only"] == result["examples"][0]["rebuilt_only"] == 1
    partial = box_audit_summary._coverage(qa.audit(side.head(1), side, ["points"], player=True))
    assert partial["balanced"] == 0 and partial["examples"][0]["official_only"] == 3
    with pytest.raises(ValueError, match="repeated missing identity"):
        box_audit_summary._coverage(pl.concat([rows, rows]))


def test_attribution_uses_smaller_magnitude_and_reports_residual():
    box = pl.read_parquet(FIX / "nba_player_box.parquet").with_columns(player_id=pl.col("athlete_id"))
    side = box.filter(
        (pl.col("game_id") == box["game_id"][0]) & (pl.col("team_id") == box["team_id"][0]) & (pl.col("points") > 2)
    ).head(3)
    rebuilt = side.with_columns(points=pl.col("points") + pl.Series([3, -2, 1]))
    rows = qa.audit(rebuilt, side, ["points"], player=True)
    result = box_audit_summary._attribution(rows)["points"]
    assert result["larger_groups"] == 1 and result["pairs"] == 0 and result["offset"] == 2
    example = result["examples"][0]
    assert example["net"] == 2 and example["player_count"] == 3
    assert [v["gap"] for v in example["players"]] == [3, -2, 1]
    assert result == box_audit_summary._attribution(rows.reverse())["points"]
    assert not box_audit_summary._attribution(rows.head(1))


def test_linked_differences_require_both_levels_and_exact_stat():
    box = pl.read_parquet(FIX / "nba_player_box.parquet").with_columns(player_id=pl.col("athlete_id"))
    side = box.filter(
        (pl.col("game_id") == box["game_id"][0]) & (pl.col("team_id") == box["team_id"][0]) & (pl.col("points") > 2)
    ).head(3)
    team = side.group_by("game_id", "team_id").agg(pl.col("points").sum())
    teams = qa.audit(team.with_columns(points=pl.col("points") + 1), team, ["points"])
    rebuilt = side.head(2).with_columns(points=pl.col("points") + pl.Series([1, -1]))
    players = qa.audit(rebuilt, side, ["points"], player=True)
    result = box_audit_summary._linked(teams, players)["points"]
    assert result["shared"] == result["with_gaps"] == 1 and not result["aligned"]
    assert result["examples"][0]["residual"] == 1 and result["examples"][0]["player_gap"] == 0
    assert not box_audit_summary._linked(teams, players.clear())
    assert not box_audit_summary._linked(teams.with_columns(stat=pl.lit("fga")), players)


def test_detail_exclusivity_respects_companion_diagnostics(weekly_difference):
    keys = ["game_id", "team_id"]
    row = weekly_difference.head(1)

    def kind(tag):
        return row.with_columns(
            kind=pl.lit(tag), stat=pl.lit(None, dtype=pl.String) if tag.endswith(("_row", "_key")) else pl.col("stat")
        )

    def check(*rows):
        qa._weekly_consistency(pl.concat(rows), keys, "NBA")

    with pytest.raises(ValueError, match="repeated"):
        check(row, row)
    with pytest.raises(ValueError, match="conflicting"):
        check(row, kind("unreported_rebuilt"))
    with pytest.raises(ValueError, match="excluded"):
        check(row, kind("duplicate_official_key"))
    with pytest.raises(ValueError, match="structural"):
        check(kind("missing_official_row"), kind("missing_rebuilt_row"))
    check(kind("duplicate_rebuilt_key"), kind("duplicate_official_key"))
    check(kind("missing_official_row"), kind("invalid_count"))
    check(kind("invalid_official_key"), kind("invalid_official_key"))
    check(kind("unreported_official"), kind("invalid_count"))


def _weekly_zip(tmp_path, monkeypatch, tag, mutate=False):
    import zipfile

    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    monkeypatch.setattr(box_audit_summary, "SOURCES", {})
    monkeypatch.setattr(box_audit_summary, "ESPN_BASKETBALL", ("ESPN nba",))
    folder = tmp_path / tag
    folder.mkdir()
    path = folder.with_suffix(".zip")
    for level in ("player", "team"):
        data = pl.read_parquet(FIX / f"nba_{level}_box.parquet")
        if level == "player":
            data = data.with_columns(player_id=pl.col("athlete_id"))
        changed = data.slice(1) if mutate else data
        qa.review(folder, "ESPN nba", level, changed, data, ["team_score"])
    with zipfile.ZipFile(path, "w") as bundle:
        for f in folder.iterdir():
            bundle.write(f, f.name)
    return str(path), hashlib.sha256(path.read_bytes()).hexdigest()


def test_offline_comparison_tracks_coverage_and_verifies_both_inputs(tmp_path, monkeypatch):
    first, h1 = _weekly_zip(tmp_path, monkeypatch, "a")
    second, h2 = _weekly_zip(tmp_path, monkeypatch, "b", True)
    out = tmp_path / "review.json"
    base = [second, "--archive-sha256", h2, "--json-out", str(out), "--baseline-zip", first]
    assert box_audit_summary.main(base) == 2
    assert box_audit_summary.main([*base, "--baseline-sha256", h2]) == 2
    assert not out.exists()
    assert box_audit_summary.main([*base, "--baseline-sha256", h1, "--fail-on-findings"]) == 1
    current = json.loads(out.read_bytes())
    comparison = current["comparison"]
    assert comparison["baseline_sha256"] == h1
    t = comparison["levels"]["ESPN nba-team"]
    assert not t["same_detail"] and t["rebuilt_change"] == -1 and not t["official_change"]
    assert t["findings_change"] == t["by_kind"]["missing_rebuilt_row"] == 1
    assert t["identities"]["new"] == 1 and not t["excluded_before"]
    for old, new in ((False, True), (True, False)):
        with pytest.raises(ValueError, match="complete"):
            box_audit_summary._comparison(dict(current, complete=old), dict(current, complete=new))


def test_same_total_can_hide_identity_turnover(weekly_difference):
    before = box_audit_summary._records(weekly_difference.slice(0, 3))
    modified = weekly_difference.slice(1, 3).with_columns(
        rebuilt=pl.when(pl.int_range(pl.len()) == 0).then(pl.lit("999")).otherwise(pl.col("rebuilt"))
    )
    after = box_audit_summary._records(modified)
    diff = box_audit_summary._turnover(before, after)
    assert diff["new"] == diff["no_longer_seen"] == diff["changed"] == diff["unchanged"] == 1
    assert diff["examples"]["changed"][0]["after"]["rebuilt"] == "999"
    assert not box_audit_summary._records(weekly_difference.with_columns(kind=pl.lit("invalid_official_key")))
    assert box_audit_summary._turnover(before, before)["unchanged"] == 3


def test_select_game_retains_global_verdict(tmp_path, monkeypatch):
    archive, digest = _weekly_zip(tmp_path, monkeypatch, "game", True)
    box = pl.read_parquet(FIX / "nba_team_box.parquet")
    game = str(box["game_id"][0])
    output = tmp_path / "review.json"
    args = [archive, "--archive-sha256", digest, "--fail-on-findings", "--json-out", str(output), "--game-id", game]
    assert box_audit_summary.main(args) == 2 and not output.exists()
    assert box_audit_summary.main([*args, "--source", "ESPN nba"]) == 1
    result = json.loads(output.read_bytes())
    assert result["game"]["game_id"] == game
    assert result["game"]["levels"]["team"][0]["kind"] == "missing_rebuilt_row"
    assert result["game"]["levels"]["team"][0]["official"] is None
    assert result["game"]["matched"] >= 1
    other = tmp_path / "other.json"
    assert (
        box_audit_summary.main(
            [
                archive,
                "--archive-sha256",
                digest,
                "--fail-on-findings",
                "--json-out",
                str(other),
                "--source",
                "ESPN nba",
                "--game-id",
                "0" + game,
            ]
        )
        == 1
    )
    absent = json.loads(other.read_bytes())
    assert not absent["game"]["matched"] and absent["findings"] == result["findings"]


def _finals(league, box):
    return (
        pl.read_csv(FIX / "readback_finals.csv")
        .filter(pl.col("league") == league)
        .with_columns(
            pl.col("game_id").cast(box.schema["game_id"]), pl.col("home_id", "away_id").cast(box.schema["team_id"])
        )
    )


@pytest.mark.parametrize("league", ["nba", "wnba", "mbb", "wbb"])
def test_matchups_reveal_shared_omissions(league):
    data = pl.read_parquet(FIX / f"{league}_team_box.parquet")
    schedule = _finals(league, data)

    def compare(frame, ref=schedule):
        return qa.audit(frame, frame, ["team_score"], expected=ref, matchups=True)

    assert compare(data).is_empty()
    blank = compare(data.with_columns(team_id=pl.lit(None)))
    assert {"invalid_official_key", "invalid_rebuilt_key", "missing_official_team", "missing_rebuilt_team"} <= set(
        blank["kind"]
    )
    assert set(compare(data.slice(1))["kind"]) == {"missing_official_team", "missing_rebuilt_team"}
    damaged = data.with_columns(team_id=pl.col("team_id") + 100000)
    assert "unexpected_official_team" in compare(damaged)["kind"]
    for invalid in (
        schedule.with_columns(away_id=pl.col("home_id")),
        schedule.drop("home_id"),
        schedule.with_columns(status_type_completed=pl.lit(None, dtype=pl.Boolean)),
    ):
        with pytest.raises(ValueError):
            compare(data, invalid)
    with pytest.raises(TypeError):
        compare(data, schedule.with_columns(home_id=pl.col("home_id").cast(pl.String)))


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_independent_finals_catch_matching_score_errors(league):
    data = pl.read_parquet(FIX / f"{league}_team_box.parquet")
    schedule = _finals(league, data)

    def check(frame, ref=schedule):
        return qa.audit(frame, frame, ["team_score"], expected=ref, final_score="team_score")

    assert check(data).is_empty()
    blank = check(data.with_columns(team_id=pl.lit(None)))
    assert {"invalid_official_key", "invalid_rebuilt_key", "missing_official_team", "missing_rebuilt_team"} <= set(
        blank["kind"]
    )
    missed = check(data.with_columns(team_score=pl.col("team_score") + 1))
    assert missed.height == data.height * 2
    assert set(missed["kind"]) == {"official_final_difference", "rebuilt_final_difference"}
    assert all(int(b) - int(a) == 1 for a, b in missed.select("official", "rebuilt").iter_rows())
    unknown = check(data.with_columns(team_score=pl.lit(None)))
    assert "official_final_unverified" in unknown["kind"]
    for value in (None, -1, 0.5):
        with pytest.raises(ValueError, match="Schedule scores"):
            check(data, schedule.with_columns(home_score=pl.lit(value)))


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_roster_side_checks(league):
    box = pl.read_parquet(FIX / f"{league}_player_box.parquet").with_columns(player_id=pl.col("athlete_id"))
    schedule = _finals(league, box)
    keys = box.select("game_id", "team_id", "player_id")

    def run(data, roster=keys):
        return qa.audit(
            data,
            box,
            ["team_score"],
            expected=schedule,
            expected_keys=roster,
            matchups=True,
            player=True,
            one_team=True,
        )

    assert not run(box).height
    first = box.head(1)
    swapped = first.with_columns(team_id=pl.col("opponent_team_id").cast(box.schema["team_id"]))
    issues = run(pl.concat([box, swapped]))
    assert issues.filter(pl.col("kind") == "rebuilt_opposing_teams").height == 2
    assert not run(pl.concat([box, first])).filter(pl.col("kind") == "rebuilt_opposing_teams").height
    with pytest.raises(ValueError, match="opposing teams"):
        run(box, pl.concat([keys, swapped.select(keys.columns)]))
    with pytest.raises(ValueError, match="scheduled sides"):
        run(box, keys.slice(0, 1))


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_bounds_find_shared_errors_without_inventing_counts(league):
    box = pl.read_parquet(FIX / f"{league}_team_box.parquet")
    made, attempt = "field_goals_made", "field_goals_attempted"

    def run(frame):
        return qa.audit(frame, frame, [made, attempt], nonnegative=[made], at_most=[(made, attempt)])

    assert run(box).is_empty()
    exceeded = run(box.with_columns((pl.col(attempt) + 1).alias(made)))
    assert set(exceeded["kind"]) == {"official_bound", "rebuilt_bound"}
    assert all(int(x) == int(y) + 1 for x, y in exceeded.select("rebuilt", "official").iter_rows())
    assert run(box.with_columns(pl.lit(-1).alias(made))).height == box.height * 2
    assert "official_bound_unverified" in run(box.with_columns(pl.lit(None).alias(made)))["kind"]
    with pytest.raises(ValueError, match="Bounds"):
        qa.audit(box, box, [made], at_most=[(made, attempt)])
    with pytest.raises(ValueError, match="Bounds"):
        qa.audit(box, box, [made], nonnegative=[made, made])


@pytest.mark.parametrize("league", ["nba", "wnba", "mbb", "wbb"])
def test_totals_require_every_term_and_use_exact_arithmetic(league):
    frame = pl.read_parquet(FIX / f"{league}_team_box.parquet")
    fields = ["team_score", "field_goals_made", "three_point_field_goals_made", "free_throws_made"]
    total, fg, three, ft = fields
    rule = [total, fg, fg, three, ft]

    def run(data):
        return qa.audit(data, data, fields, sums=[rule])

    assert run(frame).is_empty()
    bad = run(frame.with_columns(team_score=pl.col(total) + 1))
    assert set(bad["kind"]) == {"rebuilt_equation", "official_equation"}
    assert all(int(a) == int(b) + 1 for a, b in bad.select("rebuilt", "official").iter_rows())
    partial = run(frame.with_columns(free_throws_made=pl.lit(None)))
    assert "official_equation_unverified" in partial["kind"]
    huge = run(frame.with_columns(field_goals_made=pl.lit(2**62)))
    assert all(int(v) >= 2**63 for v in huge["official"])
    for rules in ([rule, rule], [[total, fg, total]], [[total, fg]]):
        with pytest.raises(ValueError):
            qa.audit(frame, frame, fields, sums=rules)


@pytest.mark.parametrize("league", ["nba", "wnba", "mbb", "wbb"])
def test_schedule_and_team_rollups_share_only_intended_fields(league):
    box = (
        pl.read_parquet(FIX / f"{league}_player_box.parquet")
        .filter(~pl.col("did_not_play"))
        .rename({"athlete_id": "player_id"})
    )
    totals = pl.read_parquet(FIX / f"{league}_team_box.parquet").select(
        "game_id", "team_id", points=pl.col("team_score")
    )

    def check(data, additive=None):
        return qa.audit(
            data,
            box,
            ["points", "team_score"],
            player=True,
            expected_keys=box,
            expected=_finals(league, box),
            team_totals=totals,
            additive=additive if additive is not None else ["points"],
            player_score="points",
        )

    assert check(box).is_empty()
    damaged = box.slice(1)
    issues = check(damaged)
    assert issues.filter(pl.col("kind") == "unverified_rebuilt_final_sum").height == 1
    assert not issues.filter(pl.col("kind") == "unverified_official_final_sum").height
    scores = check(box.with_columns(points=pl.col("points") + 1))
    assert scores.filter(pl.col("kind") == "rebuilt_final_sum_difference").height == totals.height
    assert set(check(box.with_columns(team_score=pl.col("team_score") + 1))["kind"]) == {"difference"}
    for invalid in ([], ["points", "points"], ["unknown"]):
        with pytest.raises(ValueError, match="Additive"):
            check(box, invalid)


def test_reusable_box_rules_are_strict_and_reproducible(tmp_path, capsys):
    frame = pl.read_parquet(FIX / "wbb_team_box.parquet")
    data = tmp_path / "sample.parquet"
    frame.slice(1).write_parquet(data)
    ref = tmp_path / "finals.parquet"
    _finals("wbb", frame).write_parquet(ref)
    rules = tmp_path / "rules.json"
    rules.write_text(json.dumps(dict(stats=["team_score"], final_score="team_score", nonnegative=["team_score"])))
    base = ["--rules", str(rules), "--official", str(data), "--rebuilt", str(data), "--expected", str(ref)]
    out = tmp_path / "findings.parquet"
    with pytest.raises(SystemExit):
        qa.main([*base, "--player", "--out", str(out)])
    assert not out.exists()
    assert qa.main([*base, "--out", str(out)]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["rules_sha256"] == hashlib.sha256(rules.read_bytes()).hexdigest()
    assert result["findings"] == {"missing_official_team": 1, "missing_rebuilt_team": 1}
    for bad in ({"out": "x"}, {"one_team": 1}, {"sums": ["x"]}, {"stats": []}, {"at_most": [["fg", False]]}):
        with pytest.raises(ValueError):
            qa._profile(json.dumps({"stats": ["x"], **bad}).encode())
    with pytest.raises(ValueError, match="Duplicate"):
        qa._profile(b'{"stats":["x"],"stats":["y"]}')


def test_suite_preserves_valid_evidence_and_invalid_precedence(tmp_path, capsys):
    frame = pl.read_parquet(FIX / "wbb_team_box.parquet")
    frame.write_parquet(tmp_path / "full.parquet")
    frame.slice(1).write_parquet(tmp_path / "partial.parquet")
    _finals("wbb", frame).write_parquet(tmp_path / "ref.parquet")
    (tmp_path / "rules.json").write_text(json.dumps(dict(stats=["team_score"], final_score="team_score")))
    good = dict(
        name="full", official="full.parquet", rebuilt="full.parquet", expected="ref.parquet", rules="rules.json"
    )
    partial = dict(good, name="partial", rebuilt="partial.parquet")
    manifest = tmp_path / "suite.json"

    def run(jobs, name):
        manifest.write_text(json.dumps(jobs))
        return qa.main(["--suite", str(manifest), "--out", str(tmp_path / name)])

    assert run([good], "clean") == 0
    assert run([partial, good], "flagged") == 1
    capsys.readouterr()
    jobs = [
        dict(good, name="missing", expected="missing.parquet"),
        partial,
        good,
        dict(good, name="escape", official="../bad"),
        dict(good, name="typo", expect="ref.parquet"),
    ]
    assert run(jobs, "mixed") == 2
    summary = json.loads((tmp_path / "mixed/summary.json").read_text())
    assert summary == json.loads(capsys.readouterr().out)
    assert [j["status"] for j in summary["jobs"]] == ["invalid", "review", "clean", "invalid", "invalid"]
    assert summary["jobs"][1]["findings"]["missing_rebuilt_team"] == 1
    assert pl.read_parquet(tmp_path / "mixed/002.parquet").height > 0
    assert pl.read_parquet(tmp_path / "mixed/003.parquet").is_empty()
    with pytest.raises(SystemExit):
        run([good], "mixed")
    for bad in ([], [good, good], [dict(good, name=" ")]):
        with pytest.raises(SystemExit):
            run(bad, "bad")
    assert not (tmp_path / "bad").exists()


def _run_suite(tmp_path, jobs, output="report", *flags):
    path = tmp_path / "jobs.json"
    path.write_text(json.dumps(jobs))
    code = qa.main(["--suite", str(path), "--out", str(tmp_path / output), *flags])
    result = json.loads((tmp_path / output / "summary.json").read_bytes())
    assert code == result["exit_code"]
    return result


def _team_job(tmp_path, league="wbb"):
    data = pl.read_parquet(FIX / f"{league}_team_box.parquet")
    data.write_parquet(tmp_path / "box.parquet")
    data.write_parquet(tmp_path / "compiled.parquet")
    _finals(league, data).write_parquet(tmp_path / "schedule.parquet")
    (tmp_path / "rules.json").write_text(json.dumps(dict(stats=["team_score"], final_score="team_score")))
    return dict(
        name=league, official="box.parquet", rebuilt="compiled.parquet", rules="rules.json", expected="schedule.parquet"
    )


def test_suite_locates_broken_sources_without_echoing_them(tmp_path):
    job = _team_job(tmp_path)
    (tmp_path / "private.txt").write_text("secret invalid data")
    report = _run_suite(
        tmp_path,
        [
            job,
            dict(job, name="bad", official="private.txt"),
            dict(job, name="config", rules="private.txt"),
            dict(job, name="missing", expected="absent"),
            dict(job, name="loop", rebuilt="report/001.parquet"),
            dict(job, name="schema", rebuilt="schedule.parquet"),
        ],
    )
    assert report["exit_code"] == 2
    assert [j.get("stage") for j in report["jobs"]] == [
        None,
        "read_official",
        "rules",
        "path_expected",
        "path_rebuilt",
        "compare",
    ]
    assert "secret" not in str(report) and "private.txt" not in str(report)
    assert report["jobs"][0]["status"] == "clean"


def test_suite_stamps_exact_inputs_and_can_reject_copied_boxes(tmp_path):
    job = _team_job(tmp_path)
    original = (tmp_path / "box.parquet").read_bytes()
    (tmp_path / "compiled.parquet").write_bytes(original)
    receipt = _run_suite(tmp_path, [job])["jobs"][0]
    assert receipt["identical_inputs"] is True
    for key in ("expected", "rebuilt", "official"):
        assert receipt["inputs_sha256"][key] == hashlib.sha256((tmp_path / job[key]).read_bytes()).hexdigest()
    assert receipt["findings_sha256"] == hashlib.sha256((tmp_path / "report/001.parquet").read_bytes()).hexdigest()
    result = _run_suite(tmp_path, [job], "strict", "--reject-identical")
    assert result["exit_code"] == 2 and result["jobs"][0]["stage"] == "identical_inputs"
    pl.read_parquet(tmp_path / "box.parquet").slice(1).write_parquet(tmp_path / "compiled.parquet")
    result = _run_suite(tmp_path, [job], "changed", "--reject-identical")
    assert result["exit_code"] == 1 and result["jobs"][0]["identical_inputs"] is False
