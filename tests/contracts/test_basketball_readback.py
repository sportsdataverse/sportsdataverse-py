"""Independent schedule and roster readback using shipped 2026 parity captures."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import shutil

import polars as pl
import pytest

from tools.validation.basketball_readback import audit, main

CAPTURE = Path(__file__).parent / "fixtures" / "bball_box_parity"


def _bundle(tmp: Path, league="mbb", rosters=False):
    release = tmp / "release"
    release.mkdir()
    schedule = tmp / "schedule.parquet"
    pl.read_csv(CAPTURE / "readback_finals.csv").filter(pl.col("league") == league).write_parquet(schedule)
    entries = {}
    for name in ("pbp", "team_box", "player_box"):
        shutil.copyfile(CAPTURE / f"{league}_{name}.parquet", release / f"{name}.parquet")
    if rosters:
        for name in ("rosters", "game_rosters"):
            pl.read_csv(CAPTURE / f"{league}_{name}.csv").write_parquet(release / f"{name}.parquet")
    for file in release.glob("*.parquet"):
        entries[file.stem] = {"path": file.name, "sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
    plan = tmp / "manifest.json"
    plan.write_text(json.dumps({"league": league, "season": 2026, "files": entries}))
    return plan, schedule, release


@pytest.mark.parametrize("league", ["mbb", "wbb", "nba", "wnba"])
def test_oracle_finals(tmp_path, league):
    result = audit(*_bundle(tmp_path, league, league == "mbb"))
    assert result["finals"] == 2
    assert result["rosters_checked"] == (league == "mbb")
    assert not result["findings"], result["findings"]
    assert result["status"] == "clean"


def test_absent_from_every_file(tmp_path):
    plan, schedule, release = _bundle(tmp_path)
    for path in release.glob("*.parquet"):
        pl.read_parquet(path).filter(pl.col("game_id") != 401804860).write_parquet(path)
    failures = audit(plan, schedule, release)["findings"]
    assert failures["pbp.missing_game"]["examples"] == [{"game_id": 401804860, "home_score": 81, "away_score": 73}]
    assert failures["player_box.missing_side"]["rows"] == failures["team_box.missing_side"]["rows"] == 2
    assert "team_box.release_digest" in failures


def test_duplicate_and_invalid_final(tmp_path):
    args = _bundle(tmp_path)
    path = args[2] / "team_box.parquet"
    teams = pl.read_parquet(path)
    pl.concat([teams, teams.head(1)]).with_columns(
        pl.when(pl.col("game_id") == 401804860).then(None).otherwise("team_score").alias("team_score")
    ).write_parquet(path)
    failures = audit(*args)["findings"]
    assert failures["team_box.duplicate"]["rows"] == 2
    assert "team_box.score" in failures


def test_roster_coverage(tmp_path):
    args = _bundle(tmp_path, rosters=True)
    path = args[2] / "game_rosters.parquet"
    pl.read_parquet(path).filter(pl.col("team_id") != 2335).write_parquet(path)
    path = args[2] / "rosters.parquet"
    pl.read_parquet(path).filter(pl.col("team_id") != 338).write_parquet(path)
    failures = audit(*args, require_rosters=True)["findings"]
    assert "game_rosters.missing_player" in failures
    assert "game_rosters.missing_side" in failures
    assert "rosters.missing_player" in failures


def test_cli_mirror_and_fail_closed(tmp_path, capsys):
    plan, schedule, release = _bundle(tmp_path)
    out = tmp_path / "audit.json"
    argv = ["--manifest", str(plan), "--schedule", str(schedule), "--releases", str(release), "--out", str(out)]
    assert main([*argv, "--require-rosters"]) == 2
    assert "requires game_rosters" in capsys.readouterr().err
    assert main([*argv, "--mirrors", str(release)]) == 2
    assert "must differ" in capsys.readouterr().err
    assert not out.exists()
    mirror = tmp_path / "mirror"
    shutil.copytree(release, mirror)
    (mirror / "pbp.parquet").unlink()
    assert main([*argv, "--mirrors", str(mirror)]) == 2
    result = json.loads(out.read_text())
    assert result["status"] == "review"
    assert result["findings"]["pbp.mirror_digest"]["actual"] is None
    assert main(argv) == 2
    assert json.loads(out.read_text()) == result


def test_ambiguous_schedule(tmp_path):
    args = _bundle(tmp_path)
    rows = pl.read_parquet(args[1])
    pl.concat([rows, rows.head(1)]).write_parquet(args[1])
    with pytest.raises(ValueError, match="duplicated"):
        audit(*args)


def test_league_and_partial_plays(tmp_path):
    plan, schedule, release = _bundle(tmp_path)
    values = json.loads(plan.read_bytes())
    values["league"] = "nba"
    plan.write_text(json.dumps(values))
    path = release / "pbp.parquet"
    plays = pl.read_parquet(path)
    plays.filter(pl.col("game_play_number") != 2).write_parquet(path)
    failures = audit(plan, schedule, release)["findings"]
    assert failures["team_box.identity"]["rows"] == 4
    assert failures["pbp.sequence_gap"]["rows"] == 2


def test_numeric_pro_ids_and_missing_columns(tmp_path):
    args = _bundle(tmp_path, rosters=True)
    for name, key in [("game_rosters", "game_id"), ("rosters", "athlete_id")]:
        path = args[2] / f"{name}.parquet"
        pl.read_parquet(path).with_columns(pl.col(key).cast(pl.String)).write_parquet(path)
    assert set(audit(*args)["findings"]) == {"game_rosters.release_digest", "rosters.release_digest"}
    pl.read_parquet(path).drop(key).write_parquet(path)
    with pytest.raises(pl.exceptions.PolarsError):
        audit(*args)


def test_duplicate_manifest_keys_and_path_escape(tmp_path):
    plan, schedule, release = _bundle(tmp_path)
    contents = plan.read_text()
    plan.write_text('{"league":"mbb",' + contents[1:])
    with pytest.raises(ValueError, match="duplicate"):
        audit(plan, schedule, release)
    plan.write_text(contents.replace("pbp.parquet", "../schedule.parquet"))
    with pytest.raises(ValueError, match="relative Parquet"):
        audit(plan, schedule, release)


def test_cli_clean_and_corrupt(tmp_path, capsys):
    plan, schedule, release = _bundle(tmp_path)
    argv = ["--manifest", str(plan), "--schedule", str(schedule), "--releases", str(release)]
    assert main([*argv, "--out", str(tmp_path / "good.json")]) == 0
    path = release / "pbp.parquet"
    path.write_bytes(path.read_bytes()[:100])
    assert main([*argv, "--out", str(tmp_path / "bad.json")]) == 2
    assert "Invalid basketball readback" in capsys.readouterr().err
    assert not (tmp_path / "bad.json").exists()
